//! Wave 7 integration tests (part 1):
//! 1. Hegel property test of KV `State` integer overflow guards and exact 128-bit money conservation.
//! 2. KV `Node::catch_up` fault tests (empty read and sequence gap fail cleanly without spinning).
//! 3. SQL producer command-log gap test (contiguous prefix execution, never skips gaps or loops).
//! 4. SQL read-only query enforcement, SQLite/JSON value type matrix, and concurrent snapshot isolation over NetEm.
//! 5. Benchmark config validation + real `s3log::bench::run` with `kill_producer_after` & JSON report over NetEm.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use hegel::generators as gs;
use serde_json::{Value as Json, json};
use sqlog::log::{AppendError, Log, MemLog, Record};
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::s3log::{Config as S3LogConfig, S3Log, s3_lean};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::state::{Batch, Outcome, Proc, State, Value};

use common::{NetEmControls, NetEmProfile, NetEmProxy, start_mock_s2, start_s3mem};

// ============================================================================
// 1. Hegel Property Test: KV State Integer Overflow & 128-bit Conservation
// ============================================================================

#[hegel::test(test_cases = 80)]
fn kv_state_machine_overflow_and_conservation_hegel(tc: hegel::TestCase) {
    let keys = ["a", "b", "c", "txt"];
    let interesting_ints: &[i64] = &[
        i64::MIN,
        i64::MIN + 1,
        i64::MIN + 10,
        -100,
        -1,
        0,
        1,
        50,
        100,
        i64::MAX - 10,
        i64::MAX - 1,
        i64::MAX,
    ];

    let mut state = State::default();
    let mut replay = State::default();
    let mut model: BTreeMap<String, Value> = BTreeMap::new();
    let mut replay_seq = 0u64;

    let steps: u64 = tc.draw(gs::integers().min_value(10u64).max_value(60));
    for step in 0..steps {
        let seq = step;
        let batch_no = step + 1;
        let batch_len: usize = tc.draw(gs::integers().min_value(1usize).max_value(4));
        let mut procs = Vec::with_capacity(batch_len);
        for _ in 0..batch_len {
            let kind: u8 = tc.draw(gs::integers().min_value(0u8).max_value(4));
            let ki: usize = tc.draw(gs::integers().min_value(0usize).max_value(keys.len() - 1));
            let key = keys[ki].to_string();
            let proc = match kind {
                0 => {
                    let is_text: bool = tc.draw(gs::booleans());
                    if is_text {
                        Proc::Put { key, value: Value::Text("hello".into()) }
                    } else {
                        let pick_edge: bool = tc.draw(gs::booleans());
                        let v = if pick_edge {
                            interesting_ints[tc.draw(gs::integers().min_value(0usize).max_value(interesting_ints.len() - 1))]
                        } else {
                            tc.draw(gs::integers::<i64>())
                        };
                        Proc::Put { key, value: Value::Int(v) }
                    }
                }
                1 => Proc::Delete { key },
                2 => {
                    let pick_edge: bool = tc.draw(gs::booleans());
                    let by = if pick_edge {
                        interesting_ints[tc.draw(gs::integers().min_value(0usize).max_value(interesting_ints.len() - 1))]
                    } else {
                        tc.draw(gs::integers::<i64>())
                    };
                    Proc::Incr { key, by }
                }
                _ => {
                    let ki2: usize = tc.draw(gs::integers().min_value(0usize).max_value(keys.len() - 1));
                    let pick_edge: bool = tc.draw(gs::booleans());
                    let amount = if pick_edge {
                        interesting_ints[tc.draw(gs::integers().min_value(0usize).max_value(interesting_ints.len() - 1))]
                    } else {
                        tc.draw(gs::integers::<i64>())
                    };
                    Proc::Transfer { from: key, to: keys[ki2].to_string(), amount }
                }
            };
            procs.push(proc);
        }

        // Compute expected outcomes and exact 128-bit sum conservation for Transfer.
        let mut expected_outcomes = Vec::with_capacity(procs.len());
        for proc in &procs {
            let sum_before: i128 = model.values().filter_map(|v| match v { Value::Int(i) => Some(*i as i128), _ => None }).sum();
            let int_of = |m: &BTreeMap<String, Value>, k: &str| match m.get(k) {
                None => Some(0i64),
                Some(Value::Int(i)) => Some(*i),
                Some(Value::Text(_)) => None,
            };
            let out = match proc {
                Proc::Put { key, value } => {
                    model.insert(key.clone(), value.clone());
                    Outcome::Committed
                }
                Proc::Delete { key } => {
                    model.remove(key);
                    Outcome::Committed
                }
                Proc::Incr { key, by } => match int_of(&model, key) {
                    None => Outcome::Aborted(format!("{key} is not an integer")),
                    Some(cur) => match cur.checked_add(*by) {
                        Some(next) => {
                            model.insert(key.clone(), Value::Int(next));
                            Outcome::Committed
                        }
                        None => Outcome::Aborted("integer overflow".into()),
                    },
                },
                Proc::Transfer { from, to, amount } => match (int_of(&model, from), int_of(&model, to)) {
                    (Some(a), Some(b)) => {
                        if *amount < 0 || a < *amount {
                            Outcome::Aborted("insufficient funds".into())
                        } else if from == to {
                            Outcome::Committed
                        } else if let (Some(na), Some(nb)) = (a.checked_sub(*amount), b.checked_add(*amount)) {
                            model.insert(from.clone(), Value::Int(na));
                            model.insert(to.clone(), Value::Int(nb));
                            Outcome::Committed
                        } else {
                            Outcome::Aborted("integer overflow".into())
                        }
                    }
                    _ => Outcome::Aborted("transfer between non-integers".into()),
                },
            };
            if matches!(proc, Proc::Transfer { .. }) {
                let sum_after: i128 = model.values().filter_map(|v| match v { Value::Int(i) => Some(*i as i128), _ => None }).sum();
                assert_eq!(sum_before, sum_after, "Transfer violated 128-bit money conservation: {proc:?}");
            }
            expected_outcomes.push(out);
        }

        let encoded = Batch { writer: 42, batch_no, txns: procs }.encode();
        let applied = state.apply(seq, &encoded).expect("fresh batch must apply");
        assert_eq!(applied.outcomes, expected_outcomes);
        assert_eq!(state.kv, model);

        // Apply on `replay` with occasional duplicate batch and undecodable record noise.
        let r_applied = replay.apply(replay_seq, &encoded).expect("fresh batch on replay");
        replay_seq += 1;
        assert_eq!(r_applied.outcomes, expected_outcomes);
        if tc.draw(gs::booleans()) {
            assert!(replay.apply(replay_seq, &encoded).is_none(), "duplicate batch must be skipped");
            replay_seq += 1;
        }
        if tc.draw(gs::booleans()) {
            assert!(replay.apply(replay_seq, b"corrupt-not-msgpack").is_none(), "corrupt record must be skipped");
            replay_seq += 1;
        }
        assert_eq!(replay.kv, state.kv);
    }

    // Explicitly check canonical overflow edge cases.
    let mut s = State::default();
    let b1 = Batch {
        writer: 1,
        batch_no: 1,
        txns: vec![
            Proc::Put { key: "max".into(), value: Value::Int(i64::MAX) },
            Proc::Put { key: "min".into(), value: Value::Int(i64::MIN) },
            Proc::Put { key: "src".into(), value: Value::Int(10) },
            Proc::Incr { key: "max".into(), by: 1 },
            Proc::Incr { key: "min".into(), by: -1 },
            Proc::Transfer { from: "src".into(), to: "max".into(), amount: 5 },
        ],
    };
    let out = s.apply(0, &b1.encode()).unwrap().outcomes;
    assert_eq!(out[0], Outcome::Committed);
    assert_eq!(out[1], Outcome::Committed);
    assert_eq!(out[2], Outcome::Committed);
    assert!(matches!(&out[3], Outcome::Aborted(m) if m.contains("overflow")));
    assert!(matches!(&out[4], Outcome::Aborted(m) if m.contains("overflow")));
    assert!(matches!(&out[5], Outcome::Aborted(m) if m.contains("overflow")));
    assert_eq!(s.kv["src"], Value::Int(10), "aborted overflowing transfer must not debit src");
    assert_eq!(s.kv["max"], Value::Int(i64::MAX), "aborted overflowing transfer must not wrap max");
}

// ============================================================================
// 2. KV Node::catch_up Empty Read & Sequence Gap Fault Test (No Infinite Spin)
// ============================================================================

enum CatchUpFault {
    None,
    EmptyRead,
    GapAhead,
}

struct CatchUpFaultLog {
    inner: Arc<MemLog>,
    mode: std::sync::Mutex<CatchUpFault>,
    reads: AtomicUsize,
}

#[async_trait]
impl Log for CatchUpFaultLog {
    async fn append(&self, expected: Option<u64>, body: Bytes) -> Result<u64, AppendError> {
        self.inner.append(expected, body).await
    }

    async fn read(&self, from: u64, wait: Duration) -> anyhow::Result<Vec<Record>> {
        self.reads.fetch_add(1, Relaxed);
        let mode = match &*self.mode.lock().unwrap() {
            CatchUpFault::None => 0,
            CatchUpFault::EmptyRead => 1,
            CatchUpFault::GapAhead => 2,
        };
        if wait.is_zero() {
            match mode {
                1 => return Ok(Vec::new()),
                2 => {
                    return Ok(vec![Record { seq: from + 5, body: Bytes::from_static(b"gap"), command: false }]);
                }
                _ => {}
            }
        }
        self.inner.read(from, wait).await
    }

    async fn trim(&self, seq: u64) -> anyhow::Result<()> {
        self.inner.trim(seq).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kv_node_catch_up_gap_and_empty_read_fails_cleanly_without_spinning() {
    let inner = Arc::new(MemLog::new(Duration::ZERO, 0.0));
    // Pre-populate seq 0 so a fresh node in Unconditional mode must call catch_up(1) on its first submit.
    let pre = Batch { writer: 999, batch_no: 1, txns: vec![Proc::Put { key: "pre".into(), value: Value::Int(1) }] };
    inner.append(None, Bytes::from(pre.encode())).await.unwrap();

    // Case 1: empty read during catch_up must return Err quickly, never spin.
    let fault_log = Arc::new(CatchUpFaultLog {
        inner: inner.clone(),
        mode: std::sync::Mutex::new(CatchUpFault::EmptyRead),
        reads: AtomicUsize::new(0),
    });
    let node = Node::start(
        fault_log.clone(),
        NodeConfig { append: AppendMode::Unconditional, ..Default::default() },
    );
    // Pause tail_loop? Even if tail_loop hasn't run or reads with wait > 0, let's ensure a clean fault
    // by testing on a fresh log where tail_loop is blocked or delayed:
    let empty_only = Arc::new(CatchUpFaultLog {
        inner: Arc::new(MemLog::new(Duration::ZERO, 0.0)),
        mode: std::sync::Mutex::new(CatchUpFault::EmptyRead),
        reads: AtomicUsize::new(0),
    });
    empty_only.inner.append(None, Bytes::from(pre.encode())).await.unwrap();
    // Wrap tail reads so tail_loop doesn't race and apply seq 0 before submit runs.
    struct BlockLongPoll(Arc<CatchUpFaultLog>);
    #[async_trait]
    impl Log for BlockLongPoll {
        async fn append(&self, expected: Option<u64>, body: Bytes) -> Result<u64, AppendError> {
            self.0.append(expected, body).await
        }
        async fn read(&self, from: u64, wait: Duration) -> anyhow::Result<Vec<Record>> {
            if !wait.is_zero() {
                tokio::time::sleep(Duration::from_secs(10)).await;
                return Ok(Vec::new());
            }
            self.0.read(from, wait).await
        }
        async fn trim(&self, seq: u64) -> anyhow::Result<()> {
            self.0.trim(seq).await
        }
    }

    let n1 = Node::start(
        Arc::new(BlockLongPoll(empty_only.clone())),
        NodeConfig { append: AppendMode::Unconditional, ..Default::default() },
    );
    let err1 = tokio::time::timeout(
        Duration::from_secs(2),
        n1.submit(Proc::Put { key: "k1".into(), value: Value::Int(2) }),
    )
    .await
    .expect("catch_up spun infinitely on empty read!")
    .unwrap_err();
    assert!(err1.to_string().contains("log missing record"), "unexpected error: {err1:#}");

    // Case 2: sequence gap during catch_up must return Err quickly, never spin.
    let gap_only = Arc::new(CatchUpFaultLog {
        inner: Arc::new(MemLog::new(Duration::ZERO, 0.0)),
        mode: std::sync::Mutex::new(CatchUpFault::GapAhead),
        reads: AtomicUsize::new(0),
    });
    gap_only.inner.append(None, Bytes::from(pre.encode())).await.unwrap();
    let n2 = Node::start(
        Arc::new(BlockLongPoll(gap_only.clone())),
        NodeConfig { append: AppendMode::Unconditional, ..Default::default() },
    );
    let err2 = tokio::time::timeout(
        Duration::from_secs(2),
        n2.submit(Proc::Put { key: "k2".into(), value: Value::Int(3) }),
    )
    .await
    .expect("catch_up spun infinitely on sequence gap!")
    .unwrap_err();
    assert!(err2.to_string().contains("log missing record"), "unexpected error: {err2:#}");

    // Case 3: once healthy, catch_up succeeds cleanly.
    *gap_only.mode.lock().unwrap() = CatchUpFault::None;
    let ok = tokio::time::timeout(
        Duration::from_secs(2),
        n2.submit(Proc::Put { key: "k3".into(), value: Value::Int(4) }),
    )
    .await
    .expect("healthy submit timed out")
    .unwrap();
    assert_eq!(ok.outcome, Outcome::Committed);
    drop(node);
}

// ============================================================================
// 3. SQL Producer Command-Log Gap Contiguity Test (No Gap Skip, No Loop)
// ============================================================================

/// Returns `[0, 1, 5]` on the first read from `0` (simulating buffered records across a trim gap),
/// then serves all real records `[0..]` normally once `injected` flips.
struct GapCmdLog {
    inner: Arc<MemLog>,
    inject_gap_once: AtomicBool,
}

#[async_trait]
impl Log for GapCmdLog {
    async fn append(&self, expected: Option<u64>, body: Bytes) -> Result<u64, AppendError> {
        self.inner.append(expected, body).await
    }

    async fn read(&self, from: u64, wait: Duration) -> anyhow::Result<Vec<Record>> {
        let recs = self.inner.read(from, wait).await?;
        if from == 0 && recs.len() >= 2 && self.inject_gap_once.swap(false, Relaxed) {
            // Return contiguous [0, 1] PLUS a jumped record at seq = 5 with a huge bogus/valid body.
            let mut out = vec![recs[0].clone(), recs[1].clone()];
            out.push(Record { seq: 5, body: recs[1].body.clone(), command: false });
            return Ok(out);
        }
        Ok(recs)
    }

    async fn trim(&self, seq: u64) -> anyhow::Result<()> {
        self.inner.trim(seq).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_producer_command_trim_gap_never_skips_or_loops() {
    let raw_cmd = Arc::new(MemLog::new(Duration::ZERO, 0.0));
    let fx = Arc::new(MemLog::new(Duration::ZERO, 0.0));
    let snap = Arc::new(MemLog::new(Duration::ZERO, 0.0));

    // Pre-write two valid command batches at seq 0 and seq 1 BEFORE starting the producer,
    // so fetch_commands gets [0, 1, 5] in one shot!
    let make_batch = |writer: u64, batch_no: u64, sql: &str| {
        Bytes::from(sqlog::sql::model::encode(&sqlog::sql::model::CmdBatch {
            writer,
            batch_no,
            txns: vec![SqlTxn { stmts: vec![Stmt { sql: sql.into(), params: vec![] }], ..Default::default() }],
        }))
    };
    raw_cmd.append(None, make_batch(100, 1, "CREATE TABLE g(x INTEGER PRIMARY KEY)")).await.unwrap();
    raw_cmd.append(None, make_batch(100, 2, "INSERT INTO g VALUES (1)")).await.unwrap();

    let gap_cmd = Arc::new(GapCmdLog { inner: raw_cmd.clone(), inject_gap_once: AtomicBool::new(true) });
    let prod = SqlNode::start(
        Logs { cmd: gap_cmd, fx: fx.clone(), snap: snap.clone() },
        SqlConfig { producer: true, ..Default::default() },
    );

    // Wait for seq 0 and 1 to be produced.
    tokio::time::timeout(Duration::from_secs(5), prod.wait_cmd(2))
        .await
        .expect("producer stalled on gap");

    // CRITICAL: producer must have ONLY produced cmd_from=0..cmd_to=2, NEVER 0..6!
    let p = prod.progress();
    assert_eq!(p.cmd_next, 2, "producer silently skipped gap! progress={p:?}");
    let fx_recs = fx.read(0, Duration::ZERO).await.unwrap();
    assert_eq!(fx_recs.len(), 1);
    let sqlog::sql::model::FxRecord::Effect(eff) = sqlog::sql::model::decode(&fx_recs[0].body).unwrap() else {
        panic!("expected effect");
    };
    assert_eq!((eff.cmd_from, eff.cmd_to), (0, 2), "effect must cover contiguous 0..2 only");

    let q = prod.query("SELECT x FROM g", &[], 2).await.unwrap();
    assert_eq!(q.rows, vec![vec![Json::from(1)]]);
    prod.stop();
}

// ============================================================================
// 4. SQL Read-Only Query Enforcement, Type Matrix & Snapshot Isolation (NetEm)
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_query_readonly_enforcement_types_and_snapshot_isolation_under_netem() {
    let (s2_addr, _s2_state, s2_handle) = start_mock_s2().await;
    let proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile { c2s_delay_ms: 2, s2c_delay_ms: 2, ..Default::default() });
    let base = format!("{}/v1", proxy.http_endpoint());

    let logs = Logs {
        cmd: Arc::new(S2Log::connect_base(&base, "ty-cmd", "tok", false).await.unwrap()),
        fx: Arc::new(S2Log::connect_base(&base, "ty-fx", "tok", false).await.unwrap()),
        snap: Arc::new(S2Log::connect_base(&base, "ty-snap", "tok", false).await.unwrap()),
    };
    let prod = SqlNode::start(logs.clone(), SqlConfig { producer: true, epoch: Duration::from_millis(2), ..Default::default() });
    let reader = SqlNode::start(logs, SqlConfig::default());

    let r = prod
        .execute(SqlTxn {
            stmts: vec![
                Stmt { sql: "CREATE TABLE types(id INTEGER PRIMARY KEY, i INTEGER, r REAL, t TEXT, b BLOB, n INTEGER)".into(), params: vec![] },
                Stmt {
                    sql: "INSERT INTO types VALUES (1, ?1, ?2, ?3, X'0001deadbeef', ?4)".into(),
                    params: vec![json!(i64::MAX), json!(3.25), json!("hello 🌍 café"), Json::Null],
                },
                Stmt {
                    sql: "INSERT INTO types VALUES (2, ?1, ?2, ?3, X'', ?4)".into(),
                    params: vec![json!(i64::MIN), json!(-0.0), json!(true), json!({"nested": [1, 2]})],
                },
                Stmt { sql: "CREATE TABLE bank(id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)".into(), params: vec![] },
                Stmt { sql: "INSERT INTO bank VALUES (1, 500), (2, 500), (3, 500)".into(), params: vec![] },
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(r.outcome, TxnOutcome::Committed { .. }), "setup failed: {:?}", r.outcome);
    let min_cmd = r.cmd_seq + 1;

    // Verify all value types round-trip identically via query() on the reader.
    let q = reader
        .query("SELECT id, i, r, t, b, n FROM types ORDER BY id", &[], min_cmd)
        .await
        .unwrap();
    assert_eq!(q.columns, vec!["id", "i", "r", "t", "b", "n"]);
    assert_eq!(q.rows[0][0], json!(1));
    assert_eq!(q.rows[0][1], json!(i64::MAX));
    assert_eq!(q.rows[0][2], json!(3.25));
    assert_eq!(q.rows[0][3], json!("hello 🌍 café"));
    assert_eq!(q.rows[0][4], json!("0001deadbeef"));
    assert_eq!(q.rows[0][5], Json::Null);

    assert_eq!(q.rows[1][0], json!(2));
    assert_eq!(q.rows[1][1], json!(i64::MIN));
    assert_eq!(q.rows[1][3], json!("1")); // Json::Bool(true) binds as integer 1, TEXT column stores "1"
    assert_eq!(q.rows[1][4], json!("")); // empty blob -> ""
    assert_eq!(q.rows[1][5], json!("{\"nested\":[1,2]}")); // JSON object binds as text

    let bool_q = reader.query("SELECT ?1, ?2", &[json!(true), json!(false)], min_cmd).await.unwrap();
    assert_eq!(bool_q.rows, vec![vec![json!(1), json!(0)]]);

    // Infinity/NaN SQLite reals convert cleanly to JSON null without panicking.
    let inf_q = reader.query("SELECT 1e308 * 10, 0.0 / 0.0", &[], min_cmd).await.unwrap();
    assert_eq!(inf_q.rows, vec![vec![Json::Null, Json::Null]]);

    // Every write / DDL attempt via read-only `query()` MUST fail without mutating state.
    for mutating_sql in [
        "INSERT INTO bank VALUES (99, 999)",
        "UPDATE bank SET bal = 0",
        "DELETE FROM bank",
        "CREATE TABLE hacked(x INTEGER)",
        "DROP TABLE bank",
        "VACUUM",
    ] {
        let err = reader.query(mutating_sql, &[], min_cmd).await;
        assert!(err.is_err(), "read-only query unexpectedly allowed: {mutating_sql}");
    }

    // Concurrent writers + readers asserting multi-row snapshot conservation (sum(bal) == 1500 always).
    let done = Arc::new(AtomicBool::new(false));
    let reader_c = reader.clone();
    let done_c = done.clone();
    let reader_task = tokio::spawn(async move {
        let mut checks = 0u64;
        while !done_c.load(Relaxed) || checks < 20 {
            let q = reader_c.query("SELECT sum(bal), count(*) FROM bank", &[], 0).await.unwrap();
            assert_eq!(q.rows, vec![vec![json!(1500), json!(3)]], "snapshot saw torn bank state!");
            checks += 1;
        }
        checks
    });

    for step in 0..30i64 {
        let from = (step % 3) + 1;
        let to = ((step + 1) % 3) + 1;
        let res = prod
            .execute(SqlTxn {
                stmts: vec![
                    Stmt { sql: "UPDATE bank SET bal = bal - 7 WHERE id = ?1".into(), params: vec![json!(from)] },
                    Stmt { sql: "UPDATE bank SET bal = bal + 7 WHERE id = ?1".into(), params: vec![json!(to)] },
                ],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
    }
    done.store(true, Relaxed);
    let checks = reader_task.await.unwrap();
    assert!(checks >= 20);

    reader.wait_fx(prod.progress().fx_next).await;
    assert_eq!(prod.digest(), reader.digest());

    prod.stop();
    reader.stop();
    proxy.shutdown();
    s2_handle.abort();
}

// ============================================================================
// 5. Bench Config Validation + Live `kill_producer_after` & JSON Report (NetEm)
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_config_validation_and_kill_producer_e2e_under_netem() {
    // Validate `s3log::bench::run` rejects invalid configs cleanly instead of panicking.
    let mem_log = S3Log::new(sqlog::s3log::memory(), "val", S3LogConfig::default());
    for bad in [
        // clients = 0
        sqlog::s3log::bench::BenchConfig {
            clients: 0,
            producers: 1,
            readers: 1,
            duration: Duration::from_millis(100),
            kill_producer_after: None,
            slow_frac: 0.0,
            output: None,
            no_wait: false,
            every_writer_produces: false,
            writers_produce: None,
        },
        // kill_producer_after with writers_produce (0 dedicated producers -> used to panic!)
        sqlog::s3log::bench::BenchConfig {
            clients: 2,
            producers: 0,
            readers: 0,
            duration: Duration::from_millis(100),
            kill_producer_after: Some(Duration::from_millis(50)),
            slow_frac: 0.0,
            output: None,
            no_wait: false,
            every_writer_produces: false,
            writers_produce: Some(Duration::from_millis(10)..=Duration::from_millis(20)),
        },
        // kill_producer_after with only 1 producer (killing sole producer would hang!)
        sqlog::s3log::bench::BenchConfig {
            clients: 2,
            producers: 1,
            readers: 1,
            duration: Duration::from_millis(100),
            kill_producer_after: Some(Duration::from_millis(50)),
            slow_frac: 0.0,
            output: None,
            no_wait: false,
            every_writer_produces: false,
            writers_produce: None,
        },
    ] {
        assert!(sqlog::s3log::bench::run(mem_log.clone(), bad).await.is_err());
    }

    // Validate `sql::bench::run` rejects accounts=0, clients=0, duration=0 cleanly.
    let make_mem_sql = async || -> anyhow::Result<Logs> {
        let m = || -> Arc<dyn Log> { Arc::new(MemLog::new(Duration::ZERO, 0.0)) };
        Ok(Logs { cmd: m(), fx: m(), snap: m() })
    };
    for (producers, accounts, clients, dur_ms) in [(0, 4, 2, 100), (1, 0, 2, 100), (1, 4, 0, 100), (1, 4, 2, 0)] {
        let cfg = sqlog::sql::bench::SqlBenchConfig {
            writers: 0,
            producers,
            readers: 0,
            clients,
            accounts,
            duration: Duration::from_millis(dur_ms),
            js: false,
            node: SqlConfig::default(),
        };
        assert!(sqlog::sql::bench::run(make_mem_sql, cfg).await.is_err());
    }

    // Live `s3log::bench::run` over NetEm with `kill_producer_after` + JSON report output!
    let (s3_addr, s3_handle) = start_s3mem().await;
    let proxy = NetEmProxy::start(s3_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile { c2s_delay_ms: 2, s2c_delay_ms: 2, ..Default::default() });
    let store = s3_lean(&proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();
    let log = S3Log::new(
        store,
        "killprod",
        S3LogConfig { lag: Duration::from_millis(120), poll: Duration::from_millis(15), max_batch: 64 },
    );

    let report_path = std::env::temp_dir().join(format!("sqlog-s3log-bench-kill-{}.json", rand::random::<u64>()));
    let pass = sqlog::s3log::bench::run(
        log,
        sqlog::s3log::bench::BenchConfig {
            clients: 12,
            producers: 3,
            readers: 2,
            duration: Duration::from_millis(1200),
            kill_producer_after: Some(Duration::from_millis(350)),
            slow_frac: 0.15,
            output: Some(report_path.clone()),
            no_wait: false,
            every_writer_produces: false,
            writers_produce: None,
        },
    )
    .await
    .unwrap();
    assert!(pass, "s3log bench with kill_producer_after failed");

    let report_text = std::fs::read_to_string(&report_path).unwrap();
    let _ = std::fs::remove_file(&report_path);
    let report: Json = serde_json::from_str(&report_text).unwrap();
    assert_eq!(report["pass"], json!(true));
    assert!(report["commands"].as_u64().unwrap() > 0);
    assert_eq!(report["timeouts"], json!(0));

    proxy.shutdown();
    s3_handle.abort();
}
