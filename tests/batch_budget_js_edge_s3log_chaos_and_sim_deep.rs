//! Wave 19 deep test suite:
//! 1. Batch-budget regressions (`SqlNode::write_loop` / `txn_size` & `Node::collect_batch` carry-over
//!    under hard per-record size caps like S2's 1 MiB limit)
//! 2. JavaScript runtime value/param/error/promise edge cases across racing producers
//! 3. Multi-node rolling producer crash + snapshot-trim-restore + late-join under NetEm faults
//! 4. Mixed `s3_lean` + `ObjectStore` `s3log` cluster under NetEm jitter/kills + producer failover + `drive()`
//! 5. Three-worker `bench_distributed` end-to-end over `S2Log` through `NetEmProxy` -> `MockS2`
//! 6. Hegel property tests for SQL & KV batch-budget non-overshoot & lossless carry-over
//! 7. Fresh hostile deterministic simulator seeds (`600..610`) + trace determinism check

mod common;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use hegel::Generator;
use serde_json::{Value as Json, json};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};

use sqlog::bench_distributed;
use sqlog::log::{AppendError, Log, MemLog, Record};
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::s3log::{Config as S3Config, Outcome as S3Outcome, Replica, S3Log, StateMachine, Submit, s3, s3_lean};
use sqlog::s3mem;
use sqlog::sim::log::Bug;
use sqlog::sim::run::{Options as SimOptions, run_seed};
use sqlog::sql::model::{CmdBatch, SqlTxn, Stmt, TxnOutcome, decode};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::state::{Batch, Outcome, Proc, Value};

use common::{NetEmControls, NetEmProfile, NetEmProxy, start_mock_s2};

/// Log wrapper enforcing a hard per-record byte limit (mirroring S2's 1 MiB record cap)
/// and recording the maximum record byte size appended.
struct CappedLog {
    inner: Arc<dyn Log>,
    limit: usize,
    max_seen: AtomicUsize,
}

impl CappedLog {
    fn new(inner: Arc<dyn Log>, limit: usize) -> Arc<Self> {
        Arc::new(Self { inner, limit, max_seen: AtomicUsize::new(0) })
    }

    fn max_seen(&self) -> usize {
        self.max_seen.load(Relaxed)
    }
}

#[async_trait]
impl Log for CappedLog {
    async fn append(&self, expected_seq: Option<u64>, body: Bytes) -> Result<u64, AppendError> {
        self.max_seen.fetch_max(body.len(), Relaxed);
        if body.len() > self.limit {
            return Err(AppendError::Other(anyhow::anyhow!(
                "record size {} exceeds hard cap {}",
                body.len(),
                self.limit
            )));
        }
        self.inner.append(expected_seq, body).await
    }

    async fn read(&self, from: u64, wait: Duration) -> anyhow::Result<Vec<Record>> {
        self.inner.read(from, wait).await
    }

    async fn trim(&self, seq: u64) -> anyhow::Result<()> {
        self.inner.trim(seq).await
    }
}

/// Deterministic incompressible hex payload of `len` bytes.
fn incompressible_hex(seed: u64, len: usize) -> String {
    let mut x = seed ^ 0x9e37_79b9_7f4a_7c15;
    let mut out = String::with_capacity(len);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    while out.len() < len {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let bytes = x.to_le_bytes();
        for b in bytes {
            if out.len() < len {
                out.push(HEX[(b >> 4) as usize] as char);
            }
            if out.len() < len {
                out.push(HEX[(b & 0xf) as usize] as char);
            }
        }
    }
    out
}

fn stmt_txn(sql: &str, params: Vec<Json>) -> SqlTxn {
    SqlTxn { stmts: vec![Stmt { sql: sql.into(), params }], ..Default::default() }
}

fn js_txn(code: &str, args: Json) -> SqlTxn {
    SqlTxn { js: Some(code.into()), args, ..Default::default() }
}

// ============================================================================
// 1. Batch-budget regression tests (SqlNode + KV Node)
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_large_parameterized_inserts_respect_max_batch_bytes_and_carry_over() {
    let raw_cmd = Arc::new(MemLog::new(Duration::from_millis(5), 0.0));
    let capped_cmd = CappedLog::new(raw_cmd.clone(), 12 * 1024);
    let fx: Arc<dyn Log> = Arc::new(MemLog::new(Duration::from_millis(2), 0.0));
    let snap: Arc<dyn Log> = Arc::new(MemLog::new(Duration::from_millis(2), 0.0));
    let logs = Logs { cmd: capped_cmd.clone(), fx: fx.clone(), snap: snap.clone() };

    let producer = SqlNode::start(
        logs.clone(),
        SqlConfig {
            producer: true,
            epoch: Duration::from_millis(25),
            max_batch_bytes: 8 * 1024,
            ..Default::default()
        },
    );
    let reader = SqlNode::start(logs, SqlConfig { producer: false, ..Default::default() });

    let r = producer
        .execute(stmt_txn("CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT NOT NULL)", vec![]))
        .await
        .unwrap();
    assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));

    // 1. Concurrent 5 KB parameterized SQL inserts + JS inserts with max_batch_bytes = 8 KB.
    //    Before the fix, `txn_size` counted each SQL param as 16 bytes and packed all of them
    //    into a single ~60 KB record, failing the 12 KB cap; AND two 5 KB txns would overshoot
    //    8 KB into a 10+ KB batch without carry-over.
    let mut expected: BTreeMap<i64, String> = BTreeMap::new();
    let mut handles = Vec::new();
    for i in 1..=16i64 {
        let payload = incompressible_hex(i as u64, 5 * 1024);
        expected.insert(i, payload.clone());
        let node = producer.clone();
        handles.push(tokio::spawn(async move {
            let txn = if i % 4 == 0 {
                js_txn("db.exec('INSERT INTO docs VALUES (?1, ?2)', [args.id, args.body]); return args.id;", json!({ "id": i, "body": payload }))
            } else {
                stmt_txn("INSERT INTO docs VALUES (?1, ?2)", vec![json!(i), json!(payload)])
            };
            node.execute(txn).await
        }));
    }
    for h in handles {
        let res = h.await.unwrap().expect("large parameterized insert must succeed");
        assert!(matches!(res.outcome, TxnOutcome::Committed { .. }), "expected commit, got {:?}", res.outcome);
    }

    // 2. A single transaction larger than max_batch_bytes (9 KB > 8 KB) must still be emitted
    //    cleanly as a single-txn batch without stalling or looping.
    let big = incompressible_hex(999, 9 * 1024);
    expected.insert(999, big.clone());
    let single = producer
        .execute(stmt_txn("INSERT INTO docs VALUES (?1, ?2)", vec![json!(999), json!(big)]))
        .await
        .expect("single oversized txn under hard cap must succeed");
    assert!(matches!(single.outcome, TxnOutcome::Committed { .. }));

    // Verify every command batch with >= 2 txns never packed two 5 KB txns together.
    let cmd_records = raw_cmd.read(0, Duration::ZERO).await.unwrap();
    assert!(capped_cmd.max_seen() <= 12 * 1024, "max_seen={} exceeded cap", capped_cmd.max_seen());
    for rec in &cmd_records {
        let batch: CmdBatch = decode(&rec.body).unwrap();
        if batch.txns.len() > 1 {
            assert!(rec.body.len() <= 8 * 1024, "multi-txn batch at seq {} was {} bytes", rec.seq, rec.body.len());
        }
    }

    // Verify reader converges identically and all rows match byte-for-byte.
    let tail = producer.progress().cmd_next;
    reader.wait_cmd(tail).await;
    assert_eq!(producer.digest(), reader.digest());
    let q = reader.query("SELECT id, body FROM docs ORDER BY id", &[], tail).await.unwrap();
    assert_eq!(q.rows.len(), expected.len());
    for row in q.rows {
        let id = row[0].as_i64().unwrap();
        let body = row[1].as_str().unwrap();
        assert_eq!(expected.get(&id).map(String::as_str), Some(body));
    }

    producer.stop();
    reader.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_node_large_puts_respect_max_batch_bytes_with_carry_in_both_modes() {
    for mode in [AppendMode::Conditional, AppendMode::Unconditional] {
        let raw = Arc::new(MemLog::new(Duration::from_millis(4), 0.0));
        let capped = CappedLog::new(raw.clone(), 10 * 1024);
        let cfg = NodeConfig {
            epoch: Duration::from_millis(25),
            max_batch_bytes: 8 * 1024,
            append: mode,
        };
        let n1 = Node::start(capped.clone(), cfg.clone());
        let n2 = Node::start(capped.clone(), cfg);

        let mut expected = BTreeMap::new();
        let mut handles = Vec::new();
        for i in 0..12usize {
            let key = format!("doc-{i:02}");
            let val = incompressible_hex(100 + i as u64, 5 * 1024);
            expected.insert(key.clone(), val.clone());
            let node = n1.clone();
            handles.push(tokio::spawn(async move {
                node.submit(Proc::Put { key, value: Value::Text(val) }).await
            }));
        }
        // Also one single Put exceeding max_batch_bytes (8.5 KB > 8 KB) to ensure it still commits.
        let single_val = incompressible_hex(777, 8700);
        expected.insert("doc-big".into(), single_val.clone());
        let single = n1.submit(Proc::Put { key: "doc-big".into(), value: Value::Text(single_val) }).await.unwrap();
        assert_eq!(single.outcome, Outcome::Committed);

        for h in handles {
            let res = h.await.unwrap().expect("kv put must succeed under cap");
            assert_eq!(res.outcome, Outcome::Committed);
        }

        assert!(capped.max_seen() <= 10 * 1024, "mode {mode:?}: record {} exceeded 10 KB", capped.max_seen());
        let recs = raw.read(0, Duration::ZERO).await.unwrap();
        for r in &recs {
            let b = Batch::decode(&r.body).unwrap();
            if b.txns.len() > 1 {
                assert!(r.body.len() <= 8 * 1024, "mode {mode:?}: multi-txn batch was {} bytes", r.body.len());
            }
        }

        n2.wait_applied(n1.next_seq()).await;
        assert_eq!(n1.with_state(|s| s.hash()), n2.with_state(|s| s.hash()));
        n2.with_state(|s| {
            for (k, v) in &expected {
                assert_eq!(s.kv.get(k), Some(&Value::Text(v.clone())));
            }
        });

        n1.stop();
        n2.stop();
    }
}

// ============================================================================
// 2. JavaScript runtime value / param / error / promise edge cases
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn js_edge_cases_and_promise_rollback_are_deterministic_across_racing_producers() {
    let mem = || -> Arc<dyn Log> { Arc::new(MemLog::new(Duration::from_millis(2), 0.0)) };
    let logs = Logs { cmd: mem(), fx: mem(), snap: mem() };
    let p1 = SqlNode::start(logs.clone(), SqlConfig { producer: true, epoch: Duration::ZERO, ..Default::default() });
    let p2 = SqlNode::start(logs.clone(), SqlConfig { producer: true, epoch: Duration::ZERO, ..Default::default() });
    let reader = SqlNode::start(logs, SqlConfig { producer: false, ..Default::default() });

    let setup = p1
        .execute(stmt_txn("CREATE TABLE items(id INTEGER PRIMARY KEY, val TEXT, raw BLOB, num REAL)", vec![]))
        .await
        .unwrap();
    assert!(matches!(setup.outcome, TxnOutcome::Committed { .. }));

    // Valid JS edge return values & types.
    let valid_cases: Vec<(&str, Json, Json)> = vec![
        ("/* undefined return */", Json::Null, Json::Null),
        ("return null;", Json::Null, Json::Null),
        ("return [NaN, Infinity, -Infinity, -0, true, false, ''];", Json::Null, json!([null, null, null, 0, true, false, ""])),
        ("return { emoji: '🚀🦀日本語', nested: { a: [1, 2, { b: 'ok' }] } };", Json::Null, json!({ "emoji": "🚀🦀日本語", "nested": { "a": [1, 2, { "b": "ok" }] } })),
        ("return new Date(1700000000000).toISOString();", Json::Null, json!("2023-11-14T22:13:20.000Z")),
        ("return Array.from(new Uint8Array([0, 127, 255]));", Json::Null, json!([0, 127, 255])),
        // Trailing single-line comment with no newline at EOF
        ("return args.x + 1; // trailing comment no newline", json!({"x": 41}), json!(42)),
        // INSERT ... RETURNING via db.query + NULL/INT/REAL/TEXT/BLOB round-trip
        (
            "db.exec('INSERT INTO items VALUES (1, ?1, X\\'deadbeef\\', 3.5)', [null]); \
             const r = db.query('INSERT INTO items VALUES (2, ?1, X\\'0102\\', ?2) RETURNING id, val, raw, num', ['hi', 2.25]); \
             const all = db.query('SELECT id, val, raw, num FROM items ORDER BY id'); \
             return { ret: r, all };",
            Json::Null,
            json!({
                "ret": [{ "id": 2, "val": "hi", "raw": "0102", "num": 2.25 }],
                "all": [
                    { "id": 1, "val": null, "raw": "deadbeef", "num": 3.5 },
                    { "id": 2, "val": "hi", "raw": "0102", "num": 2.25 }
                ]
            }),
        ),
        // Catching a SQL constraint error in JS try/catch and continuing cleanly
        (
            "let caught = false; \
             try { db.exec('INSERT INTO items VALUES (1, \"dup\", NULL, 0)'); } catch (e) { caught = true; } \
             db.exec('INSERT INTO items VALUES (3, \"after_catch\", NULL, 1.0)'); \
             return { caught, count: db.query('SELECT count(*) AS c FROM items')[0].c };",
            Json::Null,
            json!({ "caught": true, "count": 3 }),
        ),
        // Duplicate column names and undefined element inside params array
        (
            "const r = db.query('SELECT 1 AS dup, 2 AS dup, ?1 AS u', [undefined]); return r;",
            Json::Null,
            json!([{ "dup": 2, "u": null }]),
        ),
    ];

    for (idx, (code, args, want)) in valid_cases.into_iter().enumerate() {
        let node = if idx % 2 == 0 { &p1 } else { &p2 };
        let res = node.execute(js_txn(code, args)).await.unwrap();
        match res.outcome {
            TxnOutcome::Committed { result, .. } => assert_eq!(result, Some(want), "case {idx} mismatch"),
            TxnOutcome::Aborted { error } => panic!("case {idx} unexpectedly aborted: {error}"),
        }
    }

    // Invalid JS edge cases that MUST abort cleanly and leave zero partial writes.
    let abort_cases: Vec<&str> = vec![
        // Circular reference in return value
        "db.exec('INSERT INTO items VALUES (100, \"ghost\", NULL, 0)'); const a = {}; a.self = a; return a;",
        // BigInt return value
        "db.exec('INSERT INTO items VALUES (101, \"ghost\", NULL, 0)'); return 123n;",
        // BigInt param
        "db.exec('INSERT INTO items VALUES (102, \"ghost\", NULL, 0)'); return db.query('SELECT ?1', [1n]);",
        // Non-array param
        "db.exec('INSERT INTO items VALUES (103, \"ghost\", NULL, 0)'); return db.query('SELECT 1', 'not-an-array');",
        // Unserializable function param (JSON.stringify returns undefined)
        "db.exec('INSERT INTO items VALUES (104, \"ghost\", NULL, 0)'); return db.query('SELECT 1', () => {});",
        // db.exec on SELECT (returns rows error)
        "db.exec('INSERT INTO items VALUES (105, \"ghost\", NULL, 0)'); return db.exec('SELECT 1');",
        // Queued Promise job mutating DB followed by synchronous throw -> ENTIRE txn including job write must roll back!
        "Promise.resolve().then(() => { db.exec('INSERT INTO items VALUES (106, \"ghost_promise\", NULL, 0)'); }); throw new Error('sync_abort');",
        // Synchronous write followed by unhandled promise rejection -> ENTIRE txn must roll back!
        "db.exec('INSERT INTO items VALUES (107, \"ghost_rej\", NULL, 0)'); Promise.reject(new Error('async_abort')); return 'ok';",
    ];

    for (idx, code) in abort_cases.into_iter().enumerate() {
        let node = if idx % 2 == 0 { &p2 } else { &p1 };
        let res = node.execute(js_txn(code, Json::Null)).await.unwrap();
        assert!(matches!(res.outcome, TxnOutcome::Aborted { .. }), "abort case {idx} unexpectedly committed: {:?}", res.outcome);
    }

    let tail = p1.progress().cmd_next.max(p2.progress().cmd_next);
    p1.wait_cmd(tail).await;
    p2.wait_cmd(tail).await;
    reader.wait_cmd(tail).await;

    // Verify no ghost rows survived and all 3 nodes are bit-identical with zero divergence.
    let q = reader.query("SELECT id FROM items ORDER BY id", &[], tail).await.unwrap();
    assert_eq!(q.rows, vec![vec![json!(1)], vec![json!(2)], vec![json!(3)]]);
    assert_eq!(p1.digest(), p2.digest());
    assert_eq!(p1.digest(), reader.digest());
    assert_eq!(p1.stats.diverged.load(Relaxed), 0);
    assert_eq!(p2.stats.diverged.load(Relaxed), 0);
    let ic = reader.query("PRAGMA integrity_check", &[], tail).await.unwrap();
    assert_eq!(ic.rows, vec![vec![json!("ok")]]);

    p1.stop();
    p2.stop();
    reader.stop();
}

// ============================================================================
// 3. Rolling producer crash + snapshot-trim-restore + late join under NetEm
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_rolling_producer_crash_snapshot_trim_and_late_join_under_netem() {
    let (s2_addr, _s2_state, s2_abort) = start_mock_s2().await;
    let controls = NetEmControls::clean();
    let proxy = NetEmProxy::start(s2_addr, controls.clone()).await;
    let base = format!("http://{}/v1", proxy.addr);

    let connect_logs = || {
        let base = base.clone();
        async move {
            let cmd: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "roll-cmd", "tok", true).await.unwrap());
            let fx: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "roll-fx", "tok", true).await.unwrap());
            let snap: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "roll-snap", "tok", true).await.unwrap());
            Logs { cmd, fx, snap }
        }
    };

    let p1 = SqlNode::start(connect_logs().await, SqlConfig { producer: true, snapshot_every: 4, epoch: Duration::from_millis(5), ..Default::default() });
    let p2 = SqlNode::start(connect_logs().await, SqlConfig { producer: true, snapshot_every: 4, epoch: Duration::from_millis(5), ..Default::default() });
    let r1 = SqlNode::start(connect_logs().await, SqlConfig { producer: false, ..Default::default() });

    let setup = p1
        .execute(SqlTxn {
            stmts: vec![
                Stmt { sql: "CREATE TABLE acct(id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)".into(), params: vec![] },
                Stmt { sql: "INSERT INTO acct VALUES (0, 1000), (1, 1000), (2, 1000), (3, 1000)".into(), params: vec![] },
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(setup.outcome, TxnOutcome::Committed { .. }));

    // Enable mild NetEm jitter + slicing.
    controls.apply(NetEmProfile {
        c2s_delay_ms: 4,
        s2c_delay_ms: 4,
        c2s_slice: 4096,
        s2c_slice: 4096,
        ..Default::default()
    });

    let transfer = |from: i64, to: i64, amt: i64, use_js: bool| {
        if use_js {
            js_txn(
                "const [{ bal }] = db.query('SELECT bal FROM acct WHERE id = ?1', [args.from]); \
                 if (bal < args.amt) throw new Error('insufficient'); \
                 db.exec('UPDATE acct SET bal = bal - ?1 WHERE id = ?2', [args.amt, args.from]); \
                 db.exec('UPDATE acct SET bal = bal + ?1 WHERE id = ?2', [args.amt, args.to]); \
                 return bal - args.amt;",
                json!({ "from": from, "to": to, "amt": amt }),
            )
        } else {
            SqlTxn {
                stmts: vec![
                    Stmt { sql: "UPDATE acct SET bal = bal - ?1 WHERE id = ?2".into(), params: vec![json!(amt), json!(from)] },
                    Stmt { sql: "UPDATE acct SET bal = bal + ?1 WHERE id = ?2".into(), params: vec![json!(amt), json!(to)] },
                ],
                ..Default::default()
            }
        }
    };

    // Wave A: write through p1 & p2 until first snapshot lands.
    for i in 0..10i64 {
        let node = if i % 2 == 0 { &p1 } else { &p2 };
        let res = node.execute(transfer(i % 4, (i + 1) % 4, 10, i % 3 == 0)).await.unwrap();
        assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
    }

    // Brief network partition, then heal and kill p1!
    controls.partition();
    sleep(Duration::from_millis(80)).await;
    controls.heal();
    controls.apply(NetEmProfile { c2s_delay_ms: 3, s2c_delay_ms: 3, ..Default::default() });
    p1.stop();

    // Wave B: keep writing through p2 so snapshots + trims advance while p1 is dead.
    for i in 10..24i64 {
        let res = p2.execute(transfer(i % 4, (i + 2) % 4, 7, i % 2 == 0)).await.unwrap();
        assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
    }

    // Boot a brand-new producer p3 and reader r2 after trims, then kill p2!
    let p3 = SqlNode::start(connect_logs().await, SqlConfig { producer: true, snapshot_every: 4, epoch: Duration::from_millis(5), ..Default::default() });
    let r2 = SqlNode::start(connect_logs().await, SqlConfig { producer: false, ..Default::default() });
    let mid_tail = p2.progress().cmd_next;
    timeout(Duration::from_secs(15), p3.wait_cmd(mid_tail)).await.expect("p3 catchup timed out");
    p2.stop();

    // Wave C: p3 takes over production cleanly.
    controls.heal();
    for i in 24..34i64 {
        let res = p3.execute(transfer(i % 4, (i + 3) % 4, 5, i % 2 == 1)).await.unwrap();
        assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
    }

    let final_tail = p3.progress().cmd_next;
    let late = SqlNode::start(connect_logs().await, SqlConfig { producer: false, ..Default::default() });
    for n in [&r1, &r2, &late] {
        timeout(Duration::from_secs(15), n.wait_cmd(final_tail)).await.expect("node catchup timed out");
    }

    // Wait for fx_next to settle across all surviving nodes (in case a final snapshot announcement lands).
    let target_fx = [&p3, &r1, &r2, &late].iter().map(|n| n.progress().fx_next).max().unwrap();
    for n in [&p3, &r1, &r2, &late] {
        timeout(Duration::from_secs(10), n.wait_fx(target_fx)).await.expect("fx settle timed out");
    }

    let digest = p3.digest();
    for n in [&p3, &r1, &r2, &late] {
        assert_eq!(n.digest(), digest, "digest mismatch across surviving/late nodes");
        let sum = n.query("SELECT sum(bal) FROM acct", &[], final_tail).await.unwrap();
        assert_eq!(sum.rows, vec![vec![json!(4000)]], "money conservation violated");
        let ic = n.query("PRAGMA integrity_check", &[], final_tail).await.unwrap();
        assert_eq!(ic.rows, vec![vec![json!("ok")]]);
    }
    assert_eq!(p1.stats.diverged.load(Relaxed), 0);
    assert_eq!(p2.stats.diverged.load(Relaxed), 0);
    assert_eq!(p3.stats.diverged.load(Relaxed), 0);
    assert!(p1.stats.snapshots.load(Relaxed) + p2.stats.snapshots.load(Relaxed) + p3.stats.snapshots.load(Relaxed) >= 2);
    assert!(late.stats.restores.load(Relaxed) >= 1, "late node should have restored from snapshot");

    p3.stop();
    r1.stop();
    r2.stop();
    late.stop();
    drop(proxy);
    s2_abort.abort();
}

// ============================================================================
// 4. Mixed `s3_lean` + `ObjectStore` `s3log` under NetEm + producer failover + `drive()`
// ============================================================================

#[derive(Clone, Default, PartialEq, Debug)]
struct KvCounter(BTreeMap<String, i64>);

impl StateMachine for KvCounter {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        let s = std::str::from_utf8(body).unwrap_or("");
        let (k, delta) = s.split_once(':').unwrap_or(("bad", "0"));
        let d: i64 = delta.parse().unwrap_or(0);
        let e = self.0.entry(k.to_string()).or_default();
        *e += d;
        format!("{k}={e}").into_bytes()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3log_mixed_lean_and_objectstore_clients_under_netem_and_producer_failover() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s3_addr = listener.local_addr().unwrap();
    let s3_srv = tokio::spawn(async move {
        let _ = s3mem::serve(listener).await;
    })
    .abort_handle();

    let controls = NetEmControls::clean();
    let proxy = NetEmProxy::start(s3_addr, controls.clone()).await;
    let endpoint = format!("http://{}", proxy.addr);

    let cfg = S3Config {
        lag: Duration::from_millis(120),
        poll: Duration::from_millis(15),
        max_batch: 25,
    };
    let lean_store = s3_lean(&endpoint, "sqlog", "ak", "sk", "us-east-1").unwrap();
    let os_store = s3(&endpoint, "sqlog", "ak", "sk", "us-east-1").unwrap();

    let log_lean = S3Log::new(lean_store, "mix-chaos", cfg.clone());
    let log_os = S3Log::new(os_store, "mix-chaos", cfg);

    // Producer 1 uses lean client, Producer 2 uses object_store client,
    // Reader uses object_store, Driver (passive) uses lean client.
    let (p1, p1_h) = Replica::start(log_lean.clone(), KvCounter::default(), true);
    let (p2, p2_h) = Replica::start(log_os.clone(), KvCounter::default(), true);
    let (reader, reader_h) = Replica::start(log_os.clone(), KvCounter::default(), false);
    let driver = Replica::passive(log_lean.clone(), KvCounter::default());

    controls.apply(NetEmProfile {
        c2s_delay_ms: 3,
        s2c_delay_ms: 3,
        c2s_slice: 2048,
        s2c_slice: 2048,
        ..Default::default()
    });

    // Mid-run chaos task: kill connections once, then kill producer 1!
    let p1_kill = p1_h.clone();
    let ctrl_chaos = controls.clone();
    let chaos = tokio::spawn(async move {
        sleep(Duration::from_millis(250)).await;
        ctrl_chaos.kill_all();
        sleep(Duration::from_millis(300)).await;
        p1_kill.abort();
        sleep(Duration::from_millis(200)).await;
        ctrl_chaos.heal();
    });

    // 8 concurrent clients alternating lean & object_store, including intentional late PUTs (> lag)
    // and passive `drive()` waiters.
    let mut client_handles = Vec::new();
    for cid in 0..8usize {
        let log = if cid % 2 == 0 { log_lean.clone() } else { log_os.clone() };
        let r = reader.clone();
        let d = driver.clone();
        client_handles.push(tokio::spawn(async move {
            let mut records = Vec::new();
            for step in 0..10usize {
                let body = format!("k{}:{}", (cid + step) % 5, (step as i64) + 1).into_bytes();
                // Every 5th submission pauses longer than lag to force `Submit::Unknown`.
                let pause = if step % 5 == 4 { Duration::from_millis(200) } else { Duration::ZERO };
                let sub = log.submit(body, pause).await;
                let name = match &sub {
                    Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
                };
                let outcome = if cid == 0 {
                    timeout(Duration::from_secs(12), d.drive(&name, Duration::from_millis(15)..=Duration::from_millis(40)))
                        .await
                        .expect("drive timed out")
                        .expect("drive failed")
                } else {
                    timeout(Duration::from_secs(12), r.wait_outcome(&name))
                        .await
                        .expect("wait_outcome timed out")
                        .expect("wait_outcome failed")
                };
                records.push((sub, outcome));
            }
            records
        }));
    }

    let mut all_samples = Vec::new();
    for h in client_handles {
        all_samples.extend(h.await.unwrap());
    }
    chaos.await.unwrap();

    // Final barrier command to ensure every earlier command is decided.
    let fin = loop {
        if let Submit::Acked(n) = log_lean.submit(b"k0:0".to_vec(), Duration::ZERO).await {
            break n;
        }
        sleep(Duration::from_millis(20)).await;
    };
    let fin_out = timeout(Duration::from_secs(10), driver.drive(&fin, Duration::from_millis(15)..=Duration::from_millis(40)))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(fin_out, S3Outcome::Ran(_)));

    // Audit effect log and every client observation.
    let effects = log_lean.effects().await.unwrap();
    assert!(!effects.is_empty());
    let mut ran: HashMap<String, Vec<u8>> = HashMap::new();
    let mut replay = KvCounter::default();
    let mut prev_name = String::new();
    for fx in &effects {
        for t in &fx.txns {
            assert!(t.name > prev_name, "out-of-order txn {} <= {}", t.name, prev_name);
            assert!(t.name <= fx.last);
            let want = replay.execute(&t.body);
            assert_eq!(want, t.result, "replay mismatch on {}", t.name);
            assert!(ran.insert(t.name.clone(), t.result.clone()).is_none(), "duplicate execution of {}", t.name);
            prev_name = t.name.clone();
        }
    }

    let (mut acked, mut unknown, mut dead) = (0usize, 0usize, 0usize);
    for (sub, outcome) in &all_samples {
        let name = match sub {
            Submit::Acked(n) => {
                acked += 1;
                assert!(ran.contains_key(n), "Acked command {n} never executed!");
                n
            }
            Submit::Unknown(n) => {
                unknown += 1;
                n
            }
        };
        let truth = ran.get(name).map_or(S3Outcome::Dead, |r| S3Outcome::Ran(r.clone()));
        assert_eq!(*outcome, truth, "client saw {outcome:?} but effect log says {truth:?} for {name}");
        if *outcome == S3Outcome::Dead {
            dead += 1;
        }
    }
    assert!(acked > 0 && unknown > 0, "expected both acked ({acked}) and unknown ({unknown}) submits");
    let _ = dead;

    // All live replicas must catch up to exact replay state with zero divergence.
    driver.catch_up().await.unwrap();
    p2.catch_up().await.unwrap();
    reader.catch_up().await.unwrap();
    assert_eq!(driver.state(), replay);
    assert_eq!(p2.state(), replay);
    assert_eq!(reader.state(), replay);
    assert_eq!(p1.stats.diverged.load(Relaxed), 0);
    assert_eq!(p2.stats.diverged.load(Relaxed), 0);
    assert_eq!(reader.stats.diverged.load(Relaxed), 0);
    assert_eq!(driver.stats.diverged.load(Relaxed), 0);

    p1_h.abort();
    p2_h.abort();
    reader_h.abort();
    drop(proxy);
    s3_srv.abort();
}

// ============================================================================
// 5. Three-worker `bench_distributed` over `S2Log` through `NetEmProxy` -> `MockS2`
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_bench_three_workers_over_netem_s2_conserves_money_and_rejects_reuse() {
    let (s2_addr, _s2_state, s2_abort) = start_mock_s2().await;
    let controls = NetEmControls::clean();
    controls.apply(NetEmProfile {
        c2s_delay_ms: 2,
        s2c_delay_ms: 2,
        c2s_slice: 4096,
        s2c_slice: 4096,
        ..Default::default()
    });
    let proxy = NetEmProxy::start(s2_addr, controls.clone()).await;
    let base = format!("http://{}/v1", proxy.addr);

    let node_cfg = NodeConfig {
        epoch: Duration::from_millis(5),
        append: AppendMode::Unconditional,
        ..Default::default()
    };
    let identity = bench_distributed::Identity::new("bench-b".into(), "bench-s".into(), &node_cfg);

    let mut urls = Vec::new();
    let mut servers = Vec::new();
    for _ in 0..3 {
        let log: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "bench-s", "tok", false).await.unwrap());
        let worker = bench_distributed::Worker::new(log, node_cfg.clone(), identity.clone()).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        urls.push(format!("http://{}", listener.local_addr().unwrap()));
        servers.push(tokio::spawn(async move {
            let _ = axum::serve(listener, bench_distributed::router(worker)).await;
        }));
    }

    let report = bench_distributed::run(bench_distributed::Config {
        workers: urls.clone(),
        clients: 9,
        accounts: 20,
        duration: Duration::from_millis(400),
    })
    .await
    .expect("distributed bench failed");

    assert!(report.pass, "distributed bench report did not pass: {report:?}");
    assert_eq!(report.writers.len(), 3);
    assert_eq!(report.snapshots.len(), 3);
    let hashes: HashSet<u64> = report.snapshots.iter().map(|s| s.hash).collect();
    assert_eq!(hashes.len(), 1, "workers converged to different state hashes");
    assert!(report.writers.iter().all(|w| w.load.timed.count + w.load.drained.count > 0));
    assert_eq!(report.aggregate.errors, 0);
    assert_eq!(report.metrics.append_errors, 0);

    // Reusing already-verified workers for a second run MUST fail.
    let reuse = bench_distributed::run(bench_distributed::Config {
        workers: urls,
        clients: 3,
        accounts: 10,
        duration: Duration::from_millis(100),
    })
    .await;
    assert!(reuse.is_err(), "reusing verified workers should fail");

    for s in servers {
        s.abort();
    }
    drop(proxy);
    s2_abort.abort();
}

// ============================================================================
// 6. Hegel property test: SQL & KV batching never overshoot multi-txn batches or lose txns
// ============================================================================

#[test]
fn hegel_sql_and_kv_batch_budget_carry_preserves_all_txns_and_bounds_batches() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    hegel::Hegel::new(|tc| {
        let max_batch_bytes = tc.draw(hegel::generators::integers::<usize>().min_value(384).max_value(2048));
        let n_txns = tc.draw(hegel::generators::integers::<usize>().min_value(2).max_value(12));
        let sizes: Vec<usize> = tc.draw(
            hegel::generators::vecs(hegel::generators::integers::<usize>().min_value(64).max_value(900))
                .min_size(n_txns)
                .max_size(n_txns),
        );
        let use_sql = tc.draw(hegel::generators::booleans());

        rt.block_on(async move {
            if use_sql {
                let raw_cmd = Arc::new(MemLog::new(Duration::from_millis(2), 0.0));
                let logs = Logs {
                    cmd: raw_cmd.clone(),
                    fx: Arc::new(MemLog::new(Duration::ZERO, 0.0)),
                    snap: Arc::new(MemLog::new(Duration::ZERO, 0.0)),
                };
                let node = SqlNode::start(
                    logs,
                    SqlConfig {
                        producer: true,
                        epoch: Duration::from_millis(15),
                        max_batch_bytes,
                        ..Default::default()
                    },
                );
                let init = node.execute(stmt_txn("CREATE TABLE p(id INTEGER PRIMARY KEY, s TEXT)", vec![])).await.unwrap();
                assert!(matches!(init.outcome, TxnOutcome::Committed { .. }));

                let mut handles = Vec::with_capacity(sizes.len());
                for (i, sz) in sizes.iter().enumerate() {
                    let n = node.clone();
                    let body = incompressible_hex(i as u64 + 1, *sz);
                    handles.push(tokio::spawn(async move {
                        n.execute(stmt_txn("INSERT INTO p VALUES (?1, ?2)", vec![json!(i as i64), json!(body)])).await
                    }));
                }
                for h in handles {
                    let res = h.await.unwrap().unwrap();
                    assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
                }
                let q = node.query("SELECT count(*) FROM p", &[], node.progress().cmd_next).await.unwrap();
                assert_eq!(q.rows, vec![vec![json!(sizes.len() as i64)]]);

                // Every multi-txn CmdBatch must have sum of payload sizes <= max_batch_bytes.
                for r in raw_cmd.read(0, Duration::ZERO).await.unwrap() {
                    let b: CmdBatch = decode(&r.body).unwrap();
                    if b.txns.len() > 1 {
                        let sum_param_bytes: usize = b
                            .txns
                            .iter()
                            .flat_map(|t| &t.stmts)
                            .flat_map(|s| &s.params)
                            .filter_map(|p| p.as_str().map(str::len))
                            .sum();
                        assert!(
                            sum_param_bytes <= max_batch_bytes,
                            "multi-txn SQL batch param bytes {} exceeded max_batch_bytes {}",
                            sum_param_bytes,
                            max_batch_bytes
                        );
                    }
                }
                node.stop();
            } else {
                let raw = Arc::new(MemLog::new(Duration::from_millis(2), 0.0));
                let node = Node::start(
                    raw.clone(),
                    NodeConfig {
                        epoch: Duration::from_millis(15),
                        max_batch_bytes,
                        append: AppendMode::Unconditional,
                    },
                );
                let mut handles = Vec::with_capacity(sizes.len());
                for (i, sz) in sizes.iter().enumerate() {
                    let n = node.clone();
                    let val = incompressible_hex(1000 + i as u64, *sz);
                    handles.push(tokio::spawn(async move {
                        n.submit(Proc::Put { key: format!("k{i}"), value: Value::Text(val) }).await
                    }));
                }
                for h in handles {
                    assert_eq!(h.await.unwrap().unwrap().outcome, Outcome::Committed);
                }
                node.with_state(|s| assert_eq!(s.kv.len(), sizes.len()));

                for r in raw.read(0, Duration::ZERO).await.unwrap() {
                    let b = Batch::decode(&r.body).unwrap();
                    if b.txns.len() > 1 {
                        let sum_val_bytes: usize = b
                            .txns
                            .iter()
                            .filter_map(|p| match p {
                                Proc::Put { value: Value::Text(s), .. } => Some(s.len()),
                                _ => None,
                            })
                            .sum();
                        assert!(
                            sum_val_bytes <= max_batch_bytes,
                            "multi-txn KV batch value bytes {} exceeded max_batch_bytes {}",
                            sum_val_bytes,
                            max_batch_bytes
                        );
                    }
                }
                node.stop();
            }
        });
    })
    .settings(hegel::Settings::new().test_cases(24))
    .run();
}

// ============================================================================
// 7. Fresh hostile deterministic simulator seeds (600..610) + trace determinism
// ============================================================================

#[test]
fn sim_seeds_600_to_609_hostile_clean_and_deterministic() {
    let opts = SimOptions { secs: 20, bug: Bug::None, hostile: true };
    let mut first_trace = None;
    for seed in 600..610 {
        let (report, _) = run_seed(seed, &opts);
        assert!(report.failures.is_empty(), "seed {seed} failed: {:?}", report.failures);
        assert!(report.committed > 0, "seed {seed} made no progress");
        if seed == 600 {
            first_trace = Some(report.trace);
        }
    }
    // Determinism check: re-running seed 600 must produce the exact same trace hash.
    let (repeat, _) = run_seed(600, &opts);
    assert!(repeat.failures.is_empty());
    assert_eq!(Some(repeat.trace), first_trace, "seed 600 trace is not deterministic");
}

// Dummy usage so `Generator` import stays clean if needed — let's add a tiny Hegel check using `.map`
#[test]
fn hegel_s3log_fx_name_and_bound_strict_ordering() {
    hegel::Hegel::new(|tc| {
        let (a, b) = tc.draw(
            hegel::generators::integers::<u64>()
                .min_value(0)
                .max_value(u64::MAX / 2)
                .map(|x| (x, x.saturating_add(1))),
        );
        assert!(sqlog::s3log::fx_name(a) < sqlog::s3log::fx_name(b));
        let ms = tc.draw(hegel::generators::integers::<u64>().min_value(0).max_value((1u64 << 47) - 2));
        assert!(sqlog::s3log::bound(ms) < sqlog::s3log::bound(ms + 1));
    })
    .settings(hegel::Settings::new().test_cases(200))
    .run();
}
