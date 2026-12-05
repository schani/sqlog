mod common;

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use hegel::generators as gs;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::Notify;

use sqlog::bench::{self, BenchConfig};
use sqlog::bench_distributed::{self, Identity, Report as DistReport, Worker};
use sqlog::log::{AppendError, Log, MemLog, Record};
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::s3log::{Config as S3Config, Outcome as S3Outcome, Replica, S3Log, StateMachine, Submit};
use sqlog::sim::checker::{self, Mop, Op, Order, Status};
use sqlog::sim::log::Bug;
use sqlog::sim::run::{Options as SimOptions, run_seed};
use sqlog::sql::bench::{self as sql_bench, SqlBenchConfig};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::state::{Outcome, Proc, Value};

use common::{NetEmControls, NetEmProfile, NetEmProxy, start_mock_s2, start_s3mem, wait_sql_quiesced};

// --- Helper Log wrapper that counts reads and can pause appends ---

struct GateLog {
    inner: Arc<MemLog>,
    paused: AtomicBool,
    gate: Notify,
    reads: AtomicU64,
    fail_appends: AtomicBool,
}

impl GateLog {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(MemLog::new(Duration::ZERO, 0.0)),
            paused: AtomicBool::new(false),
            gate: Notify::new(),
            reads: AtomicU64::new(0),
            fail_appends: AtomicBool::new(false),
        })
    }

    fn pause_appends(&self) {
        self.paused.store(true, Ordering::SeqCst);
    }

    fn resume_appends(&self) {
        self.paused.store(false, Ordering::SeqCst);
        self.gate.notify_waiters();
    }
}

#[async_trait]
impl Log for GateLog {
    async fn append(&self, expected: Option<u64>, body: Bytes) -> Result<u64, AppendError> {
        while self.paused.load(Ordering::SeqCst) {
            self.gate.notified().await;
        }
        if self.fail_appends.load(Ordering::SeqCst) {
            return Err(AppendError::Other(anyhow::anyhow!("injected append failure")));
        }
        self.inner.append(expected, body).await
    }

    async fn read(&self, from: u64, wait: Duration) -> anyhow::Result<Vec<Record>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.inner.read(from, wait.min(Duration::from_millis(50))).await
    }

    async fn trim(&self, seq: u64) -> anyhow::Result<()> {
        self.inner.trim(seq).await
    }
}

// --- Test 1: Node::stop breaks Arc<Node> cycle and fails pending & subsequent submits ---

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_stop_breaks_arc_cycle_and_fails_pending_submits() {
    let log = GateLog::new();
    let node = Node::start(log.clone(), NodeConfig::default());
    let weak = Arc::downgrade(&node);

    let r = node.submit(Proc::Put { key: "k".into(), value: Value::Int(42) }).await.unwrap();
    assert_eq!(r.outcome, Outcome::Committed);
    assert_eq!(node.get("k", r.seq + 1).await.1, Some(Value::Int(42)));

    // Pause appends so a submission is stuck in-flight inside write_loop.
    log.pause_appends();
    let n2 = node.clone();
    let inflight = tokio::spawn(async move {
        n2.submit(Proc::Incr { key: "k".into(), by: 1 }).await
    });
    tokio::time::sleep(Duration::from_millis(25)).await;

    // Stopping the node must immediately fail both in-flight and future submissions.
    node.stop();
    let err = tokio::time::timeout(Duration::from_secs(2), inflight)
        .await
        .expect("inflight submit did not unwind")
        .unwrap()
        .unwrap_err();
    assert!(format!("{err:#}").contains("stopped"), "unexpected inflight error: {err:#}");

    let err2 = node.submit(Proc::Delete { key: "k".into() }).await.unwrap_err();
    assert!(format!("{err2:#}").contains("stopped"), "unexpected post-stop error: {err2:#}");

    // Dropping our last strong reference must reclaim the Node (no leaked Arc inside tasks).
    drop(node);
    log.resume_appends();
    for _ in 0..50 {
        if weak.upgrade().is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(weak.upgrade().is_none(), "Node leaked after stop() and drop()");

    // After reclamation, background tail_loop must no longer poll the log.
    let reads_before = log.reads.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let reads_after = log.reads.load(Ordering::Relaxed);
    assert_eq!(reads_before, reads_after, "stopped Node kept polling log");
}

// --- Test 2: Worker drop stops its Node; bench::run & sql::bench::run reject overflow & clean up on early error ---

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_drop_and_bench_overflow_and_early_error_cleanup() {
    // Worker drop must stop background tail polling.
    let log = GateLog::new();
    let id = Identity::new("b".into(), "s".into(), &NodeConfig::default());
    let worker = Worker::new(log.clone(), NodeConfig::default(), id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let active_reads = log.reads.load(Ordering::Relaxed);
    assert!(active_reads > 0, "worker should poll while alive");
    drop(worker);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let reads_after_drop = log.reads.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(reads_after_drop, log.reads.load(Ordering::Relaxed), "dropped Worker kept polling log");

    // Oversized account count must be rejected cleanly before overflowing i64.
    let mem: Arc<dyn Log> = Arc::new(MemLog::new(Duration::ZERO, 0.0));
    let err = bench::run(
        {
            let mem = mem.clone();
            async move || Ok(mem.clone())
        },
        BenchConfig {
            writers: 1,
            replicas: 0,
            clients: 1,
            accounts: usize::MAX,
            duration: Duration::from_millis(10),
            node: NodeConfig::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("too many accounts"), "unexpected err: {err:#}");

    let sql_err = sql_bench::run(
        async || {
            Ok(Logs {
                cmd: Arc::new(MemLog::new(Duration::ZERO, 0.0)),
                fx: Arc::new(MemLog::new(Duration::ZERO, 0.0)),
                snap: Arc::new(MemLog::new(Duration::ZERO, 0.0)),
            })
        },
        SqlBenchConfig {
            writers: 0,
            producers: 1,
            readers: 0,
            clients: 1,
            accounts: usize::MAX,
            duration: Duration::from_millis(10),
            js: false,
            node: SqlConfig::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(format!("{sql_err:#}").contains("too many accounts"), "unexpected sql err: {sql_err:#}");

    // Early failure during bench::run seeding must stop all spawned Nodes cleanly.
    let failing = GateLog::new();
    failing.fail_appends.store(true, Ordering::SeqCst);
    let err = bench::run(
        {
            let failing = failing.clone();
            async move || Ok(failing.clone() as Arc<dyn Log>)
        },
        BenchConfig {
            writers: 2,
            replicas: 1,
            clients: 2,
            accounts: 4,
            duration: Duration::from_millis(20),
            node: NodeConfig::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(format!("{err:#}").contains("injected append failure"), "unexpected err: {err:#}");
    tokio::time::sleep(Duration::from_millis(80)).await;
    let r0 = failing.reads.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(r0, failing.reads.load(Ordering::Relaxed), "failed bench::run leaked Node tail loops");
}

// --- Test 3: Distributed bench CLI over NetEmProxy latency + JSON pass & fail reports ---

async fn spawn_worker_http(log: Arc<dyn Log>, mode: AppendMode) -> (std::net::SocketAddr, tokio::task::AbortHandle) {
    let cfg = NodeConfig { append: mode, ..NodeConfig::default() };
    let id = Identity::new("test-basin".into(), "test-stream".into(), &cfg);
    let worker = Worker::new(log, cfg, id).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, bench_distributed::router(worker)).await;
    })
    .abort_handle();
    (addr, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_bench_over_netem_latency_and_cli_json_output() {
    let log: Arc<dyn Log> = Arc::new(MemLog::new(Duration::from_millis(2), 0.0));
    let (w1_addr, w1_h) = spawn_worker_http(log.clone(), AppendMode::Conditional).await;
    let (w2_addr, w2_h) = spawn_worker_http(log.clone(), AppendMode::Conditional).await;

    let c1 = NetEmControls::clean();
    c1.apply(NetEmProfile { c2s_delay_ms: 8, s2c_delay_ms: 8, ..Default::default() });
    let p1 = NetEmProxy::start(w1_addr, c1).await;

    let c2 = NetEmControls::clean();
    c2.apply(NetEmProfile { c2s_delay_ms: 12, s2c_delay_ms: 12, ..Default::default() });
    let p2 = NetEmProxy::start(w2_addr, c2).await;

    let tmp_dir = std::env::temp_dir().join(format!("sqlog-dist-cli-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let ok_path = tmp_dir.join("pass.json");
    let fail_path = tmp_dir.join("fail.json");

    let bin = env!("CARGO_BIN_EXE_sqlog");
    let u1 = p1.http_endpoint();
    let u2 = p2.http_endpoint();

    let output = tokio::task::spawn_blocking({
        let ok_path = ok_path.clone();
        let u1 = u1.clone();
        let u2 = u2.clone();
        move || {
            Command::new(bin)
                .args([
                    "bench",
                    "--worker", &u1,
                    "--worker", &u2,
                    "--clients", "6",
                    "--accounts", "16",
                    "--seconds", "1",
                    "--output", ok_path.to_str().unwrap(),
                ])
                .output()
                .expect("run sqlog bench --worker")
        }
    })
    .await
    .unwrap();
    assert!(
        output.status.success(),
        "cli distributed bench failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let report: DistReport = serde_json::from_slice(&std::fs::read(&ok_path).unwrap()).unwrap();
    assert!(report.pass, "distributed report did not pass: {report:?}");
    assert_eq!(report.writers.len(), 2);
    assert_eq!(report.snapshots.len(), 2);
    assert_eq!(report.snapshots[0].hash, report.snapshots[1].hash);
    assert_eq!(report.snapshots[0].total, 16 * 1000);
    assert!(report.latency.p50_ms <= report.latency.p90_ms + 1e-6);
    assert!(report.latency.p90_ms <= report.latency.p99_ms + 1e-6);
    assert!(report.latency.p99_ms <= report.latency.max_ms + 1e-6);

    // Reusing the already-verified workers must fail and write {"pass": false, "error": ...} JSON.
    let output_fail = tokio::task::spawn_blocking({
        let fail_path = fail_path.clone();
        move || {
            Command::new(bin)
                .args([
                    "bench",
                    "--worker", &u1,
                    "--clients", "2",
                    "--accounts", "4",
                    "--seconds", "1",
                    "--output", fail_path.to_str().unwrap(),
                ])
                .output()
                .expect("run sqlog bench --worker reuse")
        }
    })
    .await
    .unwrap();
    assert!(!output_fail.status.success(), "reused worker must fail");
    let fail_json: serde_json::Value = serde_json::from_slice(&std::fs::read(&fail_path).unwrap()).unwrap();
    assert_eq!(fail_json["pass"], json!(false));
    assert!(fail_json["error"].as_str().unwrap_or("").contains("already used"), "unexpected error JSON: {fail_json}");

    let _ = std::fs::remove_dir_all(&tmp_dir);
    w1_h.abort();
    w2_h.abort();
}

// --- Test 4: Distributed bench rejects >1s clock preflight RTT and handles worker partition mid-run ---

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_bench_netem_clock_preflight_delay_and_worker_crash_mid_run() {
    // Subtest A: >1s RTT on /info triggers clock preflight rejection and leaves worker Fresh.
    let log1: Arc<dyn Log> = Arc::new(MemLog::new(Duration::ZERO, 0.0));
    let (w_addr, w_h) = spawn_worker_http(log1, AppendMode::Conditional).await;
    let ctrl = NetEmControls::clean();
    ctrl.apply(NetEmProfile { s2c_delay_ms: 1150, ..Default::default() });
    let proxy = NetEmProxy::start(w_addr, ctrl).await;

    let err = bench_distributed::run(bench_distributed::Config {
        workers: vec![proxy.http_endpoint()],
        clients: 2,
        accounts: 4,
        duration: Duration::from_secs(1),
    })
    .await
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("clock preflight RTT"),
        "expected clock preflight RTT error, got: {err:#}",
    );
    w_h.abort();

    // Subtest B: Partition one worker during the run phase -> coordinator fails cleanly without hanging.
    let log2: Arc<dyn Log> = Arc::new(MemLog::new(Duration::from_millis(1), 0.0));
    let (a1, h1) = spawn_worker_http(log2.clone(), AppendMode::Unconditional).await;
    let (a2, h2) = spawn_worker_http(log2, AppendMode::Unconditional).await;
    let c1 = NetEmControls::clean();
    let c2 = NetEmControls::clean();
    let p1 = NetEmProxy::start(a1, c1).await;
    let p2 = NetEmProxy::start(a2, c2.clone()).await;

    // Partition worker 2 ~350ms into coordinator execution (after /info and /prepare, during /run wait).
    let cut = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(350)).await;
        c2.partition();
    });

    let res = tokio::time::timeout(
        Duration::from_secs(15),
        bench_distributed::run(bench_distributed::Config {
            workers: vec![p1.http_endpoint(), p2.http_endpoint()],
            clients: 4,
            accounts: 8,
            duration: Duration::from_secs(1),
        }),
    )
    .await
    .expect("coordinator hung after worker partition");
    cut.await.unwrap();
    assert!(res.is_err(), "expected error when worker partitioned mid-run, got: {res:?}");
    h1.abort();
    h2.abort();
}

// --- Test 5: S3Log Replica::drive rejects invalid stall range & converges across partition heal ---

#[derive(Clone, Default, Debug, PartialEq)]
struct SumMachine(u64);

impl StateMachine for SumMachine {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        let delta = u64::from_le_bytes(body.try_into().unwrap_or([0; 8]));
        self.0 = self.0.wrapping_add(delta);
        self.0.to_le_bytes().to_vec()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3log_drive_invalid_stall_and_concurrent_partition_heal() {
    let (s3_addr, s3_h) = start_s3mem().await;
    let ctrl = NetEmControls::clean();
    let proxy = NetEmProxy::start(s3_addr, ctrl.clone()).await;

    let store = sqlog::s3log::s3_lean(&proxy.http_endpoint(), "drv", "ak", "sk", "us-east-1").unwrap();
    let cfg = S3Config { lag: Duration::from_millis(60), poll: Duration::from_millis(20), max_batch: 8 };
    let log = S3Log::new(store, "run", cfg);

    // Inverted stall range must return Err rather than panicking inside Duration::clamp.
    let r_err = Replica::passive(log.clone(), SumMachine::default());
    let err = r_err
        .drive("00000000-0000-0000-0000-000000000001", Duration::from_millis(50)..=Duration::from_millis(10))
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("stall range"), "unexpected err: {err:#}");

    // Submit a batch of commands; cut the network partway through so we get both Acked and Unknown.
    let mut submitted = Vec::new();
    for i in 1u64..=12 {
        if i == 5 {
            ctrl.partition();
        }
        if i == 8 {
            ctrl.heal();
        }
        let s = log.submit(i.to_le_bytes().to_vec(), Duration::ZERO).await;
        submitted.push((i, s));
    }
    ctrl.heal();
    // Submit one final sentinel command after lag so watermark advances past everything above.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let sentinel = log.submit(100u64.to_le_bytes().to_vec(), Duration::ZERO).await;
    assert!(matches!(sentinel, Submit::Acked(_)), "post-heal sentinel must be Acked: {sentinel:?}");
    let sentinel_name = match &sentinel {
        Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
    };

    // Two passive replicas drive concurrently without any background producer task.
    let r1 = Replica::passive(log.clone(), SumMachine::default());
    let r2 = Replica::passive(log.clone(), SumMachine::default());
    let stall = Duration::from_millis(25)..=Duration::from_millis(80);

    let (o1, o2) = tokio::time::timeout(
        Duration::from_secs(15),
        async {
            tokio::join!(
                r1.drive(&sentinel_name, stall.clone()),
                r2.drive(&sentinel_name, stall.clone()),
            )
        },
    )
    .await
    .expect("concurrent drive timed out");
    assert_eq!(o1.unwrap(), o2.unwrap());

    // Now verify every earlier command resolves identically on both replicas and matches effects().
    let effects = log.effects().await.unwrap();
    let mut expected_sum = 0u64;
    let mut ran_map: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    for fx in &effects {
        for t in &fx.txns {
            let delta = u64::from_le_bytes(t.body.as_slice().try_into().unwrap());
            expected_sum = expected_sum.wrapping_add(delta);
            assert_eq!(t.result, expected_sum.to_le_bytes());
            ran_map.insert(t.name.clone(), t.result.clone());
        }
    }

    for (_, sub) in &submitted {
        let (name, must_run) = match sub {
            Submit::Acked(n) => (n.as_str(), true),
            Submit::Unknown(n) => (n.as_str(), false),
        };
        let res1 = r1.drive(name, stall.clone()).await.unwrap();
        let res2 = r2.drive(name, stall.clone()).await.unwrap();
        assert_eq!(res1, res2, "replicas disagreed on outcome for {name}");
        match ran_map.get(name) {
            Some(bytes) => assert_eq!(res1, S3Outcome::Ran(bytes.clone())),
            None => {
                assert!(!must_run, "Acked command {name} was missing from effects!");
                assert_eq!(res1, S3Outcome::Dead);
            }
        }
    }
    r1.catch_up().await.unwrap();
    r2.catch_up().await.unwrap();
    assert_eq!(r1.state(), r2.state());
    assert_eq!(r1.state().0, expected_sum);
    assert_eq!(r1.stats.diverged.load(Ordering::Relaxed), 0);
    assert_eq!(r2.stats.diverged.load(Ordering::Relaxed), 0);

    s3_h.abort();
}

// --- Test 6: SqlNode snapshot_every: 1 heavy trim churn + staggered concurrent cold joins ---

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_node_snapshot_every_1_heavy_trim_churn_and_concurrent_cold_joins() {
    let (s2_addr, s2_state, s2_h) = start_mock_s2().await;
    let base = format!("http://{s2_addr}/v1");

    let mk_logs = || {
        let base = base.clone();
        async move {
            Logs {
                cmd: Arc::new(S2Log::connect_base(&base, "churn-cmd", "tok", true).await.unwrap()),
                fx: Arc::new(S2Log::connect_base(&base, "churn-fx", "tok", true).await.unwrap()),
                snap: Arc::new(S2Log::connect_base(&base, "churn-snap", "tok", true).await.unwrap()),
            }
        }
    };

    struct Guard {
        nodes: Vec<Arc<SqlNode>>,
        s2_h: tokio::task::AbortHandle,
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            for n in &self.nodes {
                n.stop();
            }
            self.s2_h.abort();
        }
    }

    let p1 = SqlNode::start(
        mk_logs().await,
        SqlConfig { producer: true, snapshot_every: 1, epoch: Duration::ZERO, ..Default::default() },
    );
    let p2 = SqlNode::start(
        mk_logs().await,
        SqlConfig { producer: true, snapshot_every: 1, epoch: Duration::ZERO, ..Default::default() },
    );
    let mut guard = Guard { nodes: vec![p1.clone(), p2.clone()], s2_h };

    let setup = p1
        .execute(SqlTxn {
            stmts: vec![Stmt { sql: "CREATE TABLE kv(k INTEGER PRIMARY KEY, v INTEGER NOT NULL)".into(), params: vec![] }],
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(setup.outcome, TxnOutcome::Committed { .. }));

    let mut expected_sum = 0i64;
    for i in 1i64..=36 {
        let node = if i % 2 == 0 { &p1 } else { &p2 };
        let txn = if i % 6 == 0 {
            // Deliberate JS abort: must not alter expected_sum.
            SqlTxn {
                js: Some("db.exec('INSERT INTO kv VALUES (?1, ?2)', [args[0], args[1]]); throw new Error('abort');".into()),
                args: json!([i, i * 10]),
                ..Default::default()
            }
        } else if i % 3 == 0 {
            // JS write + read.
            SqlTxn {
                js: Some("db.exec('INSERT OR REPLACE INTO kv VALUES (?1, ?2)', [args[0], args[1]]); return db.query('SELECT sum(v) AS s FROM kv')[0].s;".into()),
                args: json!([i, i]),
                ..Default::default()
            }
        } else {
            SqlTxn {
                stmts: vec![Stmt { sql: "INSERT OR REPLACE INTO kv VALUES (?1, ?2)".into(), params: vec![json!(i), json!(i)] }],
                ..Default::default()
            }
        };
        match node.execute(txn).await {
            Ok(res) => {
                if i % 6 == 0 {
                    assert!(matches!(res.outcome, TxnOutcome::Aborted { .. }));
                } else {
                    assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
                    expected_sum += i;
                }
            }
            Err(e) => {
                // Under `snapshot_every = 1`, a lagging producer can jump straight to a newer
                // snapshot that already includes its own durably appended command, skipping the
                // effect record that carried the outcome ("outcome lost"). Because `submit()`
                // succeeded before `restore()` pruned the waiter via `_sqlog_writers`, the txn
                // still executed deterministically (aborted for i % 6 == 0, committed otherwise).
                assert!(format!("{e:#}").contains("outcome lost"), "unexpected execute error at i={i}: {e:#}");
                if i % 6 != 0 {
                    expected_sum += i;
                }
            }
        }

        // Spawn a cold reader mid-churn every 6 transactions.
        if i % 6 == 0 {
            guard.nodes.push(SqlNode::start(
                mk_logs().await,
                SqlConfig { producer: false, snapshot_every: 0, ..Default::default() },
            ));
        }
    }

    wait_sql_quiesced(&guard.nodes, &s2_state, "churn-cmd", "churn-fx", "churn-snap", Duration::from_secs(30)).await;

    let total_snaps: u64 = p1.stats.snapshots.load(Ordering::Relaxed) + p2.stats.snapshots.load(Ordering::Relaxed);
    let total_restores: u64 = guard.nodes.iter().map(|n| n.stats.restores.load(Ordering::Relaxed)).sum();
    assert!(total_snaps >= 3, "expected heavy snapshotting, got {total_snaps}");
    assert!(total_restores >= 1, "expected cold joiners to restore from snapshots, got {total_restores}");
    assert_eq!(p1.stats.diverged.load(Ordering::Relaxed), 0);
    assert_eq!(p2.stats.diverged.load(Ordering::Relaxed), 0);

    let first_digest = guard.nodes[0].digest();
    for (idx, n) in guard.nodes.iter().enumerate() {
        assert_eq!(n.digest(), first_digest, "node {idx} digest diverged under snapshot_every=1 churn");
        let ic = n.query("PRAGMA integrity_check", &[], 0).await.unwrap();
        assert_eq!(ic.rows[0][0], json!("ok"));
        let sum = n.query("SELECT sum(v) FROM kv", &[], 0).await.unwrap();
        assert_eq!(sum.rows[0][0], json!(expected_sum));
    }

    drop(guard);
}

// --- Test 7: Hegel property test on sim::checker with Strict/Session/Stale/Aborted/Unknown ---

#[hegel::test(test_cases = 60)]
fn hegel_checker_strict_session_stale_and_unknown_properties(tc: hegel::TestCase) {
    let n_keys = tc.draw(gs::integers::<u64>().min_value(1).max_value(4));
    let n_clients = tc.draw(gs::integers::<u64>().min_value(1).max_value(3));
    let n_nodes = tc.draw(gs::integers::<u64>().min_value(1).max_value(3));
    let n_ops = tc.draw(gs::integers::<usize>().min_value(3).max_value(18));

    // Build a valid serial execution where:
    // - Each txn executes atomically at some version `v`.
    // - Queries read from some snapshot version `v_read` satisfying their Order promise:
    //   - Strict: v_read >= latest committed version completed before invoke.
    //   - Session: v_read >= latest committed version completed by same client before invoke.
    //   - Stale: v_read >= latest version observed on same node before invoke.
    let mut versions: Vec<BTreeMap<u64, Vec<u64>>> = vec![BTreeMap::new()];
    let mut node_min_ver: BTreeMap<u64, usize> = BTreeMap::new();
    let mut client_min_ver: BTreeMap<u64, usize> = BTreeMap::new();
    let mut next_val = 1u64;
    let mut clock = 1u64;
    let mut ops = Vec::new();
    // Track indices of committed appends and queries to also test fault injection.
    let mut committed_writes: Vec<(usize, u64, u64, usize)> = Vec::new(); // (op_idx, key, val, ver)

    for _ in 0..n_ops {
        let client = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_clients - 1));
        let node = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_nodes - 1));
        let is_txn = tc.draw(gs::booleans());
        let invoke = clock;
        clock += 1;
        let complete = clock;
        clock += 1;

        if is_txn {
            let outcome_kind = tc.draw(gs::integers::<u8>().min_value(0).max_value(3));
            let n_mops = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
            let cur_ver = versions.len() - 1;
            let mut next_state = versions[cur_ver].clone();
            let mut mops = Vec::new();
            let mut appended = Vec::new();
            for _ in 0..n_mops {
                let key = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
                if tc.draw(gs::booleans()) {
                    let val = next_val;
                    next_val += 1;
                    next_state.entry(key).or_default().push(val);
                    mops.push(Mop::Append { key, val });
                    appended.push((key, val));
                } else {
                    let list = next_state.get(&key).cloned().unwrap_or_default();
                    mops.push(Mop::Read { key, list: if outcome_kind == 0 { Some(list) } else { None } });
                }
            }
            let status = match outcome_kind {
                0 => {
                    versions.push(next_state);
                    let new_ver = versions.len() - 1;
                    node_min_ver.entry(node).and_modify(|v| *v = (*v).max(new_ver)).or_insert(new_ver);
                    client_min_ver.entry(client).and_modify(|v| *v = (*v).max(new_ver)).or_insert(new_ver);
                    for (k, v) in appended {
                        committed_writes.push((ops.len(), k, v, new_ver));
                    }
                    Status::Ok
                }
                1 => Status::Aborted,
                2 => {
                    // Unknown that actually took effect atomically at cur_ver + 1.
                    versions.push(next_state);
                    Status::Unknown
                }
                _ => {
                    // Unknown that did not take effect.
                    Status::Unknown
                }
            };
            ops.push(Op { client, node, txn: true, order: Order::Strict, invoke, complete, status, mops });
        } else {
            let order = match tc.draw(gs::integers::<u8>().min_value(0).max_value(2)) {
                0 => Order::Strict,
                1 => Order::Session,
                _ => Order::Stale,
            };
            let latest_ver = versions.len() - 1;
            let min_by_node = node_min_ver.get(&node).copied().unwrap_or(0);
            let min_by_client = client_min_ver.get(&client).copied().unwrap_or(0);
            let min_ver = match order {
                Order::Strict => latest_ver,
                Order::Session => min_by_client.max(min_by_node),
                Order::Stale => min_by_node,
            };
            let chosen_ver = tc.draw(gs::integers::<usize>().min_value(min_ver).max_value(latest_ver));
            node_min_ver.entry(node).and_modify(|v| *v = (*v).max(chosen_ver)).or_insert(chosen_ver);
            let mut mops = Vec::new();
            for key in 0..n_keys {
                let list = versions[chosen_ver].get(&key).cloned().unwrap_or_default();
                mops.push(Mop::Read { key, list: Some(list) });
            }
            ops.push(Op { client, node, txn: false, order, invoke, complete, status: Status::Ok, mops });
        }
    }

    // Final strict read of all keys at the latest version so acknowledged writes are visible.
    let final_ver = versions.len() - 1;
    let final_mops: Vec<Mop> = (0..n_keys)
        .map(|key| Mop::Read { key, list: Some(versions[final_ver].get(&key).cloned().unwrap_or_default()) })
        .collect();
    ops.push(Op {
        client: u64::MAX,
        node: u64::MAX,
        txn: false,
        order: Order::Strict,
        invoke: clock,
        complete: clock + 1,
        status: Status::Ok,
        mops: final_mops,
    });
    clock += 2;

    let anomalies = checker::check(&ops);
    assert!(anomalies.is_empty(), "valid history had false-positive anomalies: {anomalies:?}\nops: {ops:#?}");

    // Fault injection: if at least one write committed, a subsequent Strict query returning [] for
    // that key MUST be flagged by the checker as a real-time violation.
    if let Some(&(_, key, _, _)) = committed_writes.first() {
        let mut bad = ops.clone();
        bad.push(Op {
            client: u64::MAX - 1,
            node: u64::MAX - 1,
            txn: false,
            order: Order::Strict,
            invoke: clock,
            complete: clock + 1,
            status: Status::Ok,
            mops: vec![Mop::Read { key, list: Some(vec![]) }],
        });
        let bad_anomalies = checker::check(&bad);
        assert!(
            !bad_anomalies.is_empty(),
            "checker missed Strict query returning empty list after committed write on key {key}",
        );
    }
}

// --- Test 8: sim::run hostile multiseed determinism + planted bug detection ---

#[test]
fn sim_run_hostile_multiseed_determinism_and_bug_detection() {
    let run_on_thread = |seed: u64, opts: SimOptions| {
        std::thread::spawn(move || run_seed(seed, &opts).0).join().unwrap()
    };

    let hostile_opts = SimOptions { secs: 6, bug: Bug::None, hostile: true };
    let mut total_committed = 0u64;
    let mut total_aborted = 0u64;
    for seed in [101u64, 102, 103, 104] {
        let r = run_on_thread(seed, hostile_opts.clone());
        assert!(r.failures.is_empty(), "hostile seed {seed} failed: {:#?}", r.failures);
        total_committed += r.committed;
        total_aborted += r.aborted;
    }
    assert!(total_committed > 0 && total_aborted > 0, "expected both commits and hostile aborts");

    // Determinism: identical seed under hostile mode must produce identical trace hash.
    let r_a = run_on_thread(101, hostile_opts.clone());
    let r_b = run_on_thread(101, hostile_opts);
    assert_eq!(r_a.trace, r_b.trace, "hostile simulation was non-deterministic");

    // Planted bugs must still be caught when hostile mode is active.
    let caught_ignore = (10..20).any(|seed| {
        !run_on_thread(seed, SimOptions { secs: 5, bug: Bug::IgnoreExpected, hostile: true }).failures.is_empty()
    });
    assert!(caught_ignore, "hostile simulation failed to catch Bug::IgnoreExpected");
}

// --- Test 9: s3load repeated create runs (no key collisions) and signed-client via CLI ---

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3load_repeated_create_and_signed_client_cli() {
    let (s3_addr, s3_h) = start_s3mem().await;
    let endpoint = format!("http://{s3_addr}");
    let bin = env!("CARGO_BIN_EXE_sqlog");

    for (extra_args, label) in [
        (vec!["--op", "create", "--conns", "2", "--secs", "1", "--size", "32", "--threads", "2"], "unsigned-create-1"),
        (vec!["--op", "create", "--conns", "2", "--secs", "1", "--size", "32", "--threads", "2"], "unsigned-create-2"),
        (vec!["--op", "create", "--conns", "2", "--secs", "1", "--size", "32", "--threads", "2", "--signed-client", "lean"], "signed-lean-create"),
        (vec!["--op", "get", "--conns", "2", "--secs", "1", "--size", "32", "--threads", "2", "--signed-client", "lean"], "signed-lean-get"),
    ] {
        let ep = endpoint.clone();
        let out = tokio::task::spawn_blocking(move || {
            let mut cmd = Command::new(bin);
            cmd.args(["s3-load", "--endpoint", &ep, "--bucket", "ld"]);
            cmd.args(&extra_args);
            cmd.output().expect("run sqlog s3-load")
        })
        .await
        .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "s3-load {label} failed:\nstdout: {stdout}\nstderr: {stderr}");
        assert!(stdout.contains("errors 0"), "s3-load {label} had errors:\nstdout: {stdout}");
    }

    s3_h.abort();
}
