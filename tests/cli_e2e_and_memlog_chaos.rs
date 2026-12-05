//! Suite 17: Real `sqlog` CLI binary end-to-end tests (sim, sweep --twice, bench,
//! sql-bench --js, s3log-bench, standalone s3-mem process interop) and MemLog chaos
//! under high lost-ack probability and concurrent trims.

mod common;

use std::net::TcpListener as StdTcpListener;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{NetEmControls, NetEmProfile, NetEmProxy};
use futures::TryStreamExt;
use hegel::generators as gs;
use sqlog::log::{AppendError, Log, MemLog};
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s3log::{self, Config as S3LogConfig, Outcome as S3Outcome, Replica, S3Log, StateMachine, Submit};
use sqlog::sim::run::Report;
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::state::{Proc, Value};
use tokio::net::TcpStream;

const BIN: &str = env!("CARGO_BIN_EXE_sqlog");

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

#[derive(Clone, Default)]
struct CounterSm(u64);

impl StateMachine for CounterSm {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        let delta = u64::from_le_bytes(body.try_into().unwrap());
        self.0 += delta;
        self.0.to_le_bytes().to_vec()
    }
}

#[test]
fn cli_sim_single_seed_json_history_and_sweep_twice() {
    let history_path = std::env::temp_dir().join(format!(
        "sqlog-cli-history-{}-{}.json",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));

    // 1. Single seed with --json and --history.
    let out = Command::new(BIN)
        .args([
            "sim",
            "--seed",
            "0",
            "--secs",
            "2",
            "--json",
            "--history",
            history_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "sim --seed 0 failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    let report: Report = serde_json::from_str(stdout.lines().last().unwrap()).unwrap();
    assert_eq!(report.seed, 0);
    assert!(report.failures.is_empty(), "failures: {:?}", report.failures);
    assert!(report.committed > 0, "expected committed transactions");

    let history_bytes = std::fs::read(&history_path).unwrap();
    let _ = std::fs::remove_file(&history_path);
    let history: Vec<serde_json::Value> = serde_json::from_slice(&history_bytes).unwrap();
    assert!(!history.is_empty(), "history JSON should be non-empty");
    assert!(history[0].get("client").is_some(), "history entry missing client field");
    assert!(history[0].get("status").is_some(), "history entry missing status field");
    assert!(history[0].get("mops").is_some(), "history entry missing mops field");

    // 2. Multi-process sweep with --twice determinism verification.
    let out = Command::new(BIN)
        .args(["sim", "--start", "0", "--seeds", "4", "--jobs", "2", "--secs", "2", "--twice"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "sim sweep --twice failed: stdout={stdout} stderr={stderr}");
    assert!(stdout.contains("4 seeds"), "expected 4 seeds in output: {stdout}");
    assert!(stdout.contains("PASS"), "expected PASS in output: {stdout}");

    // 3. Invalid --jobs 0 must fail cleanly instead of printing 0 seeds PASS.
    let out = Command::new(BIN)
        .args(["sim", "--jobs", "0", "--seeds", "2", "--secs", "1"])
        .output()
        .unwrap();
    assert!(!out.status.success(), "sim --jobs 0 must fail");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("jobs must be positive"), "unexpected stderr: {stderr}");

    // 4. Seed range overflow must fail cleanly instead of wrapping or panicking.
    let out = Command::new(BIN)
        .args(["sim", "--start", "18446744073709551615", "--seeds", "2", "--secs", "1"])
        .output()
        .unwrap();
    assert!(!out.status.success(), "sim with overflowing seed range must fail");
}

#[test]
fn cli_bench_sql_bench_and_s3log_bench_smoke() {
    for (name, args) in [
        (
            "bench",
            vec![
                "bench",
                "--log",
                "mem",
                "--mem-latency-ms",
                "2",
                "--writers",
                "2",
                "--replicas",
                "1",
                "--clients",
                "6",
                "--accounts",
                "16",
                "--seconds",
                "1",
            ],
        ),
        (
            "sql-bench",
            vec![
                "sql-bench",
                "--log",
                "mem",
                "--mem-latency-ms",
                "2",
                "--writers",
                "1",
                "--producers",
                "2",
                "--readers",
                "1",
                "--clients",
                "6",
                "--accounts",
                "16",
                "--seconds",
                "1",
                "--snapshot-every",
                "5",
                "--js",
            ],
        ),
        (
            "s3log-bench",
            vec![
                "s3log-bench",
                "--store",
                "mem",
                "--clients",
                "6",
                "--producers",
                "2",
                "--readers",
                "1",
                "--seconds",
                "1",
                "--lag-ms",
                "100",
            ],
        ),
    ] {
        let out = Command::new(BIN).args(&args).output().unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "CLI `{name}` failed (code={:?}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
            out.status.code()
        );
        assert!(stdout.contains("PASS"), "CLI `{name}` did not report PASS:\n{stdout}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_s3_mem_standalone_process_interop() {
    let port = free_port();
    let listen = format!("127.0.0.1:{port}");
    let child = Command::new(BIN)
        .args(["s3-mem", "--listen", &listen, "--threads", "2"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let _guard = ChildGuard(child);

    // Wait for s3-mem to accept TCP connections.
    let addr: std::net::SocketAddr = listen.parse().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if TcpStream::connect(addr).await.is_ok() {
            break;
        }
        assert!(Instant::now() < deadline, "s3-mem did not start listening on {listen}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Put a NetEm proxy in front of the standalone s3-mem server.
    let controls = NetEmControls::clean();
    controls.apply(NetEmProfile {
        c2s_delay_ms: 1,
        s2c_delay_ms: 1,
        c2s_slice: 48,
        s2c_slice: 48,
        ..Default::default()
    });
    let proxy = NetEmProxy::start(addr, controls).await;

    // Interop: lean S3Client over NetEm + object_store::aws directly against the live s3-mem process.
    let lean = s3log::s3_lean(&proxy.http_endpoint(), "cli-bkt", "ak", "sk", "us-east-1").unwrap();
    let obj_store = s3log::s3(&format!("http://{listen}"), "cli-bkt", "ak", "sk", "us-east-1").unwrap();

    let cfg = S3LogConfig {
        lag: Duration::from_millis(80),
        poll: Duration::from_millis(15),
        max_batch: 64,
    };
    let log_lean = S3Log::new(lean.clone(), "e2e", cfg.clone());
    let log_os = S3Log::new(obj_store.clone(), "e2e", cfg);

    let (producer, prod_task) = Replica::start(log_lean.clone(), CounterSm::default(), true);
    let (reader, read_task) = Replica::start(log_os.clone(), CounterSm::default(), false);

    // Submit 8 increments alternating between the lean client (via NetEm) and object_store client.
    let mut names = Vec::new();
    for i in 1..=8u64 {
        let log = if i % 2 == 0 { &log_lean } else { &log_os };
        match log.submit(i.to_le_bytes().to_vec(), Duration::ZERO).await {
            Submit::Acked(name) | Submit::Unknown(name) => names.push(name),
        }
    }

    // Wait for every command to resolve on both reader and producer (reader connects directly,
    // so it can observe an effect before producer's PUT response finishes traversing NetEm).
    let mut results = Vec::new();
    for name in &names {
        let out = tokio::time::timeout(Duration::from_secs(10), reader.wait_outcome(name))
            .await
            .expect("reader timed out waiting for s3-mem outcome")
            .unwrap();
        let prod_out = tokio::time::timeout(Duration::from_secs(10), producer.wait_outcome(name))
            .await
            .expect("producer timed out waiting for s3-mem outcome")
            .unwrap();
        assert_eq!(out, prod_out, "reader and producer disagreed on outcome for {name}");
        match out {
            S3Outcome::Ran(bytes) => results.push(u64::from_le_bytes(bytes.try_into().unwrap())),
            S3Outcome::Dead => panic!("command {name} unexpectedly dead"),
        }
    }
    // 1 + 2 + ... + 8 = 36, and both replicas must agree on final state == 36.
    results.sort();
    assert_eq!(*results.last().unwrap(), 36);
    assert_eq!(results.len(), 8);
    assert_eq!(reader.state().0, 36);
    assert_eq!(producer.state().0, 36);

    // Both stores list the exact same fx objects from the standalone s3-mem process.
    let fx_lean: Vec<String> = lean.list("e2e/fx", "").try_collect().await.unwrap();
    let fx_os: Vec<String> = obj_store.list("e2e/fx", "").try_collect().await.unwrap();
    assert_eq!(fx_lean, fx_os);
    assert!(!fx_lean.is_empty());

    prod_task.abort();
    read_task.abort();
    proxy.shutdown();
}

#[test]
fn hegel_memlog_lost_ack_and_trim_semantics() {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();

    hegel::hegel(|tc| {
        let lost_ack_pct = tc.draw(gs::integers::<u8>().min_value(10).max_value(60));
        let lost_ack = f64::from(lost_ack_pct) / 100.0;
        let ops = tc.draw(
            gs::vecs(gs::integers::<u8>().min_value(0).max_value(3))
                .min_size(8)
                .max_size(20),
        );

        rt.block_on(async {
            let log = Arc::new(MemLog::new(Duration::ZERO, lost_ack));
            let mut max_trim_requested = 0u64;
            let mut observed_tail = 0u64;

            for (i, &op) in ops.iter().enumerate() {
                match op {
                    0 => {
                        let body = Bytes::from(format!("u-{i}"));
                        match log.append(None, body).await {
                            Ok(seq) => observed_tail = observed_tail.max(seq + 1),
                            Err(AppendError::Other(_)) => {
                                observed_tail += 1;
                            }
                            Err(AppendError::Mismatch { .. }) => panic!("unconditional append cannot mismatch"),
                        }
                    }
                    1 => {
                        let stale = i % 2 == 0 && observed_tail > 0;
                        let expected = if stale { observed_tail - 1 } else { observed_tail };
                        match log.append(Some(expected), Bytes::from(format!("c-{i}"))).await {
                            Ok(seq) => {
                                assert_eq!(seq, expected);
                                observed_tail = seq + 1;
                            }
                            Err(AppendError::Mismatch { tail }) => {
                                assert_ne!(tail, expected);
                                observed_tail = tail;
                            }
                            Err(AppendError::Other(_)) => {
                                observed_tail = expected + 1;
                            }
                        }
                    }
                    2 => {
                        // Even if trim's ack is lost, the trim point MUST advance atomically with
                        // the trim command record.
                        let target = observed_tail;
                        let _ = log.trim(target).await;
                        max_trim_requested = max_trim_requested.max(target);
                        observed_tail += 1;
                    }
                    _ => {
                        let batch = log.read(0, Duration::from_millis(5)).await.unwrap();
                        if !batch.is_empty() {
                            assert!(
                                batch[0].seq >= max_trim_requested,
                                "read returned seq {} before trim point {}",
                                batch[0].seq,
                                max_trim_requested
                            );
                            for w in batch.windows(2) {
                                assert_eq!(w[1].seq, w[0].seq + 1, "gap in MemLog read");
                            }
                            observed_tail = observed_tail.max(batch.last().unwrap().seq + 1);
                        }
                    }
                }
            }
        });
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_and_sql_node_exact_once_under_high_memlog_lost_acks() {
    // 1. KV Node exact-once conservation under 35% lost acks + concurrent conditional writers.
    let kv_log: Arc<dyn Log> = Arc::new(MemLog::new(Duration::from_millis(1), 0.35));
    let n1 = Node::start(
        kv_log.clone(),
        NodeConfig { epoch: Duration::ZERO, append: AppendMode::Conditional, ..Default::default() },
    );
    let n2 = Node::start(
        kv_log.clone(),
        NodeConfig { epoch: Duration::ZERO, append: AppendMode::Conditional, ..Default::default() },
    );
    let replica = Node::start(
        kv_log.clone(),
        NodeConfig { epoch: Duration::ZERO, append: AppendMode::Unconditional, ..Default::default() },
    );

    // Seed 6 accounts with 100 each (total = 600); Put is idempotent if a batch hits >3 lost acks.
    for a in 0..6u64 {
        loop {
            match n1.submit(Proc::Put { key: format!("a:{a}"), value: Value::Int(100) }).await {
                Ok(_) => break,
                Err(e) => assert!(format!("{e:#}").contains("outcome unknown"), "unexpected err: {e:#}"),
            }
        }
    }

    // Run 30 concurrent transfers across both writers; any batch hitting >3 consecutive lost acks
    // returns `outcome unknown` while still deduplicating on the log (at-most-once / exact-once).
    let mut handles = Vec::new();
    for i in 0..30u64 {
        let node = if i % 2 == 0 { &n1 } else { &n2 };
        handles.push(node.submit(Proc::Transfer {
            from: format!("a:{}", i % 6),
            to: format!("a:{}", (i + 1) % 6),
            amount: 7,
        }));
    }
    for r in futures::future::join_all(handles).await {
        if let Err(e) = r {
            assert!(format!("{e:#}").contains("outcome unknown"), "unexpected transfer err: {e:#}");
        }
    }

    // Commit an idempotent sentinel so we know a sequence number past every prior transfer.
    let sentinel_seq = loop {
        match n1.submit(Proc::Put { key: "done".into(), value: Value::Int(1) }).await {
            Ok(res) => break res.seq + 1,
            Err(e) => assert!(format!("{e:#}").contains("outcome unknown"), "unexpected sentinel err: {e:#}"),
        }
    };

    tokio::time::timeout(Duration::from_secs(10), async {
        n1.wait_applied(sentinel_seq).await;
        n2.wait_applied(sentinel_seq).await;
        replica.wait_applied(sentinel_seq).await;
    })
    .await
    .expect("KV nodes did not converge under 35% lost acks");

    let s1 = n1.with_state(|s| s.kv.clone());
    let s2 = n2.with_state(|s| s.kv.clone());
    let sr = replica.with_state(|s| s.kv.clone());
    assert_eq!(s1, s2);
    assert_eq!(s1, sr);
    let sum: i64 = (0..6u64)
        .map(|a| match s1.get(&format!("a:{a}")).unwrap() {
            Value::Int(x) => *x,
            Value::Text(_) => panic!("unexpected text value"),
        })
        .sum();
    assert_eq!(sum, 600);

    // 2. SqlNode exact-once conservation under 35% lost acks + snapshot trimming + 2 producers.
    let mk_lossy = || -> Arc<dyn Log> { Arc::new(MemLog::new(Duration::from_millis(1), 0.35)) };
    let sql_logs = Logs { cmd: mk_lossy(), fx: mk_lossy(), snap: mk_lossy() };
    let p1 = SqlNode::start(
        sql_logs.clone(),
        SqlConfig { producer: true, epoch: Duration::ZERO, snapshot_every: 4, ..Default::default() },
    );
    let p2 = SqlNode::start(
        sql_logs.clone(),
        SqlConfig { producer: true, epoch: Duration::ZERO, snapshot_every: 4, ..Default::default() },
    );
    let reader = SqlNode::start(
        sql_logs.clone(),
        SqlConfig { producer: false, epoch: Duration::ZERO, snapshot_every: 0, ..Default::default() },
    );

    // Idempotent schema + initial balances setup.
    loop {
        let init = SqlTxn {
            stmts: vec![
                Stmt { sql: "CREATE TABLE IF NOT EXISTS acc(id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)".into(), params: vec![] },
                Stmt { sql: "INSERT OR IGNORE INTO acc VALUES (0, 100), (1, 100), (2, 100), (3, 100)".into(), params: vec![] },
            ],
            ..Default::default()
        };
        match p1.execute(init).await {
            Ok(res) => {
                assert!(matches!(res.outcome, TxnOutcome::Committed { .. }), "init failed: {res:?}");
                break;
            }
            Err(e) => assert!(format!("{e:#}").contains("outcome unknown"), "unexpected init err: {e:#}"),
        }
    }

    // 20 concurrent JS transfers through both producers under 35% lost acks + snapshot trims.
    let js_xfer = r#"
        const [from, to, amt] = args;
        const bal = db.query("SELECT bal FROM acc WHERE id = ?1", [from])[0].bal;
        if (bal < amt) throw new Error("insufficient");
        db.exec("UPDATE acc SET bal = bal - ?1 WHERE id = ?2", [amt, from]);
        db.exec("UPDATE acc SET bal = bal + ?1 WHERE id = ?2", [amt, to]);
        return bal - amt;
    "#;
    let mut sql_futs = Vec::new();
    for i in 0..20u64 {
        let node = if i % 2 == 0 { &p1 } else { &p2 };
        let txn = SqlTxn {
            stmts: Vec::new(),
            js: Some(js_xfer.to_string()),
            args: serde_json::json!([i % 4, (i + 1) % 4, 5]),
        };
        sql_futs.push(node.execute(txn));
    }
    for r in futures::future::join_all(sql_futs).await {
        match r {
            Ok(res) => assert!(matches!(res.outcome, TxnOutcome::Committed { .. }), "unexpected outcome: {res:?}"),
            Err(e) => assert!(format!("{e:#}").contains("outcome unknown"), "unexpected sql err: {e:#}"),
        }
    }

    // Commit a read-only sentinel transaction so we have a cmd_seq strictly past every transfer.
    let sentinel_cmd = loop {
        let sentinel = SqlTxn {
            stmts: vec![Stmt { sql: "SELECT 1".into(), params: vec![] }],
            ..Default::default()
        };
        match p1.execute(sentinel).await {
            Ok(res) => break res.cmd_seq + 1,
            Err(e) => assert!(format!("{e:#}").contains("outcome unknown"), "unexpected sentinel err: {e:#}"),
        }
    };

    let rows_p1 = p1.query("SELECT id, bal FROM acc ORDER BY id", &[], sentinel_cmd).await.unwrap().rows;
    let rows_p2 = p2.query("SELECT id, bal FROM acc ORDER BY id", &[], sentinel_cmd).await.unwrap().rows;
    let rows_rd = reader.query("SELECT id, bal FROM acc ORDER BY id", &[], sentinel_cmd).await.unwrap().rows;
    assert_eq!(rows_p1, rows_p2);
    assert_eq!(rows_p1, rows_rd);
    let sum: i64 = rows_p1.iter().map(|r| r[1].as_i64().unwrap()).sum();
    assert_eq!(sum, 400);

    p1.stop();
    p2.stop();
    reader.stop();
}
