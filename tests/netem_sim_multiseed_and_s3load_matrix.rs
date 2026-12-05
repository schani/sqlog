//! Wave 7 integration tests (part 2):
//! 1. Broad 16-seed deterministic simulation sweep (8 normal + 8 hostile) across random topologies & faults.
//! 2. Real `sqlog s3-load` CLI binary matrix (Put/Create/Get/List/Cas, pipelined, signed lean & object-store) over NetEm,
//!    plus raw >20-header & padded Content-Length server compatibility.
//! 3. Mixed `S3Client` (Lean) + `object_store` + dedicated producers + passive `drive()` replicas under
//!    total dedicated-producer partition & heal over NetEm.
//! 4. Multi-writer SQL dedup & reordered retry storm (cmd + fx post-commit faults + snapshots) over NetEm.

mod common;

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use serde_json::{Value as Json, json};
use sqlog::log::{AppendError, Log, Record};
use sqlog::s2::S2Log;
use sqlog::s3log::{Config as S3LogConfig, Outcome as S3Outcome, Replica, S3Log, StateMachine, Submit, s3, s3_lean};
use sqlog::sim::log::Bug;
use sqlog::sim::run::{Options as SimOptions, run_seed};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use common::{NetEmControls, NetEmProfile, NetEmProxy, start_mock_s2, start_s3mem};

// ============================================================================
// 1. Broad 16-Seed Deterministic Simulation Sweep (Normal + Hostile)
// ============================================================================

#[test]
fn sim_runner_broad_multiseed_normal_and_hostile_sweep() {
    let cases: Vec<(u64, bool)> = (0..8u64)
        .map(|i| (0x7000 + i * 97, false))
        .chain((0..8u64).map(|i| (0x9000 + i * 131, true)))
        .collect();

    let handles: Vec<_> = cases
        .into_iter()
        .map(|(seed, hostile)| {
            std::thread::spawn(move || {
                let (report, _history) = run_seed(seed, &SimOptions { secs: 15, bug: Bug::None, hostile });
                (seed, hostile, report)
            })
        })
        .collect();

    let mut total_committed = 0u64;
    let mut total_crashes = 0u64;
    let mut total_partitions = 0u64;
    let mut total_snapshots = 0u64;
    let mut total_restores = 0u64;
    for h in handles {
        let (seed, hostile, report) = h.join().expect("sim worker thread panicked");
        assert!(
            report.failures.is_empty(),
            "sim seed {seed:#x} (hostile={hostile}) failed: {:?}",
            report.failures
        );
        total_committed += report.committed;
        total_crashes += report.crashes;
        total_partitions += report.partitions;
        total_snapshots += report.snapshots;
        total_restores += report.restores;
    }

    assert!(total_committed > 50, "expected substantial committed workload across 16 seeds, got {total_committed}");
    assert!(total_crashes > 0, "expected nemesis crashes across 16 seeds");
    assert!(total_partitions > 0, "expected nemesis partitions across 16 seeds");
    assert!(total_snapshots > 0 || total_restores == 0, "sanity check on snapshot stats");
}

// ============================================================================
// 2. Real `sqlog s3-load` CLI Matrix over NetEm + >20-Header Server Compatibility
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3load_all_ops_against_s3mem_over_netem() {
    let bin = env!("CARGO_BIN_EXE_sqlog");
    let (s3_addr, s3_handle) = start_s3mem().await;
    let proxy = NetEmProxy::start(s3_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile { s2c_slice: 512, ..Default::default() });
    let endpoint = proxy.http_endpoint();

    // Run `sqlog s3-load` for Put, Create (pipelined), Get (pipelined), List, Cas, and signed lean/object-store.
    let invocations: Vec<Vec<&str>> = vec![
        vec!["s3-load", "--endpoint", &endpoint, "--op", "put", "--conns", "4", "--secs", "1", "--size", "64", "--pipeline", "2", "--threads", "2"],
        vec!["s3-load", "--endpoint", &endpoint, "--op", "create", "--conns", "4", "--secs", "1", "--size", "64", "--pipeline", "4", "--threads", "2"],
        vec!["s3-load", "--endpoint", &endpoint, "--op", "get", "--conns", "4", "--secs", "1", "--size", "64", "--pipeline", "2", "--threads", "2"],
        vec!["s3-load", "--endpoint", &endpoint, "--op", "list", "--conns", "2", "--secs", "1", "--size", "16", "--pipeline", "1", "--threads", "2"],
        vec!["s3-load", "--endpoint", &endpoint, "--op", "cas", "--conns", "4", "--secs", "1", "--size", "32", "--pipeline", "1", "--threads", "2"],
        vec!["s3-load", "--endpoint", &endpoint, "--op", "create", "--conns", "2", "--secs", "1", "--size", "64", "--signed-client", "lean", "--threads", "2"],
        vec!["s3-load", "--endpoint", &endpoint, "--op", "get", "--conns", "2", "--secs", "1", "--size", "64", "--signed-client", "object-store", "--threads", "2"],
    ];

    for args in invocations {
        let args_owned: Vec<String> = args.into_iter().map(String::from).collect();
        let bin_s = bin.to_string();
        let out = tokio::task::spawn_blocking(move || Command::new(bin_s).args(&args_owned).output().unwrap())
            .await
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "s3-load failed: stdout={stdout}\nstderr={stderr}");
        assert!(stdout.contains("errors 0,"), "s3-load reported errors: stdout={stdout}\nstderr={stderr}");
    }

    // Also verify `s3-load` works against an HTTP/1.1 server sending 24 response headers and whitespace-padded Content-Length.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raw_addr = listener.local_addr().unwrap();
    let raw_srv = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                while let Ok(n) = stream.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    // Build response with 24 headers + whitespace-padded Content-Length.
                    let mut resp = String::from("HTTP/1.1 200 OK\r\nContent-Length:   0  \r\nETag:   \"e1\"  \r\n");
                    for i in 0..22 {
                        resp.push_str(&format!("X-Extra-{i}: value-{i}\r\n"));
                    }
                    resp.push_str("\r\n");
                    if stream.write_all(resp.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    let raw_ep = format!("http://{raw_addr}");
    let bin_s = bin.to_string();
    let out = tokio::task::spawn_blocking(move || {
        Command::new(bin_s)
            .args(["s3-load", "--endpoint", &raw_ep, "--op", "put", "--conns", "2", "--secs", "1", "--size", "0", "--threads", "2"])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "s3-load against 24-header server failed: stdout={stdout}\nstderr={stderr}");
    assert!(stdout.contains("errors 0,"), "24-header server saw errors: stdout={stdout}");

    raw_srv.abort();
    proxy.shutdown();
    s3_handle.abort();
}

// ============================================================================
// 3. Mixed Lean + object_store + Dedicated Producers + Passive `drive()` Takeover
// ============================================================================

#[derive(Clone, Default, PartialEq, Debug)]
struct KvCounter(BTreeMap<String, i64>);

impl StateMachine for KvCounter {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        let s = std::str::from_utf8(body).unwrap();
        let (k, delta) = s.split_once(':').unwrap();
        let v = self.0.entry(k.to_string()).or_default();
        *v += delta.parse::<i64>().unwrap();
        v.to_string().into_bytes()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3log_mixed_lean_objectstore_and_passive_drivers_under_netem_chaos() {
    let (s3_addr, s3_handle) = start_s3mem().await;
    let proxy_ded = NetEmProxy::start(s3_addr, NetEmControls::clean()).await;
    let proxy_drv = NetEmProxy::start(s3_addr, NetEmControls::clean()).await;

    let mild = NetEmProfile { c2s_delay_ms: 2, s2c_delay_ms: 2, ..Default::default() };
    proxy_ded.controls.apply(mild);
    proxy_drv.controls.apply(mild);

    let cfg = S3LogConfig { lag: Duration::from_millis(80), poll: Duration::from_millis(15), max_batch: 16 };
    let log_p1 = S3Log::new(s3_lean(&proxy_ded.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap(), "mixed", cfg.clone());
    let log_p2 = S3Log::new(s3(&proxy_ded.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap(), "mixed", cfg.clone());
    let log_d1 = S3Log::new(s3_lean(&proxy_drv.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap(), "mixed", cfg.clone());
    let log_d2 = S3Log::new(s3(&proxy_drv.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap(), "mixed", cfg.clone());
    let log_r = S3Log::new(s3_lean(&proxy_drv.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap(), "mixed", cfg);

    let (p1, h_p1) = Replica::start(log_p1.clone(), KvCounter::default(), true);
    let (p2, h_p2) = Replica::start(log_p2.clone(), KvCounter::default(), true);
    let d1 = Replica::passive(log_d1.clone(), KvCounter::default());
    let d2 = Replica::passive(log_d2.clone(), KvCounter::default());
    let (reader, h_r) = Replica::start(log_r.clone(), KvCounter::default(), false);

    let stall = Duration::from_millis(25)..=Duration::from_millis(60);
    let mut records: Vec<(Submit, S3Outcome)> = Vec::new();

    // Phase 1: Dedicated producers P1 (lean) and P2 (object_store) are healthy.
    for i in 0..16u64 {
        let log = if i % 2 == 0 { &log_d1 } else { &log_d2 };
        let drv = if i % 2 == 0 { &d1 } else { &d2 };
        let sub = log.submit(format!("k{}:1", i % 4).into_bytes(), Duration::ZERO).await;
        let name = match &sub { Submit::Acked(n) | Submit::Unknown(n) => n.clone() };
        let out = tokio::time::timeout(Duration::from_secs(10), drv.drive(&name, stall.clone()))
            .await
            .expect("phase 1 drive timed out")
            .unwrap();
        records.push((sub, out));
    }

    // Phase 2: Partition BOTH dedicated producers completely! Passive drivers D1 (lean) & D2 (object_store)
    // must detect the stall and take over producing seamlessly.
    proxy_ded.controls.partition();
    let d_cycles_before = d1.stats.cycles.load(Relaxed) + d2.stats.cycles.load(Relaxed);

    let mut phase2_tasks = Vec::new();
    for i in 16..36u64 {
        let log = if i % 2 == 0 { log_d1.clone() } else { log_d2.clone() };
        let drv = if i % 2 == 0 { d1.clone() } else { d2.clone() };
        let stall_c = stall.clone();
        phase2_tasks.push(tokio::spawn(async move {
            let pause = if i % 5 == 0 { Duration::from_millis(160) } else { Duration::ZERO };
            let sub = log.submit(format!("k{}:2", i % 4).into_bytes(), pause).await;
            let name = match &sub { Submit::Acked(n) | Submit::Unknown(n) => n.clone() };
            let out = tokio::time::timeout(Duration::from_secs(12), drv.drive(&name, stall_c))
                .await
                .expect("phase 2 passive takeover drive timed out")
                .unwrap();
            (sub, out)
        }));
    }
    for t in phase2_tasks {
        records.push(t.await.unwrap());
    }
    let d_cycles_after = d1.stats.cycles.load(Relaxed) + d2.stats.cycles.load(Relaxed);
    assert!(d_cycles_after > d_cycles_before, "passive drivers should have produced during dedicated-producer partition");

    // Phase 3: Heal dedicated producers, submit a final drain command, and verify full convergence.
    proxy_ded.controls.heal();
    proxy_ded.controls.apply(mild);

    let fin = loop {
        if let Submit::Acked(name) = log_d1.submit(b"k0:0".to_vec(), Duration::ZERO).await {
            break name;
        }
    };
    let fin_out = tokio::time::timeout(Duration::from_secs(10), d1.drive(&fin, stall))
        .await
        .expect("drain timed out")
        .unwrap();
    assert!(matches!(fin_out, S3Outcome::Ran(_)));

    let effects = log_d1.effects().await.unwrap();
    let mut ran_map: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut replay = KvCounter::default();
    for fx in &effects {
        for txn in &fx.txns {
            let got = replay.execute(&txn.body);
            assert_eq!(got, txn.result, "replay mismatch on {}", txn.name);
            assert!(ran_map.insert(txn.name.clone(), txn.result.clone()).is_none(), "duplicate txn {}", txn.name);
        }
    }

    // Check every client submission against canonical effect log.
    for (sub, seen) in &records {
        let name = match sub {
            Submit::Acked(n) => {
                assert!(ran_map.contains_key(n), "acked command {n} never ran!");
                n
            }
            Submit::Unknown(n) => n,
        };
        let truth = ran_map.get(name).map_or(S3Outcome::Dead, |r| S3Outcome::Ran(r.clone()));
        assert_eq!(seen, &truth, "client outcome disagreed with canonical effects for {name}");
    }

    // Converge all 5 replicas (P1, P2, D1, D2, Reader) and assert identical state and 0 divergence.
    d1.catch_up().await.unwrap();
    d2.catch_up().await.unwrap();
    let target_next = effects.len() as u64 + 1;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    for (name, rep) in [("p1", &p1), ("p2", &p2), ("d1", &d1), ("d2", &d2), ("reader", &reader)] {
        while rep.progress().0 < target_next {
            assert!(tokio::time::Instant::now() < deadline, "{name} stalled at {:?}", rep.progress());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(rep.state(), replay, "replica {name} state diverged from replay");
        assert_eq!(rep.stats.diverged.load(Relaxed), 0, "replica {name} reported divergence");
    }

    h_p1.abort();
    h_p2.abort();
    h_r.abort();
    proxy_ded.shutdown();
    proxy_drv.shutdown();
    s3_handle.abort();
}

// ============================================================================
// 4. Multi-Writer SQL Dedup & Retry Storm (cmd + fx Post-Commit Faults + Snapshots)
// ============================================================================

/// Injects periodic post-commit append errors (the append ACTUALLY succeeds on the log,
/// then returns `AppendError::Other`), forcing writers to retry and land duplicate batches.
struct PeriodicPostCommitLog {
    inner: Arc<dyn Log>,
    every: u64,
    counter: AtomicU64,
    injected: AtomicUsize,
}

#[async_trait]
impl Log for PeriodicPostCommitLog {
    async fn append(&self, expected: Option<u64>, body: Bytes) -> Result<u64, AppendError> {
        let seq = self.inner.append(expected, body).await?;
        let n = self.counter.fetch_add(1, Relaxed) + 1;
        if n.is_multiple_of(self.every) {
            self.injected.fetch_add(1, Relaxed);
            return Err(AppendError::Other(anyhow::anyhow!("injected post-commit drop #{n}")));
        }
        Ok(seq)
    }

    async fn read(&self, from: u64, wait: Duration) -> anyhow::Result<Vec<Record>> {
        self.inner.read(from, wait).await
    }

    async fn trim(&self, seq: u64) -> anyhow::Result<()> {
        self.inner.trim(seq).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_multi_writer_dedup_and_reordered_retry_under_netem_s2() {
    let (s2_addr, _s2_state, s2_handle) = start_mock_s2().await;
    let proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile { c2s_delay_ms: 2, s2c_delay_ms: 2, ..Default::default() });
    let base = format!("{}/v1", proxy.http_endpoint());

    let raw_cmd: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "dedup-cmd", "tok", false).await.unwrap());
    let raw_fx: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "dedup-fx", "tok", false).await.unwrap());
    let raw_snap: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "dedup-snap", "tok", false).await.unwrap());

    // Producers get post-commit errors on fx every 4th append; writers get post-commit errors on cmd every 3rd append.
    let faulty_fx = Arc::new(PeriodicPostCommitLog {
        inner: raw_fx.clone(),
        every: 4,
        counter: AtomicU64::new(0),
        injected: AtomicUsize::new(0),
    });
    let prod_logs = Logs { cmd: raw_cmd.clone(), fx: faulty_fx.clone(), snap: raw_snap.clone() };
    let p1 = SqlNode::start(
        prod_logs.clone(),
        SqlConfig { producer: true, snapshot_every: 6, epoch: Duration::from_millis(3), ..Default::default() },
    );
    let p2 = SqlNode::start(
        prod_logs,
        SqlConfig { producer: true, snapshot_every: 6, epoch: Duration::from_millis(3), ..Default::default() },
    );

    let init = p1
        .execute(SqlTxn {
            stmts: vec![
                Stmt { sql: "CREATE TABLE ctr(id INTEGER PRIMARY KEY, n INTEGER NOT NULL)".into(), params: vec![] },
                Stmt { sql: "INSERT INTO ctr VALUES (1, 0)".into(), params: vec![] },
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(init.outcome, TxnOutcome::Committed { .. }));

    // 3 writer-only nodes whose cmd_log injects post-commit drops every 3rd append -> guaranteed duplicate retries!
    let mut writers = Vec::new();
    let mut cmd_injectors = Vec::new();
    for _ in 0..3 {
        let faulty_cmd = Arc::new(PeriodicPostCommitLog {
            inner: raw_cmd.clone(),
            every: 3,
            counter: AtomicU64::new(0),
            injected: AtomicUsize::new(0),
        });
        cmd_injectors.push(faulty_cmd.clone());
        let w = SqlNode::start(
            Logs { cmd: faulty_cmd, fx: raw_fx.clone(), snap: raw_snap.clone() },
            SqlConfig { producer: false, epoch: Duration::from_millis(2), ..Default::default() },
        );
        writers.push(w);
    }
    let r1 = SqlNode::start(Logs { cmd: raw_cmd.clone(), fx: raw_fx.clone(), snap: raw_snap.clone() }, SqlConfig::default());
    let r2 = SqlNode::start(Logs { cmd: raw_cmd, fx: raw_fx, snap: raw_snap }, SqlConfig::default());

    // Drive 45 increments (15 per writer, mix of SQL and JS) concurrently across all 3 writers.
    let mut tasks = Vec::new();
    for (wi, w) in writers.iter().enumerate() {
        let w = w.clone();
        tasks.push(tokio::spawn(async move {
            let mut committed = 0i64;
            for step in 0..15 {
                let txn = if (wi + step) % 3 == 0 {
                    SqlTxn {
                        js: Some("db.exec('UPDATE ctr SET n = n + 1 WHERE id = 1'); return db.query('SELECT n FROM ctr WHERE id = 1')[0].n;".into()),
                        args: Json::Null,
                        ..Default::default()
                    }
                } else {
                    SqlTxn {
                        stmts: vec![Stmt { sql: "UPDATE ctr SET n = n + 1 WHERE id = 1".into(), params: vec![] }],
                        ..Default::default()
                    }
                };
                let res = tokio::time::timeout(Duration::from_secs(15), w.execute(txn))
                    .await
                    .expect("dedup writer execute timed out")
                    .expect("dedup writer execute errored");
                assert!(matches!(res.outcome, TxnOutcome::Committed { .. }), "unexpected abort: {:?}", res.outcome);
                committed += 1;
            }
            committed
        }));
    }
    let mut expected_total = 0i64;
    for t in tasks {
        expected_total += t.await.unwrap();
    }
    assert_eq!(expected_total, 45);

    let total_cmd_faults: usize = cmd_injectors.iter().map(|c| c.injected.load(Relaxed)).sum();
    assert!(total_cmd_faults > 0, "expected injected cmd post-commit faults");
    assert!(faulty_fx.injected.load(Relaxed) > 0, "expected injected fx post-commit faults");

    // Converge all 7 nodes to identical fx_next and digest.
    let all_nodes: Vec<&Arc<SqlNode>> = vec![&p1, &p2, &writers[0], &writers[1], &writers[2], &r1, &r2];
    loop {
        let hi = all_nodes.iter().map(|n| n.progress().fx_next).max().unwrap();
        let lo = all_nodes.iter().map(|n| n.progress().fx_next).min().unwrap();
        if hi == lo {
            break;
        }
        for n in &all_nodes {
            n.wait_fx(hi).await;
        }
    }

    let ref_digest = p1.digest();
    for (idx, n) in all_nodes.iter().enumerate() {
        assert_eq!(n.digest(), ref_digest, "node {idx} diverged after dedup/retry storm");
        assert_eq!(n.stats.diverged.load(Relaxed), 0, "node {idx} reported producer divergence");
        let q = n.query("SELECT n FROM ctr WHERE id = 1", &[], 0).await.unwrap();
        assert_eq!(q.rows, vec![vec![json!(expected_total)]], "node {idx} double-applied or missed a retried batch!");
        let ic = n.query("PRAGMA integrity_check", &[], 0).await.unwrap();
        assert_eq!(ic.rows[0][0], json!("ok"));
    }

    for n in all_nodes {
        n.stop();
    }
    proxy.shutdown();
    s2_handle.abort();
}
