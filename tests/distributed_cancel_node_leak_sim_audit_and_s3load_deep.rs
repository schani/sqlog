//! Wave 15 Suite 24:
//! - `bench_distributed` cancellation cleanup (`parallel` `AbortOnDrop`), mid-flight HTTP
//!   client disconnect (`Worker` `StageGuard` transitions `Busy` -> `Failed`), and `pass == false`
//!   report handling over `tokio-netem`.
//! - KV `Node` ghost-append / >3 post-commit retry exhaustion (`own_outcomes` boundedness),
//!   group-commit + `max_batch_bytes` splitting, full `Proc` semantics (`Put`/`Delete`/`Incr`/
//!   `Transfer`), `scan`/`get` vs model, `start_empty`/`ensure_empty_log`, and `stop()` mid-commit
//!   over `tokio-netem`.
//! - Advanced SQLite DDL/DML (`WITHOUT ROWID`, `STRICT`, `GENERATED ALWAYS AS`, `FTS5`,
//!   `ALTER TABLE ADD/RENAME/DROP COLUMN`, `CHECK`, `FOREIGN KEY`, `RETURNING`, `UPSERT`,
//!   JSON1, triggers) across competing producers + late snapshot restorer over `tokio-netem`.
//! - Hegel property-based stateful test of `PageStore` + VFS multi-pin snapshot isolation +
//!   `VACUUM` shrink/regrow + `model::delta`/`undelta` + `install_at` restore jumps.
//! - `s3-load` CLI matrix (`put`, `get`, `create`, `cas`, `--signed-client lean/object-store`,
//!   `--server-pid`, error reporting on 500 responses, and invalid arg rejection) over `tokio-netem`.
//! - Deterministic `sim::run::run_seed` multi-seed hostile sweep + trace determinism + bug
//!   detection (`Bug::IgnoreExpected` and `Bug::ForgetAcked`).

mod common;

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::anyhow;
use async_trait::async_trait;
use bytes::Bytes;
use common::{
    NetEmControls, NetEmProfile, NetEmProxy, exec_sql_barrier, local_rt, start_mock_s2, start_s3mem, wait_sql_quiesced,
};
use hegel::generators as gs;
use rusqlite::{Connection, OpenFlags};
use serde_json::json;
use sqlog::bench_distributed::{
    self, Barrier, Config as DistConfig, Identity, Info, Prepare, Report, RunId, RunRequest, Worker,
};
use sqlog::log::{AppendError, Log, MemLog, Record};
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::sim::log::Bug;
use sqlog::sim::run::{Options as SimOptions, run_seed};
use sqlog::sql::model::{self, SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::sql::vfs::{self, PAGE_SIZE, PageStore, VFS_NAME};
use sqlog::state::{Outcome, Proc, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

// =========================================================================
// Shared helpers & fault-injecting Log wrappers
// =========================================================================

async fn connect_s2(endpoint: &str, stream: &str) -> Arc<dyn Log> {
    let base = format!("{endpoint}/v1");
    Arc::new(S2Log::connect_base(&base, stream, "tok", true).await.expect("connect mock s2"))
}

fn sql_txn(stmts: Vec<(&str, Vec<serde_json::Value>)>) -> SqlTxn {
    SqlTxn {
        stmts: stmts.into_iter().map(|(sql, params)| Stmt { sql: sql.into(), params }).collect(),
        ..Default::default()
    }
}

fn unix_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

/// Drops the acknowledgement on the first `remaining` successful inner appends (so the record
/// **durably lands** on the inner log, yet `append()` returns `Err(AppendError::Other)`).
struct PostCommitDropLog {
    inner: Arc<dyn Log>,
    remaining: AtomicUsize,
    dropped: AtomicU64,
}

impl PostCommitDropLog {
    fn new(inner: Arc<dyn Log>, drops: usize) -> Arc<Self> {
        Arc::new(Self { inner, remaining: AtomicUsize::new(drops), dropped: AtomicU64::new(0) })
    }

    fn take(&self) -> bool {
        let mut cur = self.remaining.load(Ordering::SeqCst);
        while cur > 0 {
            match self.remaining.compare_exchange(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => return true,
                Err(next) => cur = next,
            }
        }
        false
    }
}

#[async_trait]
impl Log for PostCommitDropLog {
    async fn append(&self, expected_seq: Option<u64>, body: Bytes) -> Result<u64, AppendError> {
        let res = self.inner.append(expected_seq, body).await;
        if res.is_ok() && self.take() {
            self.dropped.fetch_add(1, Ordering::SeqCst);
            return Err(AppendError::Other(anyhow!("injected post-commit drop")));
        }
        res
    }

    async fn read(&self, from: u64, wait: Duration) -> anyhow::Result<Vec<Record>> {
        self.inner.read(from, wait).await
    }

    async fn trim(&self, before: u64) -> anyhow::Result<()> {
        self.inner.trim(before).await
    }
}

/// Stalls `append()` until released (to test `Node::stop()` cancelling an in-flight `commit()`).
struct StallAppendLog {
    inner: Arc<dyn Log>,
    stall: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl StallAppendLog {
    fn new(inner: Arc<dyn Log>) -> Arc<Self> {
        Arc::new(Self { inner, stall: AtomicBool::new(false), entered: Notify::new(), release: Notify::new() })
    }
}

#[async_trait]
impl Log for StallAppendLog {
    async fn append(&self, expected_seq: Option<u64>, body: Bytes) -> Result<u64, AppendError> {
        if self.stall.load(Ordering::SeqCst) {
            self.entered.notify_waiters();
            self.release.notified().await;
            return Err(AppendError::Other(anyhow!("released stall")));
        }
        self.inner.append(expected_seq, body).await
    }

    async fn read(&self, from: u64, wait: Duration) -> anyhow::Result<Vec<Record>> {
        self.inner.read(from, wait).await
    }

    async fn trim(&self, before: u64) -> anyhow::Result<()> {
        self.inner.trim(before).await
    }
}

async fn serve_worker(worker: Arc<Worker>) -> (std::net::SocketAddr, tokio::task::AbortHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let h = tokio::spawn(async move {
        let _ = axum::serve(listener, bench_distributed::router(worker)).await;
    })
    .abort_handle();
    (addr, h)
}

// =========================================================================
// 1. bench_distributed cancellation, mid-flight disconnect, and pass=false
// =========================================================================

#[test]
fn bench_distributed_cancellation_mid_flight_disconnect_and_fail_report_over_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, _s2_state, s2_task) = start_mock_s2().await;
        let p_s2 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        p_s2.controls.apply(NetEmProfile { c2s_slice: 256, s2c_slice: 256, c2s_delay_ms: 1, s2c_delay_ms: 1, ..Default::default() });

        // --- Part A: Cancel bench_distributed::run mid-flight and verify worker StageGuard -> Failed ---
        let cfg = NodeConfig { append: AppendMode::Conditional, epoch: Duration::from_millis(2), ..Default::default() };
        let id = Identity::new("bkt".into(), "dist-cancel".into(), &cfg);
        let w1 = Worker::new(connect_s2(&p_s2.http_endpoint(), "dist-cancel").await, cfg.clone(), id.clone()).await.unwrap();
        let w2 = Worker::new(connect_s2(&p_s2.http_endpoint(), "dist-cancel").await, cfg.clone(), id.clone()).await.unwrap();
        let (addr1, srv1) = serve_worker(w1.clone()).await;
        let (addr2, srv2) = serve_worker(w2.clone()).await;
        let pw1 = NetEmProxy::start(addr1, NetEmControls::clean()).await;
        let pw2 = NetEmProxy::start(addr2, NetEmControls::clean()).await;
        pw1.controls.apply(NetEmProfile { c2s_slice: 128, s2c_slice: 128, ..Default::default() });
        pw2.controls.apply(NetEmProfile { c2s_slice: 128, s2c_slice: 128, ..Default::default() });

        let urls = vec![pw1.http_endpoint(), pw2.http_endpoint()];
        let http = reqwest::Client::new();

        // Run the coordinator on its own dedicated runtime so we can cancel and measure runtime
        // shutdown time (< 3s proves parallel()'s AbortOnDrop killed the 30s peer HTTP tasks!).
        let coord_urls = urls.clone();
        let s2_for_poll = _s2_state.clone();
        let coord_thread = std::thread::spawn(move || {
            let sub_rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
            let t_cancel = sub_rt.block_on(async move {
                let mut run_fut = Box::pin(bench_distributed::run(DistConfig {
                    workers: coord_urls,
                    clients: 4,
                    accounts: 8,
                    duration: Duration::from_secs(30),
                }));
                let client = reqwest::Client::new();
                // Wait until seeding has landed on S2 AND both workers report `phase == "Busy"`
                // concurrently for >150ms (seeding only puts worker 0 in Busy, and `/seeded`
                // finishes in milliseconds, whereas `/run` holds BOTH workers in Busy for 33s).
                let poll_busy = async {
                    let deadline = Instant::now() + Duration::from_secs(10);
                    let mut both_busy_since: Option<Instant> = None;
                    while Instant::now() < deadline {
                        let seeded = s2_for_poll.len("dist-cancel") > 0;
                        if seeded
                            && let Ok(r0) = client.get(format!("{}/info", urls[0])).send().await
                            && let Ok(i0) = r0.json::<Info>().await
                            && let Ok(r1) = client.get(format!("{}/info", urls[1])).send().await
                            && let Ok(i1) = r1.json::<Info>().await
                            && i0.phase == "Busy"
                            && i1.phase == "Busy"
                        {
                            let since = *both_busy_since.get_or_insert_with(Instant::now);
                            if since.elapsed() >= Duration::from_millis(150) {
                                return;
                            }
                        } else {
                            both_busy_since = None;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    panic!("workers never entered Busy in /run");
                };
                tokio::select! {
                    res = &mut run_fut => panic!("30s distributed bench finished early: {res:?}"),
                    () = poll_busy => {}
                }
                drop(run_fut);
                Instant::now()
            });
            drop(sub_rt);
            t_cancel.elapsed()
        });
        let shutdown_elapsed = coord_thread.join().expect("coord thread");
        assert!(
            shutdown_elapsed < Duration::from_secs(4),
            "cancelling 30s bench_distributed::run took {shutdown_elapsed:?} to shut down runtime"
        );

        // Both workers MUST transition from Busy -> Failed (not remain wedged in Busy!) once
        // Axum detects the dropped client connections and drops the `/run` handler futures.
        for (i, ep) in [pw1.http_endpoint(), pw2.http_endpoint()].iter().enumerate() {
            let phase = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let info: Info = http.get(format!("{ep}/info")).send().await.unwrap().json().await.unwrap();
                    if info.phase == "Failed" {
                        return info.phase;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("worker {i} stayed stuck instead of transitioning to Failed"));
            assert_eq!(phase, "Failed");

            // Confirm worker rejects any further prepare request with 409 Conflict.
            let resp = http
                .post(format!("{ep}/prepare"))
                .json(&Prepare {
                    run_id: 999,
                    node_id: if i == 0 { w1.info_node_id(&http, ep).await } else { w2.info_node_id(&http, ep).await },
                    identity: id.clone(),
                    seed_node: 1,
                    accounts: 4,
                })
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::CONFLICT);
        }

        pw1.shutdown();
        pw2.shutdown();
        srv1.abort();
        srv2.abort();

        // --- Part B: Direct mid-/verify HTTP client disconnect -> StageGuard sets Failed ---
        let log_b = Arc::new(MemLog::new(Duration::from_millis(1), 0.0));
        let id_b = Identity::new("bkt".into(), "dist-verify-dc".into(), &cfg);
        let wb = Worker::new(log_b, cfg.clone(), id_b.clone()).await.unwrap();
        let (addr_b, srv_b) = serve_worker(wb.clone()).await;
        let pwb = NetEmProxy::start(addr_b, NetEmControls::clean()).await;
        let ep_b = pwb.http_endpoint();
        let info_b: Info = http.get(format!("{ep_b}/info")).send().await.unwrap().json().await.unwrap();
        assert_eq!(info_b.phase, "Fresh");

        let run_id = 4242u64;
        let prep_resp = http
            .post(format!("{ep_b}/prepare"))
            .json(&Prepare { run_id, node_id: info_b.node_id, identity: id_b.clone(), seed_node: info_b.node_id, accounts: 4 })
            .send()
            .await
            .unwrap();
        assert!(prep_resp.status().is_success());
        let seed_snap: bench_distributed::Snapshot = http
            .post(format!("{ep_b}/seed"))
            .json(&RunId { run_id })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let seeded_resp = http
            .post(format!("{ep_b}/seeded"))
            .json(&Barrier { run_id, next_seq: seed_snap.next_seq })
            .send()
            .await
            .unwrap();
        assert!(seeded_resp.status().is_success());
        let run_resp = http
            .post(format!("{ep_b}/run"))
            .json(&RunRequest { run_id, clients: 2, duration_ms: 80, start_unix_ms: unix_ms() + 80 })
            .send()
            .await
            .unwrap();
        assert!(run_resp.status().is_success());

        // Start `/verify` waiting for `u64::MAX`, then drop the HTTP request mid-flight!
        let verify_client = reqwest::Client::new();
        let ep_b2 = ep_b.clone();
        let verify_task = tokio::spawn(async move {
            let _ = verify_client
                .post(format!("{ep_b2}/verify"))
                .json(&Barrier { run_id, next_seq: u64::MAX })
                .send()
                .await;
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let info: Info = http.get(format!("{ep_b}/info")).send().await.unwrap().json().await.unwrap();
                if info.phase == "Busy" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("worker never entered Busy for /verify");
        verify_task.abort();
        // Force TCP reset through the proxy so the server sees the disconnect immediately.
        pwb.controls.kill_all();

        let phase_after = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(resp) = http.get(format!("{ep_b}/info")).send().await
                    && let Ok(info) = resp.json::<Info>().await
                    && info.phase == "Failed"
                {
                    return info.phase;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("worker stayed Busy after /verify client disconnect");
        assert_eq!(phase_after, "Failed");
        pwb.shutdown();
        srv_b.abort();

        // --- Part C: Distributed run with injected post-commit append error -> Report { pass: false } ---
        let id_c = Identity::new("bkt".into(), "dist-fail".into(), &cfg);
        let raw_c1 = connect_s2(&p_s2.http_endpoint(), "dist-fail").await;
        let raw_c2 = connect_s2(&p_s2.http_endpoint(), "dist-fail").await;
        // Drop 1 post-commit ack on worker 2 (not the seed worker, so seeding succeeds cleanly
        // and the injected append error happens during the load phase!).
        let fault_c2 = PostCommitDropLog::new(raw_c2, 1);
        let wc1 = Worker::new(raw_c1, cfg.clone(), id_c.clone()).await.unwrap();
        let wc2 = Worker::new(fault_c2.clone(), cfg.clone(), id_c.clone()).await.unwrap();
        let (addr_c1, srv_c1) = serve_worker(wc1).await;
        let (addr_c2, srv_c2) = serve_worker(wc2).await;

        let report = bench_distributed::run(DistConfig {
            workers: vec![format!("http://{addr_c1}"), format!("http://{addr_c2}")],
            clients: 4,
            accounts: 12,
            duration: Duration::from_millis(200),
        })
        .await
        .expect("coordinator should still return a Report when append_errors > 0");
        bench_distributed::print_report(&report);
        assert_eq!(fault_c2.dropped.load(Ordering::SeqCst), 1, "fault should have fired");
        assert!(!report.pass, "report.pass must be false when append_errors > 0");
        assert!(report.metrics.append_errors >= 1);
        // Even with a post-commit drop, exact-once deduplication preserves money and identical state!
        assert_eq!(report.snapshots[0].hash, report.snapshots[1].hash);
        assert_eq!(report.snapshots[0].total, 12 * 1000);
        assert!(report.snapshots[0].accounts_valid && report.snapshots[1].accounts_valid);
        assert!(report.snapshots.iter().all(|s| s.duplicates_skipped >= 1));

        // JSON roundtrip check on Report.
        let encoded = serde_json::to_vec(&report).unwrap();
        let decoded: Report = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded.pass, report.pass);
        assert_eq!(decoded.run_id, report.run_id);
        assert_eq!(decoded.final_next_seq, report.final_next_seq);

        srv_c1.abort();
        srv_c2.abort();
        p_s2.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

trait WorkerInfoExt {
    async fn info_node_id(&self, http: &reqwest::Client, ep: &str) -> u64;
}

impl WorkerInfoExt for Arc<Worker> {
    async fn info_node_id(&self, http: &reqwest::Client, ep: &str) -> u64 {
        http.get(format!("{ep}/info")).send().await.unwrap().json::<Info>().await.unwrap().node_id
    }
}

// =========================================================================
// 2. KV Node ghost-append retry exhaustion, group commit, Proc matrix & stop
// =========================================================================

#[test]
fn kv_node_ghost_append_retry_exhaustion_group_commit_and_stop_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, _s2_state, s2_task) = start_mock_s2().await;
        let proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        proxy.controls.apply(NetEmProfile { c2s_slice: 192, s2c_slice: 192, ..Default::default() });

        for (mode, stream) in [
            (AppendMode::Conditional, "kv-ghost-cond"),
            (AppendMode::Unconditional, "kv-ghost-uncond"),
        ] {
            let base_log = connect_s2(&proxy.http_endpoint(), stream).await;
            let drop_log = PostCommitDropLog::new(base_log.clone(), 4);
            let cfg = NodeConfig {
                append: mode,
                epoch: Duration::from_millis(8),
                max_batch_bytes: 256,
            };

            // Verify start_empty succeeds on a fresh stream.
            let writer = Node::start_empty(drop_log.clone(), cfg.clone()).await.expect("fresh stream");
            writer.ensure_empty_log().await.expect("still empty");
            let follower = Node::start(connect_s2(&proxy.http_endpoint(), stream).await, cfg.clone());

            // 1. Trigger >3 consecutive post-commit drops on a single batch: `submit` MUST return
            // `Err("outcome unknown")` while the ghost batch still lands & applies exact-once!
            let err = writer.submit(Proc::Incr { key: "ghost".into(), by: 7 }).await.unwrap_err();
            assert!(format!("{err:#}").contains("outcome unknown"), "unexpected err: {err:#}");
            assert_eq!(drop_log.dropped.load(Ordering::SeqCst), 4);
            assert_eq!(writer.stats.append_errors.load(Ordering::Relaxed), 4);

            // Both writer (via tail_loop) and follower must apply the ghost batch EXACTLY ONCE,
            // skipping the 3 duplicate retries!
            writer.wait_applied(4).await;
            follower.wait_applied(4).await;
            assert_eq!(writer.get("ghost", 4).await.1, Some(Value::Int(7)));
            assert_eq!(follower.get("ghost", 4).await.1, Some(Value::Int(7)));
            assert_eq!(writer.with_state(|s| s.duplicates_skipped), 3);
            assert_eq!(follower.with_state(|s| s.duplicates_skipped), 3);

            // Non-empty log must now be rejected by start_empty and ensure_empty_log.
            assert!(Node::start_empty(base_log.clone(), cfg.clone()).await.is_err());
            assert!(writer.ensure_empty_log().await.is_err());

            // 2. Subsequent ordered Proc matrix covering all Proc variants & abort conditions.
            let ordered = vec![
                (Proc::Put { key: "acct:0".into(), value: Value::Int(100) }, true),
                (Proc::Put { key: "acct:1".into(), value: Value::Int(50) }, true),
                (Proc::Put { key: "acct:text".into(), value: Value::Text("hello".into()) }, true),
                (Proc::Put { key: "acct:max".into(), value: Value::Int(i64::MAX) }, true),
                (Proc::Put { key: "tmp:del".into(), value: Value::Text("gone".into()) }, true),
                (Proc::Delete { key: "tmp:del".into() }, true),
                (Proc::Delete { key: "tmp:missing".into() }, true),
                (Proc::Incr { key: "acct:0".into(), by: -10 }, true),
                (Proc::Incr { key: "acct:text".into(), by: 1 }, false),        // abort: non-int
                (Proc::Incr { key: "acct:max".into(), by: 1 }, false),         // abort: overflow
                (Proc::Transfer { from: "acct:0".into(), to: "acct:1".into(), amount: 25 }, true),
                (Proc::Transfer { from: "acct:0".into(), to: "acct:0".into(), amount: 10 }, true), // self-transfer ok
                (Proc::Transfer { from: "acct:0".into(), to: "acct:1".into(), amount: -1 }, false), // abort: negative
                (Proc::Transfer { from: "acct:0".into(), to: "acct:1".into(), amount: 999 }, false), // abort: insufficient
                (Proc::Transfer { from: "acct:0".into(), to: "acct:max".into(), amount: 1 }, false), // abort: overflow
                (Proc::Transfer { from: "acct:text".into(), to: "acct:1".into(), amount: 1 }, false), // abort: non-int
            ];
            let mut max_seq = 0u64;
            for (p, expect_ok) in ordered {
                let res = writer.submit(p).await.expect("submit after ghost must succeed");
                if expect_ok {
                    assert_eq!(res.outcome, Outcome::Committed);
                } else {
                    assert!(matches!(res.outcome, Outcome::Aborted(_)), "expected abort, got {:?}", res.outcome);
                }
                max_seq = max_seq.max(res.seq);
            }
            // Add a concurrent burst of 24 Put ops with 40-byte values (> max_batch_bytes = 256) to
            // force both group-commit batching AND max_batch_bytes splitting!
            let mut burst = Vec::new();
            for i in 0..24 {
                let w = writer.clone();
                burst.push(tokio::spawn(async move {
                    w.submit(Proc::Put { key: format!("burst:{i:02}"), value: Value::Text("v".repeat(40)) }).await
                }));
            }
            for f in burst {
                let res = f.await.unwrap().expect("burst submit");
                assert_eq!(res.outcome, Outcome::Committed);
                max_seq = max_seq.max(res.seq);
            }

            let target = max_seq + 1;
            writer.wait_applied(target).await;
            follower.wait_applied(target).await;
            assert_eq!(writer.with_state(|s| s.hash()), follower.with_state(|s| s.hash()));
            assert_eq!(writer.get("tmp:del", target).await.1, None);
            assert_eq!(writer.get("acct:max", target).await.1, Some(Value::Int(i64::MAX)));

            // Verify scan(prefix, limit, min_seq) on both nodes.
            let (w_seq, w_scan) = writer.scan("burst:", 10, target).await;
            let (f_seq, f_scan) = follower.scan("burst:", 10, target).await;
            assert!(w_seq >= target && f_seq >= target);
            assert_eq!(w_scan.len(), 10);
            assert_eq!(w_scan, f_scan);
            assert_eq!(w_scan[0].0, "burst:00");
            assert_eq!(w_scan[9].0, "burst:09");

            writer.stop();
            follower.stop();
        }

        // 3. Verify `Node::stop()` while `commit()` is blocked inside `log.append()` immediately
        // unblocks `submit()` with `Err("node stopped")`.
        let stall_log = StallAppendLog::new(Arc::new(MemLog::new(Duration::ZERO, 0.0)));
        stall_log.stall.store(true, Ordering::SeqCst);
        let node = Node::start(stall_log.clone(), NodeConfig::default());
        let entered = stall_log.entered.notified();
        tokio::pin!(entered);
        let n2 = node.clone();
        let submit_task = tokio::spawn(async move { n2.submit(Proc::Incr { key: "k".into(), by: 1 }).await });
        tokio::time::timeout(Duration::from_secs(5), entered).await.expect("append never entered stall");
        node.stop();
        let err = tokio::time::timeout(Duration::from_secs(5), submit_task)
            .await
            .expect("submit hung after node.stop()")
            .unwrap()
            .unwrap_err();
        assert!(format!("{err:#}").contains("node stopped"), "unexpected err: {err:#}");
        stall_log.release.notify_waiters();

        proxy.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 3. Advanced SQLite features across competing producers + snapshot restore
// =========================================================================

#[test]
fn sql_advanced_sqlite_features_fts5_strict_without_rowid_generated_alter_multi_producer_over_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_task) = start_mock_s2().await;
        let p_prod0 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p_prod1 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p_rw = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        for p in [&p_prod0, &p_prod1, &p_rw] {
            p.controls.apply(NetEmProfile { c2s_slice: 256, s2c_slice: 256, c2s_delay_ms: 1, s2c_delay_ms: 1, ..Default::default() });
        }

        struct Guard(Vec<Arc<SqlNode>>);
        impl Drop for Guard {
            fn drop(&mut self) {
                for n in &self.0 {
                    n.stop();
                }
            }
        }
        let mut guard = Guard(Vec::new());

        let mk_logs = |ep: String| async move {
            Logs {
                cmd: connect_s2(&ep, "adv-cmd").await,
                fx: connect_s2(&ep, "adv-fx").await,
                snap: connect_s2(&ep, "adv-snap").await,
            }
        };

        let prod0 = SqlNode::start(
            mk_logs(p_prod0.http_endpoint()).await,
            SqlConfig { producer: true, snapshot_every: 4, epoch: Duration::from_millis(2), ..Default::default() },
        );
        let prod1 = SqlNode::start(
            mk_logs(p_prod1.http_endpoint()).await,
            SqlConfig { producer: true, snapshot_every: 4, epoch: Duration::from_millis(2), ..Default::default() },
        );
        let writer = SqlNode::start(
            mk_logs(p_rw.http_endpoint()).await,
            SqlConfig { producer: false, snapshot_every: 0, epoch: Duration::from_millis(2), ..Default::default() },
        );
        let reader = SqlNode::start(
            mk_logs(p_rw.http_endpoint()).await,
            SqlConfig { producer: false, snapshot_every: 0, epoch: Duration::from_millis(2), ..Default::default() },
        );
        guard.0.extend([prod0.clone(), prod1.clone(), writer.clone(), reader.clone()]);

        // 1. Create STRICT, WITHOUT ROWID, GENERATED columns, FTS5 virtual table, CHECK & triggers.
        let r = writer
            .execute(sql_txn(vec![
                (
                    "CREATE TABLE items(\
                        id INTEGER PRIMARY KEY, \
                        sku TEXT NOT NULL UNIQUE, \
                        qty INTEGER NOT NULL CHECK(qty >= 0), \
                        price INTEGER NOT NULL, \
                        subtotal INTEGER GENERATED ALWAYS AS (qty * price) STORED, \
                        label TEXT GENERATED ALWAYS AS (sku || ':' || qty) VIRTUAL\
                    ) STRICT",
                    vec![],
                ),
                ("CREATE TABLE kv_wr(k TEXT PRIMARY KEY, v INTEGER NOT NULL) WITHOUT ROWID", vec![]),
                ("CREATE VIRTUAL TABLE docs USING fts5(title, body)", vec![]),
                ("CREATE TABLE audit(id INTEGER PRIMARY KEY AUTOINCREMENT, msg TEXT NOT NULL)", vec![]),
                (
                    "CREATE TRIGGER items_ins AFTER INSERT ON items BEGIN \
                        INSERT INTO audit(msg) VALUES ('ins:' || NEW.sku || '=' || NEW.subtotal); \
                     END",
                    vec![],
                ),
            ]))
            .await
            .unwrap();
        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }), "{:?}", r.outcome);

        // 2. STRICT type rejection + CHECK rejection must abort cleanly without side effects.
        let bad_strict = writer
            .execute(sql_txn(vec![("INSERT INTO items(id, sku, qty, price) VALUES (1, 'A', 'not-an-int', 10)", vec![])]))
            .await
            .unwrap();
        assert!(matches!(bad_strict.outcome, TxnOutcome::Aborted { .. }));

        let bad_check = writer
            .execute(sql_txn(vec![("INSERT INTO items(id, sku, qty, price) VALUES (1, 'A', -5, 10)", vec![])]))
            .await
            .unwrap();
        assert!(matches!(bad_check.outcome, TxnOutcome::Aborted { .. }));

        // 3. Valid inserts + UPSERT + RETURNING + FTS5 + WITHOUT ROWID + JSON1.
        let ins = writer
            .execute(sql_txn(vec![
                (
                    "INSERT INTO items(id, sku, qty, price) VALUES (1, 'alpha', 3, 100), (2, 'beta', 4, 250) \
                     RETURNING id, subtotal, label",
                    vec![],
                ),
            ]))
            .await
            .unwrap();
        assert!(
            matches!(&ins.outcome, TxnOutcome::Committed { rows, .. }
                if rows == &vec![vec![json!(1), json!(300), json!("alpha:3")], vec![json!(2), json!(1000), json!("beta:4")]]),
            "unexpected RETURNING rows: {:?}",
            ins.outcome
        );

        let upsert = writer
            .execute(sql_txn(vec![
                (
                    "INSERT INTO items(id, sku, qty, price) VALUES (1, 'alpha', 5, 100) \
                     ON CONFLICT(id) DO UPDATE SET qty = items.qty + excluded.qty \
                     RETURNING qty, subtotal, label",
                    vec![],
                ),
                ("INSERT INTO kv_wr VALUES ('k1', 10), ('k2', 20)", vec![]),
                ("INSERT INTO docs(title, body) VALUES ('sqlog guide', 'deterministic sqlite over shared logs')", vec![]),
                ("INSERT INTO docs(title, body) VALUES ('raft notes', 'consensus replicated state machine')", vec![]),
                ("INSERT INTO docs(title, body) VALUES ('fts5 demo', 'sqlite full text search works deterministically')", vec![]),
            ]))
            .await
            .unwrap();
        assert!(matches!(upsert.outcome, TxnOutcome::Committed { .. }), "{:?}", upsert.outcome);

        // 4. ALTER TABLE ADD / RENAME / DROP COLUMN (exercises `PRAGMA quick_check` on STRICT/CHECK
        // tables and `sqlite_temp_master` authorizer rules).
        for sql in [
            "ALTER TABLE items ADD COLUMN note TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE items RENAME COLUMN note TO memo",
            "UPDATE items SET memo = json_object('sku', sku, 'sub', subtotal)",
            "ALTER TABLE kv_wr ADD COLUMN extra INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE kv_wr DROP COLUMN extra",
        ] {
            let alter = writer.execute(sql_txn(vec![(sql, vec![])])).await.unwrap();
            assert!(matches!(alter.outcome, TxnOutcome::Committed { .. }), "ALTER `{sql}` failed: {:?}", alter.outcome);
        }

        // 5. JS transaction exercising FTS5 MATCH + bm25 + JSON1 + WITHOUT ROWID update.
        let js_res = writer
            .execute(SqlTxn {
                js: Some(
                    "db.exec(\"UPDATE docs SET body = body || ' verified' WHERE title = 'sqlog guide'\");
                     db.exec(\"INSERT OR REPLACE INTO kv_wr VALUES ('k1', 99)\");
                     const hits = db.query(\"SELECT title FROM docs WHERE docs MATCH 'sqlite' ORDER BY bm25(docs), title\");
                     const jsonSum = db.query(\"SELECT sum(json_extract(memo, '$.sub')) AS s FROM items\")[0].s;
                     return { hits: hits.map(r => r.title), jsonSum };"
                        .into(),
                ),
                ..Default::default()
            })
            .await
            .unwrap();
        match &js_res.outcome {
            TxnOutcome::Committed { result: Some(v), .. } => {
                assert_eq!(v["jsonSum"], json!(1800));
                let mut hits: Vec<String> =
                    v["hits"].as_array().unwrap().iter().map(|x| x.as_str().unwrap().to_string()).collect();
                hits.sort();
                assert_eq!(hits, vec!["fts5 demo".to_string(), "sqlog guide".to_string()]);
            }
            other => panic!("unexpected js_res: {other:?}"),
        }

        // Push enough transactions to guarantee snapshots + trims occur.
        for i in 0..8i64 {
            let r = writer
                .execute(sql_txn(vec![("INSERT OR REPLACE INTO kv_wr VALUES (?1, ?2)", vec![json!(format!("n{i}")), json!(i)])]))
                .await
                .unwrap();
            assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));
        }

        let barrier = exec_sql_barrier(&writer, Duration::from_secs(10)).await;
        // Boot a cold late-joining node so it restores FTS5 / STRICT / WITHOUT ROWID / GENERATED
        // tables from a snapshot + catches up the tail!
        let late = SqlNode::start(
            mk_logs(p_rw.http_endpoint()).await,
            SqlConfig { producer: false, snapshot_every: 0, epoch: Duration::from_millis(2), ..Default::default() },
        );
        guard.0.push(late.clone());

        for n in &guard.0 {
            n.wait_cmd(barrier.cmd_seq + 1).await;
            n.wait_fx(barrier.fx_seq + 1).await;
        }
        wait_sql_quiesced(&guard.0, &s2_state, "adv-cmd", "adv-fx", "adv-snap", Duration::from_secs(10)).await;

        let want = prod0.digest();
        for (i, n) in guard.0.iter().enumerate() {
            assert_eq!(n.stats.diverged.load(Ordering::Relaxed), 0, "node {i} diverged");
            assert_eq!(n.digest(), want, "node {i} digest mismatch");
            let ic = n.query("PRAGMA integrity_check", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(ic.rows, vec![vec![json!("ok")]], "node {i} integrity check failed");
            let fts = n
                .query("SELECT count(*) FROM docs WHERE docs MATCH 'sqlite'", &[], barrier.cmd_seq + 1)
                .await
                .unwrap();
            assert_eq!(fts.rows, vec![vec![json!(2)]]);
            let gen_q = n
                .query("SELECT id, subtotal, label FROM items ORDER BY id", &[], barrier.cmd_seq + 1)
                .await
                .unwrap();
            assert_eq!(
                gen_q.rows,
                vec![
                    vec![json!(1), json!(800), json!("alpha:8")],
                    vec![json!(2), json!(1000), json!("beta:4")],
                ]
            );
            let audit_cnt = n.query("SELECT count(*) FROM audit", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(audit_cnt.rows, vec![vec![json!(2)]]);
        }

        drop(guard);
        p_prod0.shutdown();
        p_prod1.shutdown();
        p_rw.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 4. Hegel stateful PageStore + VFS multi-pin + VACUUM + delta + install_at
// =========================================================================

#[hegel::test(test_cases = 40)]
fn hegel_vfs_page_store_multi_pin_vacuum_delta_and_restore_jump(tc: hegel::TestCase) {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let p_name = format!("hegel_vfs_p_{id}");
    let f_name = format!("hegel_vfs_f_{id}");

    struct Unreg(String, String);
    impl Drop for Unreg {
        fn drop(&mut self) {
            vfs::unregister_store(&self.0);
            vfs::unregister_store(&self.1);
        }
    }

    let primary = PageStore::new();
    let follower = PageStore::new();
    vfs::register_store(&p_name, primary.clone());
    vfs::register_store(&f_name, follower.clone());
    let _unreg = Unreg(p_name.clone(), f_name.clone());

    let open_exec = |name: &str| {
        let c = Connection::open_with_flags_and_vfs(
            vfs::path(name, true),
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            VFS_NAME,
        )
        .unwrap();
        c.execute_batch(&format!("PRAGMA page_size={PAGE_SIZE}; PRAGMA journal_mode=MEMORY; PRAGMA synchronous=OFF;")).unwrap();
        c
    };
    let open_snap = |name: &str| {
        Connection::open_with_flags_and_vfs(
            vfs::path(name, false),
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            VFS_NAME,
        )
        .unwrap()
    };

    let mut exec_conn = open_exec(&p_name);
    exec_conn.execute_batch("CREATE TABLE kv(k INTEGER PRIMARY KEY, v INTEGER NOT NULL, pad BLOB NOT NULL)").unwrap();
    let (pages, db_pages) = primary.pending();
    let deltas: Vec<_> = pages.iter().map(|(pg, d)| model::delta(*pg, d, primary.latest_page(*pg).as_ref())).collect();
    primary.commit_pending();
    let decoded: Vec<_> = deltas
        .iter()
        .map(|d| (d.pgno, model::undelta(d, follower.latest_page(d.pgno).as_ref()).unwrap()))
        .collect();
    follower.install(decoded, db_pages);
    assert_eq!(primary.digest(), follower.digest());

    let mut model: BTreeMap<i64, i64> = BTreeMap::new();
    // Pinned historical snapshots: (conn, expected_sum, expected_count).
    let mut pinned: Vec<(Connection, i64, i64)> = Vec::new();
    let n_steps = tc.draw(gs::integers::<usize>().min_value(6).max_value(20));

    for step in 0..n_steps {
        let op = tc.draw(gs::integers::<u8>().min_value(0).max_value(5));
        match op {
            0 | 1 => {
                // Insert/replace row with variable-sized blob (forces page growth).
                let k = tc.draw(gs::integers::<i64>().min_value(1).max_value(12));
                let v = tc.draw(gs::integers::<i64>().min_value(-1000).max_value(1000));
                let pad_len = tc.draw(gs::integers::<usize>().min_value(16).max_value(6000));
                let pad = vec![(step as u8).wrapping_add(k as u8); pad_len];
                exec_conn.execute("INSERT OR REPLACE INTO kv VALUES (?1, ?2, ?3)", rusqlite::params![k, v, pad]).unwrap();
                model.insert(k, v);
            }
            2 => {
                // Delete a key (frees pages).
                let k = tc.draw(gs::integers::<i64>().min_value(1).max_value(12));
                exec_conn.execute("DELETE FROM kv WHERE k = ?1", [k]).unwrap();
                model.remove(&k);
            }
            3 => {
                // VACUUM shrinks the database and creates tombstones in PageStore!
                exec_conn.execute_batch("VACUUM").unwrap();
            }
            4 => {
                // Write + discard_pending: must NOT affect committed state or follower!
                let k = tc.draw(gs::integers::<i64>().min_value(100).max_value(110));
                exec_conn
                    .execute("INSERT OR REPLACE INTO kv VALUES (?1, 999999, ?2)", rusqlite::params![k, vec![0xEEu8; 5000]])
                    .unwrap();
                primary.discard_pending();
                exec_conn = open_exec(&p_name);
                continue;
            }
            _ => {
                // Open or release a pinned read snapshot.
                if pinned.len() < 3 && (pinned.is_empty() || tc.draw(gs::booleans())) {
                    let s_conn = open_snap(&p_name);
                    s_conn.execute_batch("BEGIN").unwrap();
                    let (sum, cnt): (i64, i64) = s_conn
                        .query_row("SELECT COALESCE(sum(v), 0), count(*) FROM kv", [], |r| Ok((r.get(0)?, r.get(1)?)))
                        .unwrap();
                    let expected_sum: i64 = model.values().sum();
                    assert_eq!(sum, expected_sum);
                    assert_eq!(cnt, model.len() as i64);
                    pinned.push((s_conn, expected_sum, model.len() as i64));
                } else if let Some((s_conn, exp_sum, exp_cnt)) = pinned.pop() {
                    let (sum, cnt): (i64, i64) = s_conn
                        .query_row("SELECT COALESCE(sum(v), 0), count(*) FROM kv", [], |r| Ok((r.get(0)?, r.get(1)?)))
                        .unwrap();
                    assert_eq!(sum, exp_sum, "pinned snapshot sum drifted!");
                    assert_eq!(cnt, exp_cnt, "pinned snapshot count drifted!");
                    s_conn.execute_batch("COMMIT").unwrap();
                }
                continue;
            }
        }

        // Replicate via delta/undelta (or occasional snapshot `install_at` jump).
        let (pending_pages, new_db_pages) = primary.pending();
        let deltas: Vec<_> = pending_pages
            .iter()
            .map(|(pg, d)| model::delta(*pg, d, primary.latest_page(*pg).as_ref()))
            .collect();
        let v_new = primary.commit_pending();
        if step % 7 == 6 {
            // Simulate a snapshot restore jump on follower using `install_at`.
            let snap_pages: Vec<_> = primary.capture().into_iter().enumerate().map(|(i, p)| (i as u32 + 1, p)).collect();
            follower.install_at(v_new, snap_pages, primary.latest_size());
        } else {
            let applied: Vec<_> = deltas
                .iter()
                .map(|d| (d.pgno, model::undelta(d, follower.latest_page(d.pgno).as_ref()).unwrap()))
                .collect();
            follower.install(applied, new_db_pages);
        }

        assert_eq!(primary.digest(), follower.digest(), "digest mismatch at step {step}");

        // Every still-pinned snapshot MUST still see its exact frozen historical state!
        for (s_conn, exp_sum, exp_cnt) in &pinned {
            let (sum, cnt): (i64, i64) = s_conn
                .query_row("SELECT COALESCE(sum(v), 0), count(*) FROM kv", [], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap();
            assert_eq!(sum, *exp_sum);
            assert_eq!(cnt, *exp_cnt);
        }
    }

    // Release all remaining pins and verify both primary and follower pass integrity_check & match model.
    for (s_conn, exp_sum, exp_cnt) in pinned {
        let (sum, cnt): (i64, i64) = s_conn
            .query_row("SELECT COALESCE(sum(v), 0), count(*) FROM kv", [], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap();
        assert_eq!(sum, exp_sum);
        assert_eq!(cnt, exp_cnt);
        s_conn.execute_batch("COMMIT").unwrap();
    }

    let expected_sum: i64 = model.values().sum();
    for name in [&p_name, &f_name] {
        let c = open_snap(name);
        let ic: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(ic, "ok");
        let (sum, cnt): (i64, i64) =
            c.query_row("SELECT COALESCE(sum(v), 0), count(*) FROM kv", [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!(sum, expected_sum);
        assert_eq!(cnt, model.len() as i64);
    }
}

// =========================================================================
// 5. s3-load CLI matrix + signed clients + error reporting over netem
// =========================================================================

#[test]
fn s3load_cli_matrix_signed_clients_and_error_reporting_over_netem() {
    let bin = env!("CARGO_BIN_EXE_sqlog");
    let rt = local_rt();
    rt.block_on(async {
        let (s3_addr, s3_task) = start_s3mem().await;
        let proxy = NetEmProxy::start(s3_addr, NetEmControls::clean()).await;
        proxy.controls.apply(NetEmProfile { c2s_slice: 512, s2c_slice: 512, ..Default::default() });
        let ep = proxy.http_endpoint();
        let pid_str = std::process::id().to_string();

        // Run a compact CLI matrix in blocking threads so the runtime keeps driving s3mem & proxy.
        let cases: Vec<(&str, Vec<String>, &str)> = vec![
            (
                "put-pipelined",
                vec!["s3-load", "--endpoint", &ep, "--bucket", "b1", "--op", "put", "--conns", "2", "--pipeline", "3", "--secs", "1", "--size", "128", "--threads", "2"]
                    .into_iter().map(String::from).collect(),
                "Put conns=2 size=128 pipeline=3:",
            ),
            (
                "get-pipelined-with-server-pid",
                vec!["s3-load", "--endpoint", &ep, "--bucket", "b1", "--op", "get", "--conns", "2", "--pipeline", "2", "--secs", "1", "--size", "64", "--threads", "2", "--server-pid", &pid_str]
                    .into_iter().map(String::from).collect(),
                "server ",
            ),
            (
                "cas",
                vec!["s3-load", "--endpoint", &ep, "--bucket", "b1", "--op", "cas", "--conns", "3", "--secs", "1", "--size", "32", "--threads", "2"]
                    .into_iter().map(String::from).collect(),
                "412/s",
            ),
            (
                "signed-lean-create",
                vec!["s3-load", "--endpoint", &ep, "--bucket", "b2", "--op", "create", "--conns", "2", "--secs", "1", "--size", "64", "--threads", "2", "--signed-client", "lean"]
                    .into_iter().map(String::from).collect(),
                "errors 0,",
            ),
            (
                "signed-object-store-get",
                vec!["s3-load", "--endpoint", &ep, "--bucket", "b2", "--op", "get", "--conns", "2", "--secs", "1", "--size", "64", "--threads", "2", "--signed-client", "object-store"]
                    .into_iter().map(String::from).collect(),
                "errors 0,",
            ),
        ];

        for (label, args, needle) in cases {
            let out = tokio::task::spawn_blocking(move || Command::new(bin).args(&args).output().unwrap()).await.unwrap();
            let stdout = String::from_utf8_lossy(&out.stdout);
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(out.status.success(), "{label} failed: status={:?}\nstdout={stdout}\nstderr={stderr}", out.status);
            assert!(stdout.contains(needle), "{label} missing `{needle}` in stdout:\n{stdout}");
        }

        // Invalid argument matrix must fail fast with non-zero exit code.
        for bad_args in [
            vec!["s3-load", "--endpoint", &ep, "--op", "put", "--conns", "0", "--secs", "1"],
            vec!["s3-load", "--endpoint", &ep, "--op", "cas", "--pipeline", "2", "--secs", "1"],
            vec!["s3-load", "--endpoint", &ep, "--op", "put", "--signed-client", "lean", "--secs", "1"],
            vec!["s3-load", "--endpoint", "https://127.0.0.1:9", "--op", "put", "--secs", "1"],
        ] {
            let args: Vec<String> = bad_args.into_iter().map(String::from).collect();
            let out = tokio::task::spawn_blocking(move || Command::new(bin).args(&args).output().unwrap()).await.unwrap();
            assert!(!out.status.success(), "expected failure for {out:?}");
        }

        // Mock HTTP server: accepts bucket PUT with 200, then returns 500 on object PUTs so
        // `s3-load` exercises its error-tally + `first error: status 500` reporting cleanly!
        let err_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let err_addr = err_listener.local_addr().unwrap();
        let err_srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = err_listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    loop {
                        let n = match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => n,
                        };
                        let head = String::from_utf8_lossy(&buf[..n]);
                        let resp = if head.starts_with("PUT /errbkt HTTP/1.1") {
                            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
                        } else {
                            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n"
                        };
                        if sock.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        })
        .abort_handle();

        let err_ep = format!("http://{err_addr}");
        let err_args: Vec<String> = vec![
            "s3-load", "--endpoint", &err_ep, "--bucket", "errbkt", "--op", "put", "--conns", "1", "--secs", "1", "--size", "0", "--threads", "1",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let out = tokio::task::spawn_blocking(move || Command::new(bin).args(&err_args).output().unwrap()).await.unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "500 test failed: stdout={stdout}\nstderr={stderr}");
        assert!(stdout.contains("first error: status 500"), "expected `first error: status 500`, got:\n{stdout}");

        err_srv.abort();
        proxy.shutdown();
        s3_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 6. Deterministic sim::run multi-seed hostile sweep + bug detection
// =========================================================================

#[test]
fn sim_run_hostile_multiseed_and_bug_detection_wave15() {
    // Run 12 fresh hostile seeds in parallel threads.
    let seeds: Vec<u64> = (200..212).collect();
    let reports: Vec<_> = std::thread::scope(|s| {
        let handles: Vec<_> = seeds
            .iter()
            .map(|&seed| {
                s.spawn(move || {
                    let opts = SimOptions { secs: 6, bug: Bug::None, hostile: true };
                    run_seed(seed, &opts).0
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let mut total_committed = 0u64;
    let mut total_queries = 0u64;
    for r in &reports {
        assert!(r.failures.is_empty(), "seed {} failed: {:#?}", r.seed, r.failures);
        assert!(r.committed > 0, "seed {} committed nothing", r.seed);
        total_committed += r.committed;
        total_queries += r.queries;
    }
    assert!(total_committed >= 200, "expected substantial hostile workload, got {total_committed}");
    assert!(total_queries >= 50, "expected substantial queries, got {total_queries}");

    // Determinism check: re-running seed 203 in a fresh thread produces the exact same trace hash.
    let again = std::thread::spawn(|| run_seed(203, &SimOptions { secs: 6, bug: Bug::None, hostile: true }).0)
        .join()
        .unwrap();
    assert_eq!(again.trace, reports[3].trace, "hostile simulation must be deterministic");

    // Verify both planted log bugs are detected on fresh seeds.
    let caught_ignore = (220..226).any(|seed| {
        let r = std::thread::spawn(move || run_seed(seed, &SimOptions { secs: 5, bug: Bug::IgnoreExpected, hostile: false }).0)
            .join()
            .unwrap();
        !r.failures.is_empty()
    });
    assert!(caught_ignore, "sim failed to detect Bug::IgnoreExpected");

    let caught_forget = (220..240).any(|seed| {
        let r = std::thread::spawn(move || run_seed(seed, &SimOptions { secs: 5, bug: Bug::ForgetAcked, hostile: false }).0)
            .join()
            .unwrap();
        !r.failures.is_empty()
    });
    assert!(caught_forget, "sim failed to detect Bug::ForgetAcked");
}
