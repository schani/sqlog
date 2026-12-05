//! Wave 5 Suite 10: Post-commit `AppendError::Other` fault injection (forcing duplicate
//! batches on `cmd`, duplicate/lost-ack `fx` and `snap` chunks in `SqlNode`, and duplicate
//! batches in KV `Node` for both `Conditional` and `Unconditional` modes), full end-to-end
//! execution of `sqlog::sql::bench::run` and `sqlog::bench::run` under `tokio-netem`, plus
//! concurrent `query()` hammering during continuous `restore()` and `SqlNode::stop()` lifecycle.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use bytes::Bytes;
use common::{NetEmControls, NetEmProfile, NetEmProxy, exec_sql_barrier, local_rt, start_mock_s2, wait_sql_quiesced};
use serde_json::json;
use sqlog::bench::{self as kv_bench, BenchConfig as KvBenchConfig};
use sqlog::log::{AppendError, Log, Record};
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::sql::bench::{self as sql_bench, SqlBenchConfig};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::state::{Outcome, Proc, Value};

// =========================================================================
// Fault-injecting `Log` wrappers
// =========================================================================

/// Wraps any `Log` and, for the first `fail_after_commit` calls to `append(...)`, forwards
/// the append to the inner log (so the record **durably commits**!) and then returns
/// `Err(AppendError::Other(...))`. Also supports injecting `fail_before_commit` consecutive
/// hard failures (to test >3 retry exhaustion).
struct PostCommitFailLog {
    inner: Arc<dyn Log>,
    /// Remaining post-commit drops to inject (at most 1 per alternating call so retries succeed!).
    fail_after_commit: AtomicUsize,
    /// Counts successful inner appends so we only drop on even calls (forcing 1 retry per batch).
    ok_calls: AtomicUsize,
    /// Remaining appends that fail WITHOUT hitting `inner` (simulating total outage).
    fail_before_commit: AtomicUsize,
    committed_then_errored: AtomicU64,
    hard_errored: AtomicU64,
    label: &'static str,
}

impl PostCommitFailLog {
    fn new(inner: Arc<dyn Log>, fail_after_commit: usize, label: &'static str) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fail_after_commit: AtomicUsize::new(fail_after_commit),
            ok_calls: AtomicUsize::new(0),
            fail_before_commit: AtomicUsize::new(0),
            committed_then_errored: AtomicU64::new(0),
            hard_errored: AtomicU64::new(0),
            label,
        })
    }

    fn take(counter: &AtomicUsize) -> bool {
        let mut cur = counter.load(Ordering::SeqCst);
        while cur > 0 {
            match counter.compare_exchange(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => return true,
                Err(a) => cur = a,
            }
        }
        false
    }
}

#[async_trait]
impl Log for PostCommitFailLog {
    async fn append(&self, expected_seq: Option<u64>, body: Bytes) -> Result<u64, AppendError> {
        if Self::take(&self.fail_before_commit) {
            self.hard_errored.fetch_add(1, Ordering::SeqCst);
            return Err(AppendError::Other(anyhow!("injected hard {} outage", self.label)));
        }
        let res = self.inner.append(expected_seq, body).await;
        if res.is_ok() {
            let n = self.ok_calls.fetch_add(1, Ordering::SeqCst);
            if n.is_multiple_of(2) && Self::take(&self.fail_after_commit) {
                self.committed_then_errored.fetch_add(1, Ordering::SeqCst);
                return Err(AppendError::Other(anyhow!("injected post-commit {} drop", self.label)));
            }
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

// =========================================================================
// 1. SqlNode post-commit AppendError::Other on cmd, fx, and snap logs
// =========================================================================

#[test]
fn sql_post_commit_append_errors_dedup_and_fx_recovery_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_task) = start_mock_s2().await;
        let p_prod0 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p_prod1 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p_writer = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p_reader = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;

        for p in [&p_prod0, &p_prod1, &p_writer, &p_reader] {
            p.controls.apply(NetEmProfile { c2s_slice: 256, s2c_slice: 256, ..Default::default() });
        }

        // Wrap producer 0's fx + snap logs and writer's cmd log with post-commit error injectors!
        let writer_cmd = PostCommitFailLog::new(connect_s2(&p_writer.http_endpoint(), "cmd").await, 4, "cmd");
        let writer_logs = Logs {
            cmd: writer_cmd.clone(),
            fx: connect_s2(&p_writer.http_endpoint(), "fx").await,
            snap: connect_s2(&p_writer.http_endpoint(), "snap").await,
        };

        let p0_fx = PostCommitFailLog::new(connect_s2(&p_prod0.http_endpoint(), "fx").await, 3, "fx");
        let p0_snap = PostCommitFailLog::new(connect_s2(&p_prod0.http_endpoint(), "snap").await, 2, "snap");
        let p0_logs = Logs {
            cmd: connect_s2(&p_prod0.http_endpoint(), "cmd").await,
            fx: p0_fx.clone(),
            snap: p0_snap.clone(),
        };

        let p1_logs = Logs {
            cmd: connect_s2(&p_prod1.http_endpoint(), "cmd").await,
            fx: connect_s2(&p_prod1.http_endpoint(), "fx").await,
            snap: connect_s2(&p_prod1.http_endpoint(), "snap").await,
        };
        let reader_logs = Logs {
            cmd: connect_s2(&p_reader.http_endpoint(), "cmd").await,
            fx: connect_s2(&p_reader.http_endpoint(), "fx").await,
            snap: connect_s2(&p_reader.http_endpoint(), "snap").await,
        };

        struct StopSqlOnDrop(Vec<Arc<SqlNode>>);
        impl Drop for StopSqlOnDrop {
            fn drop(&mut self) {
                for n in &self.0 {
                    n.stop();
                }
            }
        }
        let mut guard = StopSqlOnDrop(Vec::new());

        let p0_cfg = SqlConfig { producer: true, snapshot_every: 6, epoch: Duration::from_millis(5), ..Default::default() };
        let p1_cfg = SqlConfig { producer: true, snapshot_every: 0, epoch: Duration::from_millis(5), ..Default::default() };
        let prod0 = SqlNode::start(p0_logs, p0_cfg);
        guard.0.push(prod0.clone());
        let writer = SqlNode::start(
            writer_logs,
            SqlConfig { producer: false, snapshot_every: 0, epoch: Duration::from_millis(2), ..Default::default() },
        );
        guard.0.push(writer.clone());
        let reader = SqlNode::start(
            reader_logs,
            SqlConfig { producer: false, snapshot_every: 0, epoch: Duration::from_millis(2), ..Default::default() },
        );
        guard.0.push(reader.clone());

        // Setup table with prod0 as the sole producer so prod0 deterministically wins the first
        // conditional `fx` append and exercises post-commit `fx` drop recovery on its own (this
        // also triggers the first post-commit `cmd` drop & duplicate batch on `writer_cmd`).
        let setup = writer
            .execute(sql_txn(vec![
                ("CREATE TABLE ctr(id INTEGER PRIMARY KEY, n INTEGER NOT NULL)", vec![]),
                ("INSERT INTO ctr VALUES (1, 0)", vec![]),
            ]))
            .await
            .expect("setup must succeed despite post-commit cmd/fx drops");
        assert!(matches!(setup.outcome, TxnOutcome::Committed { .. }), "setup failed: {:?}", setup.outcome);

        // Now bring up a second competing producer (`prod1`) for the main increment workload.
        let prod1 = SqlNode::start(p1_logs, p1_cfg);
        guard.0.push(prod1.clone());

        // Execute 18 sequential increments through `writer`. Because `writer_cmd` injects 4
        // post-commit drops (so 4 CmdBatches land TWICE on `cmd`!), `_sqlog_writers` MUST
        // deduplicate every retry so `n` increments EXACTLY ONCE per call!
        for i in 1..=18i64 {
            let r = writer
                .execute(sql_txn(vec![
                    ("UPDATE ctr SET n = n + 1 WHERE id = 1", vec![]),
                    ("SELECT n FROM ctr WHERE id = 1", vec![]),
                ]))
                .await
                .unwrap_or_else(|e| panic!("increment {i} failed: {e:#}"));
            assert!(
                matches!(&r.outcome, TxnOutcome::Committed { rows, .. } if rows == &vec![vec![json!(i)]]),
                "increment {i} expected n={i} (exact-once dedup!), got {:?}",
                r.outcome
            );
        }

        // Wait for prod0's async snapshot_loop to exercise the post-commit snap drop injector.
        tokio::time::timeout(Duration::from_secs(10), async {
            while p0_snap.committed_then_errored.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("expected at least 1 post-commit snap chunk drop on prod0");

        // Verify post-commit faults actually fired!
        assert_eq!(writer_cmd.committed_then_errored.load(Ordering::SeqCst), 4, "expected 4 post-commit cmd drops");
        assert!(
            writer.stats.cmd_append_errors.load(Ordering::Relaxed) >= 4,
            "writer should have recorded cmd_append_errors"
        );
        assert!(
            p0_fx.committed_then_errored.load(Ordering::SeqCst) >= 1,
            "expected at least 1 post-commit fx drop on prod0"
        );
        assert!(
            p0_snap.committed_then_errored.load(Ordering::SeqCst) >= 1,
            "expected at least 1 post-commit snap chunk drop on prod0"
        );

        // Now inject 4 consecutive hard failures (>3 retry cap) on `writer_cmd`:
        // `execute()` must fail cleanly with `outcome unknown`, and the next txn must still succeed!
        writer_cmd.fail_before_commit.store(4, Ordering::SeqCst);
        let err = writer
            .execute(sql_txn(vec![("UPDATE ctr SET n = n + 100 WHERE id = 1", vec![])]))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("outcome unknown"), "unexpected err: {err:#}");
        assert_eq!(writer_cmd.hard_errored.load(Ordering::SeqCst), 4);

        // Next txn after retry exhaustion works normally and sees n=19 (the failed +100 never landed).
        let after = writer
            .execute(sql_txn(vec![
                ("UPDATE ctr SET n = n + 1 WHERE id = 1", vec![]),
                ("SELECT n FROM ctr WHERE id = 1", vec![]),
            ]))
            .await
            .expect("txn after retry exhaustion must succeed");
        assert!(matches!(&after.outcome, TxnOutcome::Committed { rows, .. } if rows == &vec![vec![json!(19)]]));

        // Wait for quiescence and also boot a LATE node to verify snapshot restore works cleanly
        // even with orphan duplicate chunks left on `snap` from post-commit snap drops!
        let barrier = exec_sql_barrier(&reader, Duration::from_secs(10)).await;
        let late_logs = Logs {
            cmd: connect_s2(&p_reader.http_endpoint(), "cmd").await,
            fx: connect_s2(&p_reader.http_endpoint(), "fx").await,
            snap: connect_s2(&p_reader.http_endpoint(), "snap").await,
        };
        let late = SqlNode::start(
            late_logs,
            SqlConfig { producer: false, snapshot_every: 0, epoch: Duration::from_millis(2), ..Default::default() },
        );
        guard.0.push(late.clone());
        let all = [prod0.clone(), prod1.clone(), writer.clone(), reader.clone(), late.clone()];
        for n in &all {
            n.wait_cmd(barrier.cmd_seq + 1).await;
            n.wait_fx(barrier.fx_seq + 1).await;
        }
        wait_sql_quiesced(&all, &s2_state, "cmd", "fx", "snap", Duration::from_secs(10)).await;

        let want = prod0.digest();
        for (i, n) in all.iter().enumerate() {
            assert_eq!(n.stats.diverged.load(Ordering::Relaxed), 0, "node {i} diverged");
            assert_eq!(n.digest(), want, "node {i} digest mismatch");
            let val = n.query("SELECT n FROM ctr WHERE id = 1", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(val.rows, vec![vec![json!(19)]], "node {i} wrong counter");
            let ic = n.query("PRAGMA integrity_check", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(ic.rows, vec![vec![json!("ok")]]);
        }

        drop(guard);
        for p in [p_prod0, p_prod1, p_writer, p_reader] {
            p.shutdown();
        }
        s2_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 2. KV Node post-commit AppendError::Other dedup (Conditional + Unconditional)
// =========================================================================

#[test]
fn kv_node_post_commit_append_errors_dedup_conditional_and_unconditional_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, _s2_state, s2_task) = start_mock_s2().await;
        let p_w = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p_r = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        p_w.controls.apply(NetEmProfile { c2s_slice: 128, s2c_slice: 128, ..Default::default() });
        p_r.controls.apply(NetEmProfile { c2s_slice: 128, s2c_slice: 128, ..Default::default() });

        for (mode, stream) in [
            (AppendMode::Conditional, "kv-dedup-cond"),
            (AppendMode::Unconditional, "kv-dedup-uncond"),
        ] {
            let fault_log = PostCommitFailLog::new(connect_s2(&p_w.http_endpoint(), stream).await, 4, "kv");
            let follower_log = connect_s2(&p_r.http_endpoint(), stream).await;

            let cfg = NodeConfig { append: mode, epoch: Duration::from_millis(2), ..Default::default() };
            let writer = Node::start(fault_log.clone(), cfg.clone());
            let follower = Node::start(follower_log, cfg);

            // Seed two accounts.
            let r_a = writer.submit(Proc::Put { key: "a".into(), value: Value::Int(1000) }).await.unwrap();
            let r_b = writer.submit(Proc::Put { key: "b".into(), value: Value::Int(1000) }).await.unwrap();
            assert_eq!(r_a.outcome, Outcome::Committed);
            assert_eq!(r_b.outcome, Outcome::Committed);

            // Run 10 transfers + 5 increments; 4 of the first appends commit AND return Other,
            // forcing retries of the exact same `(writer, batch_no)`!
            for _ in 0..10 {
                let r = writer
                    .submit(Proc::Transfer { from: "a".into(), to: "b".into(), amount: 17 })
                    .await
                    .unwrap();
                assert_eq!(r.outcome, Outcome::Committed);
            }
            for _ in 0..5 {
                let r = writer.submit(Proc::Incr { key: "c".into(), by: 3 }).await.unwrap();
                assert_eq!(r.outcome, Outcome::Committed);
            }

            assert_eq!(fault_log.committed_then_errored.load(Ordering::SeqCst), 4, "{mode:?}: expected 4 post-commit drops");
            assert!(writer.stats.append_errors.load(Ordering::Relaxed) >= 4, "{mode:?}: expected append_errors >= 4");

            // Exhaust retries (>3 consecutive hard failures) -> must return Err("outcome unknown").
            fault_log.fail_before_commit.store(4, Ordering::SeqCst);
            let err = writer.submit(Proc::Incr { key: "c".into(), by: 999 }).await.unwrap_err();
            assert!(format!("{err:#}").contains("outcome unknown"), "{mode:?}: unexpected err {err:#}");

            // Subsequent txn works cleanly.
            let final_r = writer.submit(Proc::Incr { key: "c".into(), by: 1 }).await.unwrap();
            assert_eq!(final_r.outcome, Outcome::Committed);

            let tail = writer.next_seq();
            follower.wait_applied(tail).await;

            for (label, n) in [("writer", &writer), ("follower", &follower)] {
                let (a, b, c, dups, hash) = n.with_state(|s| {
                    (
                        s.kv.get("a").cloned(),
                        s.kv.get("b").cloned(),
                        s.kv.get("c").cloned(),
                        s.duplicates_skipped,
                        s.hash(),
                    )
                });
                assert_eq!(a, Some(Value::Int(1000 - 170)), "{mode:?} {label} wrong a");
                assert_eq!(b, Some(Value::Int(1000 + 170)), "{mode:?} {label} wrong b");
                assert_eq!(c, Some(Value::Int(16)), "{mode:?} {label} wrong c (duplicate applied twice?)");
                assert_eq!(dups, 4, "{mode:?} {label} expected exactly 4 skipped duplicates");
                assert_eq!(hash, writer.with_state(|s| s.hash()), "{mode:?} {label} hash mismatch");
            }
        }

        p_w.shutdown();
        p_r.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 3. sqlog::sql::bench::run in both SQL and JS modes with snapshots under NetEm
// =========================================================================

#[test]
fn sql_bench_runner_sql_and_js_modes_with_snapshots_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, _s2_state, s2_task) = start_mock_s2().await;
        let proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        proxy.controls.apply(NetEmProfile { c2s_slice: 512, s2c_slice: 512, ..Default::default() });
        let base = format!("{}/v1", proxy.http_endpoint());

        // Mode 1: Pure SQL transfers with 2 producers + 1 writer + 1 reader + snapshots every 8 cmds.
        let b1 = base.clone();
        let ok_sql = sql_bench::run(
            move || {
                let b = b1.clone();
                async move {
                    Ok(Logs {
                        cmd: Arc::new(S2Log::connect_base(&b, "bench-sql-cmd", "tok", true).await?),
                        fx: Arc::new(S2Log::connect_base(&b, "bench-sql-fx", "tok", true).await?),
                        snap: Arc::new(S2Log::connect_base(&b, "bench-sql-snap", "tok", true).await?),
                    })
                }
            },
            SqlBenchConfig {
                writers: 1,
                producers: 2,
                readers: 1,
                clients: 6,
                accounts: 20,
                duration: Duration::from_millis(800),
                js: false,
                node: SqlConfig { snapshot_every: 8, epoch: Duration::from_millis(5), ..Default::default() },
            },
        )
        .await
        .expect("sql bench SQL mode errored");
        assert!(ok_sql, "sql::bench::run (SQL mode) failed audit");

        // Mode 2: JS transfers with writers=0 (clients submit directly to producers) + snapshots.
        let b2 = base.clone();
        let ok_js = sql_bench::run(
            move || {
                let b = b2.clone();
                async move {
                    Ok(Logs {
                        cmd: Arc::new(S2Log::connect_base(&b, "bench-js-cmd", "tok", true).await?),
                        fx: Arc::new(S2Log::connect_base(&b, "bench-js-fx", "tok", true).await?),
                        snap: Arc::new(S2Log::connect_base(&b, "bench-js-snap", "tok", true).await?),
                    })
                }
            },
            SqlBenchConfig {
                writers: 0,
                producers: 2,
                readers: 1,
                clients: 6,
                accounts: 20,
                duration: Duration::from_millis(800),
                js: true,
                node: SqlConfig { snapshot_every: 8, epoch: Duration::from_millis(5), ..Default::default() },
            },
        )
        .await
        .expect("sql bench JS mode errored");
        assert!(ok_js, "sql::bench::run (JS mode) failed audit");

        proxy.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 4. sqlog::bench::run (KV benchmark) in Conditional and Unconditional modes
// =========================================================================

#[test]
fn kv_bench_runner_conditional_and_unconditional_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, _s2_state, s2_task) = start_mock_s2().await;
        let proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        proxy.controls.apply(NetEmProfile { c2s_slice: 256, s2c_slice: 256, ..Default::default() });
        let base = format!("{}/v1", proxy.http_endpoint());

        for (mode, stream) in [
            (AppendMode::Conditional, "kv-bench-cond"),
            (AppendMode::Unconditional, "kv-bench-uncond"),
        ] {
            let b = base.clone();
            let s = stream.to_string();
            let ok = kv_bench::run(
                move || {
                    let (b, s) = (b.clone(), s.clone());
                    async move { Ok(Arc::new(S2Log::connect_base(&b, &s, "tok", true).await?) as Arc<dyn Log>) }
                },
                KvBenchConfig {
                    writers: 2,
                    replicas: 1,
                    clients: 8,
                    accounts: 20,
                    duration: Duration::from_millis(700),
                    node: NodeConfig { append: mode, epoch: Duration::from_millis(5), ..Default::default() },
                },
            )
            .await
            .unwrap_or_else(|e| panic!("kv bench {mode:?} errored: {e:#}"));
            assert!(ok, "kv bench {mode:?} failed audit");
        }

        proxy.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 5. Concurrent `query()` hammering during continuous `restore()` + `SqlNode::stop()`
// =========================================================================

#[test]
fn sql_stop_unblocks_waiters_and_concurrent_queries_during_restore_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_task) = start_mock_s2().await;
        let p_prod = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p_lag = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p_stop = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;

        let prod = SqlNode::start(
            Logs {
                cmd: connect_s2(&p_prod.http_endpoint(), "cmd").await,
                fx: connect_s2(&p_prod.http_endpoint(), "fx").await,
                snap: connect_s2(&p_prod.http_endpoint(), "snap").await,
            },
            SqlConfig { producer: true, snapshot_every: 4, epoch: Duration::from_millis(2), ..Default::default() },
        );
        let lag = SqlNode::start(
            Logs {
                cmd: connect_s2(&p_lag.http_endpoint(), "cmd").await,
                fx: connect_s2(&p_lag.http_endpoint(), "fx").await,
                snap: connect_s2(&p_lag.http_endpoint(), "snap").await,
            },
            SqlConfig { producer: false, snapshot_every: 0, epoch: Duration::from_millis(2), ..Default::default() },
        );

        // Create table + seed row, ensure lag sees it before partitioning lag.
        let init = prod
            .execute(sql_txn(vec![
                ("CREATE TABLE seq(id INTEGER PRIMARY KEY, n INTEGER NOT NULL, pad TEXT NOT NULL)", vec![]),
                ("INSERT INTO seq VALUES (1, 0, 'seed')", vec![]),
            ]))
            .await
            .unwrap();
        assert!(matches!(init.outcome, TxnOutcome::Committed { .. }));
        lag.wait_cmd(init.cmd_seq + 1).await;

        // Spawn 6 concurrent reader tasks hammering `lag.query(...)` continuously while `lag`
        // alternates between partitioned and healed (forcing multiple `restore()` jumps while
        // read-only VFS snapshots are pinned and read concurrently!).
        let stop_readers = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let queries_done = Arc::new(AtomicU64::new(0));
        let mut reader_tasks = Vec::new();
        for _ in 0..6 {
            let lag = lag.clone();
            let stop = stop_readers.clone();
            let count = queries_done.clone();
            reader_tasks.push(tokio::spawn(async move {
                let mut prev = 0i64;
                while !stop.load(Ordering::Relaxed) {
                    let r = lag.query("SELECT n FROM seq WHERE id = 1", &[], 0).await.expect("query failed during restore");
                    let n = r.rows[0][0].as_i64().unwrap();
                    assert!(n >= prev, "monotonicity violated on lagging reader: {n} < {prev}");
                    prev = n;
                    let ic = lag.query("PRAGMA integrity_check", &[], 0).await.expect("integrity_check failed during restore");
                    assert_eq!(ic.rows, vec![vec![json!("ok")]]);
                    count.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }

        // Partition `lag`, advance producer across multiple snapshot+trim cycles, then heal `lag`
        // (triggering `restore()` under active concurrent query traffic!). Repeat 2 rounds!
        let mut expected_n = 0i64;
        for round in 0..2 {
            p_lag.controls.partition();
            let lag_fx = lag.progress().fx_next;
            let mut batch_done = 0;
            while s2_state.trim_point("fx") <= lag_fx && batch_done < 40 {
                expected_n += 1;
                let pad = format!("r{round}-n{expected_n}-{}", "x".repeat(2048));
                let r = prod
                    .execute(sql_txn(vec![("UPDATE seq SET n = ?1, pad = ?2 WHERE id = 1", vec![json!(expected_n), json!(pad)])]))
                    .await
                    .unwrap();
                assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));
                batch_done += 1;
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            assert!(
                s2_state.trim_point("fx") > lag_fx,
                "round {round}: fx trim point ({}) did not advance past lag fx_next ({lag_fx})",
                s2_state.trim_point("fx")
            );

            // Heal `lag` -> forces `restore()` while 6 reader tasks hammer `lag.query()`!
            p_lag.controls.heal();
            let b = exec_sql_barrier(&prod, Duration::from_secs(10)).await;
            tokio::time::timeout(Duration::from_secs(10), lag.wait_cmd(b.cmd_seq + 1))
                .await
                .expect("lag did not restore and catch up");
        }

        stop_readers.store(true, Ordering::Relaxed);
        for h in reader_tasks {
            h.await.expect("reader task panicked");
        }
        assert!(queries_done.load(Ordering::Relaxed) >= 20, "expected active concurrent queries during restore");
        assert!(lag.stats.restores.load(Ordering::Relaxed) >= 2, "expected >=2 restores on lag node, got {}", lag.stats.restores.load(Ordering::Relaxed));

        wait_sql_quiesced(&[prod.clone(), lag.clone()], &s2_state, "cmd", "fx", "snap", Duration::from_secs(10)).await;
        assert_eq!(prod.digest(), lag.digest());
        let got = lag.query("SELECT n FROM seq WHERE id = 1", &[], 0).await.unwrap();
        assert_eq!(got.rows, vec![vec![json!(expected_n)]]);

        // Now verify `SqlNode::stop()` unblocks in-flight `execute()` cleanly and rejects post-stop calls!
        let doomed = SqlNode::start(
            Logs {
                cmd: connect_s2(&p_stop.http_endpoint(), "cmd").await,
                fx: connect_s2(&p_stop.http_endpoint(), "fx").await,
                snap: connect_s2(&p_stop.http_endpoint(), "snap").await,
            },
            SqlConfig { producer: false, snapshot_every: 0, epoch: Duration::from_millis(50), ..Default::default() },
        );
        p_stop.controls.partition();
        let inflight = {
            let doomed = doomed.clone();
            tokio::spawn(async move {
                doomed.execute(sql_txn(vec![("SELECT 1", vec![])])).await
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        doomed.stop();
        let res = tokio::time::timeout(Duration::from_secs(3), inflight)
            .await
            .expect("in-flight execute hung after SqlNode::stop()")
            .unwrap();
        assert!(res.is_err(), "in-flight execute should error after stop()");

        // Submitting after stop() must fail immediately with "node stopped".
        let post = tokio::time::timeout(Duration::from_secs(2), doomed.submit(sql_txn(vec![("SELECT 1", vec![])])))
            .await
            .expect("post-stop submit hung");
        assert!(post.is_err(), "post-stop submit should fail");

        prod.stop();
        lag.stop();
        p_prod.shutdown();
        p_lag.shutdown();
        p_stop.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}
