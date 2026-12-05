mod common;

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use hegel::generators as gs;
use serde_json::json;
use sqlog::log::Log;
use sqlog::s2::S2Log;
use sqlog::sim::log::Bug;
use sqlog::sim::run::{Options, run_seed};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};

use common::{MockS2State, NetEmControls, NetEmProfile, NetEmProxy, local_rt, start_mock_s2};

fn sql_txn(stmts: Vec<(&str, Vec<serde_json::Value>)>) -> SqlTxn {
    SqlTxn {
        stmts: stmts.into_iter().map(|(sql, params)| Stmt { sql: sql.into(), params }).collect(),
        ..Default::default()
    }
}

async fn connect_s2(endpoint: &str, stream: &str) -> Arc<dyn Log> {
    let base = format!("{endpoint}/v1");
    Arc::new(S2Log::connect_base(&base, stream, "tok", false).await.expect("connect mock s2"))
}

async fn make_s2_logs(endpoint: &str, cmd: &str, fx: &str, snap: &str) -> Logs {
    Logs {
        cmd: connect_s2(endpoint, cmd).await,
        fx: connect_s2(endpoint, fx).await,
        snap: connect_s2(endpoint, snap).await,
    }
}

/// Deterministic, incompressible pseudo-random hex string of `len` bytes.
fn pseudo_random_text(seed: u64, len: usize) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA076_1D64_78BD_642F;
    let mut out = String::with_capacity(len);
    for _ in 0..len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push(HEX[(x & 0xf) as usize] as char);
    }
    out
}

async fn exec_retry(node: &SqlNode, txn: SqlTxn) -> sqlog::sql::node::TxnResult {
    for attempt in 0..10 {
        match tokio::time::timeout(Duration::from_secs(20), node.execute(txn.clone())).await {
            Ok(Ok(r)) => return r,
            Ok(Err(_)) | Err(_) if attempt < 9 => {
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
            Ok(Err(e)) => panic!("execute failed after retries: {e:#}"),
            Err(_) => panic!("execute timed out after retries"),
        }
    }
    unreachable!()
}

/// Runs a barrier transaction and waits until every node has reached the tail and all three
/// streams (`cmd`, `fx`, `snap`) have quiesced (since async snapshot announcements and `cmd`
/// trim records update `_sqlog_meta.cmd_next` and advance `fx_next` after the barrier).
async fn converge_all(nodes: &[&Arc<SqlNode>], driver: &SqlNode, barrier_sql: &str, s2: &MockS2State) {
    let barrier = exec_retry(driver, sql_txn(vec![(barrier_sql, vec![])])).await;
    assert!(matches!(barrier.outcome, TxnOutcome::Committed { .. }), "barrier must commit: {:?}", barrier.outcome);
    let target_cmd = barrier.cmd_seq + 1;
    let target_fx = barrier.fx_seq + 1;
    for n in nodes {
        tokio::time::timeout(Duration::from_secs(20), n.wait_cmd(target_cmd))
            .await
            .expect("node converged to barrier cmd_seq");
        tokio::time::timeout(Duration::from_secs(20), n.wait_fx(target_fx))
            .await
            .expect("node converged to barrier fx_seq");
    }
    let at_tail = |n: &Arc<SqlNode>| {
        let p = n.progress();
        !n.is_snapshotting() && p.cmd_next == s2.len("cmd") && p.fx_next == s2.len("fx")
    };
    let state = || {
        (
            s2.len("cmd"),
            s2.len("fx"),
            s2.len("snap"),
            s2.trim_point("cmd"),
            s2.trim_point("fx"),
            s2.trim_point("snap"),
        )
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        if !nodes.iter().all(|n| at_tail(n)) {
            tokio::time::sleep(Duration::from_millis(25)).await;
            continue;
        }
        let before = state();
        tokio::time::sleep(Duration::from_millis(150)).await;
        if before == state() && nodes.iter().all(|n| at_tail(n)) {
            return;
        }
    }
    let prog: Vec<_> = nodes.iter().map(|n| (n.progress(), n.is_snapshotting())).collect();
    panic!(
        "nodes did not reach quiescent tail: progress={prog:?}, streams=(cmd:{}, fx:{}, snap:{})",
        s2.len("cmd"),
        s2.len("fx"),
        s2.len("snap")
    );
}

/// Multi-chunk snapshots (> SNAPSHOT_CHUNK_PAGES = 200 pages), trimming of cmd/fx/snap logs,
/// producer partition past trim -> restore -> sole surviving producer takeover, plus fresh
/// producer and reader joins after trim, all over S2Log + NetEmProxy.
#[test]
fn sql_multi_chunk_snapshots_concurrent_trim_and_producer_restore_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_task) = start_mock_s2().await;
        let p0 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p1 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p2 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p_fresh = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;

        let prod_cfg = SqlConfig {
            producer: true,
            snapshot_every: 4,
            effect_target_bytes: 256 * 1024,
            epoch: Duration::from_millis(5),
            ..Default::default()
        };
        let n0 = SqlNode::start(make_s2_logs(&p0.http_endpoint(), "cmd", "fx", "snap").await, prod_cfg.clone());
        let n1 = SqlNode::start(make_s2_logs(&p1.http_endpoint(), "cmd", "fx", "snap").await, prod_cfg.clone());
        let n2 = SqlNode::start(make_s2_logs(&p2.http_endpoint(), "cmd", "fx", "snap").await, prod_cfg.clone());

        // Phase 1: create schema and grow DB well beyond 200 pages (800 KB) so every snapshot
        // spans multiple chunks on `snap_log`.
        let r = exec_retry(
            &n0,
            sql_txn(vec![
                ("CREATE TABLE blobs(id INTEGER PRIMARY KEY, body TEXT NOT NULL)", vec![]),
                ("CREATE TABLE meta(k TEXT PRIMARY KEY, v INTEGER NOT NULL)", vec![]),
                ("INSERT INTO meta VALUES ('barrier', 0)", vec![]),
            ]),
        )
        .await;
        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));

        // 14 inserts * 72 KB = ~1.0 MB of incompressible text (~260+ SQLite pages > 200 pages/chunk).
        for i in 1..=14u64 {
            let body = pseudo_random_text(i, 72 * 1024);
            let res = exec_retry(
                if i % 2 == 0 { &n0 } else { &n1 },
                sql_txn(vec![("INSERT INTO blobs VALUES (?1, ?2)", vec![json!(i), json!(body)])]),
            )
            .await;
            assert!(matches!(res.outcome, TxnOutcome::Committed { .. }), "blob insert {i} failed: {:?}", res.outcome);
        }

        // Wait for n2 to see the initial blobs before partitioning it.
        converge_all(&[&n0, &n1, &n2], &n0, "UPDATE meta SET v = v + 1 WHERE k = 'barrier'", &s2_state).await;
        let n2_pre_partition_fx = n2.progress().fx_next;

        // Phase 2: Partition producer n2, impair p0 and p1, and advance past multiple snapshots
        // until cmd, fx, AND snap logs are all trimmed beyond n2's position.
        // Note: 16 KB slices with 3-5 ms delay still split each 800 KB snapshot chunk across 50+
        // TCP writes without stalling a single chunk past the test timeout.
        p2.controls.partition();
        p0.controls.apply(NetEmProfile { c2s_delay_ms: 3, s2c_delay_ms: 4, c2s_slice: 16 * 1024, s2c_slice: 16 * 1024, ..Default::default() });
        p1.controls.apply(NetEmProfile { c2s_delay_ms: 5, s2c_delay_ms: 3, s2c_slice: 16 * 1024, ..Default::default() });

        for i in 15..=34u64 {
            let body = pseudo_random_text(i, 4 * 1024);
            let target = if i % 2 == 0 { &n0 } else { &n1 };
            let res = exec_retry(
                target,
                sql_txn(vec![("INSERT INTO blobs VALUES (?1, ?2)", vec![json!(i), json!(body)])]),
            )
            .await;
            assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
        }

        // Wait for async snapshot + trim tasks to trim all three streams past n2's old fx_next.
        let trim_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let fx_trim = s2_state.trim_point("fx");
            let cmd_trim = s2_state.trim_point("cmd");
            let snap_trim = s2_state.trim_point("snap");
            if fx_trim > n2_pre_partition_fx && cmd_trim > 0 && snap_trim > 0 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < trim_deadline,
                "expected all 3 streams trimmed past n2 (old_fx={n2_pre_partition_fx}): fx={fx_trim}, cmd={cmd_trim}, snap={snap_trim}, snap_len={}",
                s2_state.len("snap")
            );
            // Trigger one more write if needed to cross a snapshot boundary.
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Multiple multi-chunk snapshots must have been written to `snap`.
        assert!(
            s2_state.len("snap") >= 4,
            "expected multi-chunk snapshots on snap stream, got len={}",
            s2_state.len("snap")
        );

        // Phase 3: Crash n1, join a brand-new producer and a brand-new reader from trimmed logs.
        n1.stop();
        assert_eq!(n1.stats.diverged.load(Relaxed), 0, "n1 diverged");

        let n_new_prod = SqlNode::start(
            make_s2_logs(&p_fresh.http_endpoint(), "cmd", "fx", "snap").await,
            SqlConfig { producer: true, snapshot_every: 4, ..Default::default() },
        );
        let n_new_read = SqlNode::start(
            make_s2_logs(&p_fresh.http_endpoint(), "cmd", "fx", "snap").await,
            SqlConfig { producer: false, snapshot_every: 0, ..Default::default() },
        );

        // Phase 4: Heal p0 and p2. Wait for n2, n_new_prod, and n_new_read to restore & catch up.
        p0.controls.heal();
        p2.controls.heal();
        converge_all(&[&n0, &n2, &n_new_prod, &n_new_read], &n0, "UPDATE meta SET v = v + 1 WHERE k = 'barrier'", &s2_state).await;

        assert!(n2.stats.restores.load(Relaxed) > 0, "partitioned producer n2 should have restored");
        assert!(n_new_prod.stats.restores.load(Relaxed) > 0, "fresh producer should have restored");
        assert!(n_new_read.stats.restores.load(Relaxed) > 0, "fresh reader should have restored");

        // Phase 5: Stop n0 and n_new_prod so the RESTORED producer n2 is the SOLE producer,
        // and prove it can continue executing and producing effects cleanly!
        let n0_div = n0.stats.diverged.load(Relaxed);
        let n_new_prod_div = n_new_prod.stats.diverged.load(Relaxed);
        n0.stop();
        n_new_prod.stop();
        assert_eq!(n0_div, 0);
        assert_eq!(n_new_prod_div, 0);

        for i in 35..=40u64 {
            let body = pseudo_random_text(i, 4 * 1024);
            // Submit through both the reader and the restored producer.
            let target = if i % 2 == 0 { &n_new_read } else { &n2 };
            let res = exec_retry(
                target,
                sql_txn(vec![("INSERT INTO blobs VALUES (?1, ?2)", vec![json!(i), json!(body)])]),
            )
            .await;
            assert!(matches!(res.outcome, TxnOutcome::Committed { .. }), "post-restore write {i} failed: {:?}", res.outcome);
        }

        // Join one more fresh reader after n2 produced post-restore effects & snapshots.
        let n_final_read = SqlNode::start(
            make_s2_logs(&p_fresh.http_endpoint(), "cmd", "fx", "snap").await,
            SqlConfig { producer: false, snapshot_every: 0, ..Default::default() },
        );
        converge_all(&[&n2, &n_new_read, &n_final_read], &n2, "UPDATE meta SET v = v + 1 WHERE k = 'barrier'", &s2_state).await;
        assert!(n_final_read.stats.restores.load(Relaxed) > 0, "final reader should have restored");

        // Verify byte-identical digests, integrity_check, and exact row contents across all live nodes.
        let live = [&n2, &n_new_read, &n_final_read];
        let expected_digest = n2.digest();
        for (idx, n) in live.iter().enumerate() {
            assert_eq!(n.stats.diverged.load(Relaxed), 0, "node {idx} diverged");
            if n.digest() != expected_digest {
                let mut diag = String::new();
                for (j, m) in live.iter().enumerate() {
                    let meta = m.query("SELECT k, v FROM meta", &[], 0).await.ok().map(|q| q.rows);
                    let cnt = m.query("SELECT COUNT(*), SUM(LENGTH(body)) FROM blobs", &[], 0).await.ok().map(|q| q.rows);
                    let pc = m.query("PRAGMA page_count", &[], 0).await.ok().map(|q| q.rows);
                    let ic = m.query("PRAGMA integrity_check", &[], 0).await.ok().map(|q| q.rows);
                    diag.push_str(&format!(
                        "\n  node[{j}]: progress={:?} restores={} digest={} meta={:?} blobs={:?} pages={:?} ic={:?}",
                        m.progress(),
                        m.stats.restores.load(Relaxed),
                        m.digest(),
                        meta,
                        cnt,
                        pc,
                        ic,
                    ));
                }
                panic!(
                    "node {idx} digest mismatch after multi-chunk restore: streams=(cmd:{}, fx:{}, snap:{}), trims=(cmd:{}, fx:{}, snap:{}){diag}",
                    s2_state.len("cmd"),
                    s2_state.len("fx"),
                    s2_state.len("snap"),
                    s2_state.trim_point("cmd"),
                    s2_state.trim_point("fx"),
                    s2_state.trim_point("snap"),
                );
            }
            let ic = n.query("PRAGMA integrity_check", &[], 0).await.unwrap();
            assert_eq!(ic.rows, vec![vec![json!("ok")]], "integrity_check failed on node {idx}");
            let count = n.query("SELECT COUNT(*), SUM(LENGTH(body)) FROM blobs", &[], 0).await.unwrap();
            let expected_len = 14 * 72 * 1024 + 26 * 4 * 1024;
            assert_eq!(count.rows, vec![vec![json!(40), json!(expected_len)]], "row count/len mismatch on node {idx}");
            let page_count = n.query("PRAGMA page_count", &[], 0).await.unwrap();
            let pages = page_count.rows[0][0].as_i64().unwrap();
            assert!(pages > 200, "DB must exceed SNAPSHOT_CHUNK_PAGES (200), got {pages}");
        }

        for n in live {
            n.stop();
        }
        p0.shutdown();
        p1.shutdown();
        p2.shutdown();
        p_fresh.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

/// Partitioning a node's effect-log path while it has in-flight `submit()` waiters until
/// `fx_log` trims past it must:
/// 1. Drop pre-snapshot waiters (already covered by the restored snapshot) so they never hang.
/// 2. Preserve post-snapshot waiters (submitted after the snapshot, not yet executed) across
///    `restore()` so they still resolve cleanly with `TxnOutcome::Committed` once applied.
/// 3. Immediately resume normal reads & writes afterwards.
#[test]
fn sql_restore_unblocks_in_flight_waiters_and_recovers() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_task) = start_mock_s2().await;
        let p_prod = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p_victim_cmd = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p_victim_fx = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;

        let prod = SqlNode::start(
            make_s2_logs(&p_prod.http_endpoint(), "cmd", "fx", "snap").await,
            SqlConfig { producer: true, snapshot_every: 3, ..Default::default() },
        );
        let victim_logs = Logs {
            cmd: connect_s2(&p_victim_cmd.http_endpoint(), "cmd").await,
            fx: connect_s2(&p_victim_fx.http_endpoint(), "fx").await,
            snap: connect_s2(&p_victim_fx.http_endpoint(), "snap").await,
        };
        let victim = SqlNode::start(victim_logs, SqlConfig { producer: false, snapshot_every: 0, ..Default::default() });

        let r = exec_retry(
            &prod,
            sql_txn(vec![("CREATE TABLE t(id INTEGER PRIMARY KEY, who TEXT NOT NULL)", vec![])]),
        )
        .await;
        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));
        victim.wait_fx(r.fx_seq + 1).await;
        let victim_old_fx = victim.progress().fx_next;

        // Partition victim's fx/snap channel while keeping its cmd channel open.
        p_victim_fx.controls.partition();

        // Victim submits a pre-snapshot transaction: durable on cmd_log with waiter batch 1,
        // but victim cannot read its effect yet.
        let (victim_cmd_seq, victim_rx_pre) = victim
            .submit(sql_txn(vec![("INSERT INTO t VALUES (100, 'victim-in-flight')", vec![])]))
            .await
            .expect("victim pre-snapshot cmd append succeeds");

        // Producer processes victim's txn plus enough additional txns to take 2+ snapshots and
        // trim `fx` strictly past `victim_old_fx`.
        prod.wait_cmd(victim_cmd_seq + 1).await;
        for i in 1..=12i64 {
            let res = exec_retry(&prod, sql_txn(vec![("INSERT INTO t VALUES (?1, 'prod')", vec![json!(i)])])).await;
            assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while s2_state.trim_point("fx") <= victim_old_fx {
            assert!(
                tokio::time::Instant::now() < deadline,
                "fx trim_point {} did not exceed victim_old_fx {victim_old_fx}",
                s2_state.trim_point("fx")
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Now pause `prod` and submit a SECOND transaction on `victim` (batch 2) BEFORE healing
        // `victim`'s fx/snap channel. Because `prod` is partitioned, this batch is NOT in any
        // snapshot yet when `victim` restores.
        p_prod.controls.partition();
        let (post_cmd_seq, mut victim_rx_post) = victim
            .submit(sql_txn(vec![("INSERT INTO t VALUES (150, 'victim-post-snapshot')", vec![])]))
            .await
            .expect("victim post-snapshot cmd append succeeds");

        // Heal victim's fx/snap channel while `prod` is still partitioned: `restore()` fires.
        // Batch 1 (pre-snapshot) MUST be dropped; batch 2 (post-snapshot) MUST be preserved.
        p_victim_fx.controls.heal();
        let pre_res = tokio::time::timeout(Duration::from_secs(10), victim_rx_pre)
            .await
            .expect("restore() must unblock pre-snapshot waiter without hanging");
        assert!(pre_res.is_err(), "expected dropped pre-snapshot waiter after restore, got {pre_res:?}");
        assert!(victim.stats.restores.load(Relaxed) > 0, "victim should have restored");
        assert!(
            matches!(victim_rx_post.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)),
            "post-snapshot waiter must be preserved across restore()"
        );

        // Heal `prod`: it executes batch 2, emits its effect, and `victim_rx_post` MUST resolve!
        p_prod.controls.heal();
        let (post_fx_seq, post_outcome) = tokio::time::timeout(Duration::from_secs(10), victim_rx_post)
            .await
            .expect("post-snapshot waiter must resolve after prod heals")
            .expect("post-snapshot waiter must not lose outcome across restore()");
        assert!(post_fx_seq > victim_old_fx, "post-snapshot fx_seq {post_fx_seq} should exceed {victim_old_fx}");
        assert!(matches!(post_outcome, TxnOutcome::Committed { .. }), "post-snapshot txn failed: {post_outcome:?}");

        // Both pre-snapshot and post-snapshot rows are visible on victim.
        let rows = victim
            .query("SELECT id, who FROM t WHERE id IN (100, 150) ORDER BY id", &[], post_cmd_seq + 1)
            .await
            .unwrap();
        assert_eq!(rows.rows, vec![vec![json!(100), json!("victim-in-flight")], vec![json!(150), json!("victim-post-snapshot")]]);

        // Subsequent writes submitted through victim must also succeed end-to-end.
        let after = exec_retry(&victim, sql_txn(vec![("INSERT INTO t VALUES (200, 'after-restore')", vec![])])).await;
        assert!(matches!(after.outcome, TxnOutcome::Committed { .. }));
        converge_all(&[&prod, &victim], &prod, "INSERT INTO t VALUES (201, 'barrier')", &s2_state).await;
        assert_eq!(prod.digest(), victim.digest());

        prod.stop();
        victim.stop();
        p_prod.shutdown();
        p_victim_cmd.shutdown();
        p_victim_fx.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

/// Heavy insert -> snapshot -> bulk delete (freelist pages) -> rollback aborts -> re-insert
/// (free-page reuse & XOR delta chains) -> fresh restore under NetEm slicing/delays/resets.
#[test]
fn sql_delete_free_page_reuse_and_delta_chain_across_snapshots_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_task) = start_mock_s2().await;
        let p0 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p1 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p2 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;

        let cfg = SqlConfig {
            producer: true,
            snapshot_every: 5,
            effect_target_bytes: 128 * 1024,
            epoch: Duration::from_millis(5),
            ..Default::default()
        };
        let n0 = SqlNode::start(make_s2_logs(&p0.http_endpoint(), "cmd", "fx", "snap").await, cfg.clone());
        let n1 = SqlNode::start(make_s2_logs(&p1.http_endpoint(), "cmd", "fx", "snap").await, cfg);

        let r = exec_retry(
            &n0,
            sql_txn(vec![
                ("CREATE TABLE items(id INTEGER PRIMARY KEY, tag TEXT NOT NULL, payload TEXT NOT NULL)", vec![]),
                ("CREATE TABLE guard(x INTEGER PRIMARY KEY)", vec![]),
                ("INSERT INTO guard VALUES (1)", vec![]),
            ]),
        )
        .await;
        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));

        p0.controls.apply(NetEmProfile { c2s_delay_ms: 4, s2c_delay_ms: 6, s2c_slice: 512, ..Default::default() });
        p1.controls.apply(NetEmProfile { c2s_delay_ms: 8, s2c_delay_ms: 4, c2s_slice: 512, ..Default::default() });

        // Phase 1: Insert 50 rows * 8 KB (~400 KB, ~110 pages).
        for i in 1..=50u64 {
            let payload = pseudo_random_text(i * 17, 8 * 1024);
            let res = exec_retry(
                if i % 2 == 0 { &n0 } else { &n1 },
                sql_txn(vec![("INSERT INTO items VALUES (?1, 'v1', ?2)", vec![json!(i), json!(payload)])]),
            )
            .await;
            assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
            if i == 25 {
                p1.controls.kill_all();
            }
        }

        // Phase 2: Delete 40 rows (builds SQLite freelist) + run a failing transaction that dirties
        // pages then hits a UNIQUE constraint rollback.
        let del = exec_retry(&n0, sql_txn(vec![("DELETE FROM items WHERE id <= 40", vec![])])).await;
        assert!(matches!(del.outcome, TxnOutcome::Committed { .. }));

        let abort_payload = pseudo_random_text(9999, 16 * 1024);
        let aborted = exec_retry(
            &n1,
            sql_txn(vec![
                ("INSERT INTO items VALUES (999, 'aborted', ?1)", vec![json!(abort_payload)]),
                ("INSERT INTO guard VALUES (1)", vec![]), // violates PRIMARY KEY -> full rollback
            ]),
        )
        .await;
        assert!(matches!(aborted.outcome, TxnOutcome::Aborted { .. }), "expected abort, got {:?}", aborted.outcome);

        // Phase 3: Re-insert & update rows to reuse freed pages and generate XOR deltas.
        p0.controls.kill_all();
        for i in 1..=35u64 {
            let payload = pseudo_random_text(1000 + i * 31, 8 * 1024);
            let res = exec_retry(
                if i % 2 == 0 { &n1 } else { &n0 },
                sql_txn(vec![("INSERT INTO items VALUES (?1, 'v2', ?2)", vec![json!(i), json!(payload)])]),
            )
            .await;
            assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
        }
        // In-place updates over existing pages (strong XOR delta exercise).
        for i in 41..=50u64 {
            let res = exec_retry(
                &n0,
                sql_txn(vec![("UPDATE items SET tag = 'v2-upd' WHERE id = ?1", vec![json!(i)])]),
            )
            .await;
            assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
        }

        p0.controls.heal();
        p1.controls.heal();

        // Join a fresh reader after snapshots & trims.
        let n2 = SqlNode::start(
            make_s2_logs(&p2.http_endpoint(), "cmd", "fx", "snap").await,
            SqlConfig { producer: false, snapshot_every: 0, ..Default::default() },
        );
        converge_all(&[&n0, &n1, &n2], &n0, "INSERT OR REPLACE INTO guard VALUES (2)", &s2_state).await;

        let total_xor = n0.stats.effect_xor_pages.load(Relaxed) + n1.stats.effect_xor_pages.load(Relaxed);
        assert!(total_xor > 0, "expected XOR page deltas to be exercised");

        let d0 = n0.digest();
        assert_eq!(n1.digest(), d0, "n1 digest mismatch");
        assert_eq!(n2.digest(), d0, "fresh reader n2 digest mismatch");
        assert_eq!(n0.stats.diverged.load(Relaxed), 0);
        assert_eq!(n1.stats.diverged.load(Relaxed), 0);

        for n in [&n0, &n1, &n2] {
            let ic = n.query("PRAGMA integrity_check", &[], 0).await.unwrap();
            assert_eq!(ic.rows, vec![vec![json!("ok")]]);
            let summary = n
                .query("SELECT tag, COUNT(*) FROM items GROUP BY tag ORDER BY tag", &[], 0)
                .await
                .unwrap();
            assert_eq!(summary.rows, vec![vec![json!("v2"), json!(35)], vec![json!("v2-upd"), json!(10)]]);
            let aborted_check = n.query("SELECT COUNT(*) FROM items WHERE id = 999", &[], 0).await.unwrap();
            assert_eq!(aborted_check.rows, vec![vec![json!(0)]]);
        }

        n0.stop();
        n1.stop();
        n2.stop();
        p0.shutdown();
        p1.shutdown();
        p2.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

/// Property-test the deterministic simulator (`sqlog::sim::run::run_seed`) via Hegel:
/// every drawn seed/mode with `Bug::None` must pass all invariants with zero failures AND
/// produce bit-for-bit identical trace hashes across two independent runs.
#[hegel::test(test_cases = 6, suppress_health_check = [hegel::HealthCheck::TooSlow])]
fn sim_runner_hegel_determinism_and_invariants(tc: hegel::TestCase) {
    let seed = tc.draw(gs::integers::<u64>());
    let hostile = tc.draw(gs::booleans());
    let opts = Options { secs: 6, bug: Bug::None, hostile };

    let (r1, h1) = run_seed(seed, &opts);
    assert!(
        r1.failures.is_empty(),
        "sim seed={seed} hostile={hostile} failed: {:?}",
        r1.failures
    );
    assert!(r1.committed > 0, "sim seed={seed} committed 0 txns");

    let (r2, h2) = run_seed(seed, &opts);
    assert!(r2.failures.is_empty(), "second run of seed={seed} failed: {:?}", r2.failures);
    assert_eq!(r1.trace, r2.trace, "sim seed={seed} hostile={hostile} is non-deterministic");
    assert_eq!(h1.len(), h2.len(), "history length differed across deterministic runs");
}

/// Verifies that the simulator's invariants actually catch both injected log-store bugs
/// (`Bug::IgnoreExpected` and `Bug::ForgetAcked`).
#[test]
fn sim_runner_detects_injected_log_bugs() {
    for (bug, secs, max_seed) in [(Bug::IgnoreExpected, 12, 8u64), (Bug::ForgetAcked, 45, 20u64)] {
        let mut caught = false;
        for seed in 1..=max_seed {
            let (report, _) = run_seed(seed, &Options { secs, bug, hostile: false });
            if !report.failures.is_empty() {
                caught = true;
                break;
            }
        }
        assert!(caught, "simulator failed to detect injected bug {bug:?} across seeds 1..={max_seed}");
    }
}
