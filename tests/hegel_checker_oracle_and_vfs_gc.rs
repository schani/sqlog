//! Wave 6 Suite 12: Differential Hegel oracle for `sim::checker`, multi-pin `PageStore` VFS GC
//! & restore shrink/regrow properties, late-joining & partitioned SQL producer takeover after
//! log trim over NetEm, and comprehensive SQL authorizer + QuickJS isolation testing over NetEm.

mod common;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use common::{NetEmControls, NetEmProfile, NetEmProxy, start_mock_s2};
use hegel::generators as gs;
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value as Json, json};
use sqlog::s2::S2Log;
use sqlog::sim::checker::{self, Mop, Op, Order, Status};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::sql::vfs::{self, PAGE_SIZE, Page, PageStore};

// ============================================================================
// 1. Differential brute-force oracle for `sim::checker::check` (Hegel, 80 cases)
// ============================================================================

/// Reference O(N^2) cycle detector with NO `floor` real-time compression.
/// Returns `true` iff the data + real-time dependency graph contains a directed cycle.
fn reference_has_cycle(ops: &[Op]) -> bool {
    let mut writers: BTreeMap<u64, usize> = BTreeMap::new();
    for (i, op) in ops.iter().enumerate() {
        for m in &op.mops {
            if let Mop::Append { val, .. } = m {
                writers.insert(*val, i);
            }
        }
    }

    let mut longest: BTreeMap<u64, &[u64]> = BTreeMap::new();
    let reads = || {
        ops.iter().enumerate().filter(|(_, op)| op.status == Status::Ok).flat_map(|(i, op)| {
            op.mops.iter().enumerate().filter_map(move |(j, m)| match m {
                Mop::Read { key, list: Some(list) } => Some((i, j, *key, list.as_slice())),
                _ => None,
            })
        })
    };
    for (_, _, key, list) in reads() {
        let l = longest.entry(key).or_default();
        if list.len() > l.len() {
            *l = list;
        }
    }
    let mut rejected: BTreeSet<(usize, usize)> = BTreeSet::new();
    for (i, j, key, list) in reads() {
        if !longest[&key].starts_with(list) {
            rejected.insert((i, j));
        }
    }

    let n = ops.len();
    let mut adj: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); n];

    // WW edges.
    for list in longest.values() {
        for w in list.windows(2) {
            if let (Some(&a), Some(&b)) = (writers.get(&w[0]), writers.get(&w[1]))
                && a != b
            {
                adj[a].insert(b);
            }
        }
    }
    // WR and RW edges.
    for (i, op) in ops.iter().enumerate().filter(|(_, op)| op.status == Status::Ok) {
        let mut touched = BTreeSet::new();
        for (j, m) in op.mops.iter().enumerate() {
            match m {
                Mop::Append { key, .. } => {
                    touched.insert(*key);
                }
                Mop::Read { key, list: Some(list) } if touched.insert(*key) && !rejected.contains(&(i, j)) => {
                    if let Some(&w) = list.last().and_then(|v| writers.get(v))
                        && w != i
                    {
                        adj[w].insert(i);
                    }
                    if let Some(&w) = longest[key].get(list.len()).and_then(|v| writers.get(v))
                        && w != i
                    {
                        adj[i].insert(w);
                    }
                }
                Mop::Read { .. } => {}
            }
        }
    }
    // Brute-force O(N^2) RT edges: exact specification without any transitivity compression.
    for (a, oa) in ops.iter().enumerate() {
        if oa.status != Status::Ok {
            continue;
        }
        for (b, ob) in ops.iter().enumerate() {
            if a == b || ob.status == Status::Aborted || oa.complete >= ob.invoke {
                continue;
            }
            let edge = if ob.txn {
                true
            } else {
                (ob.order == Order::Strict && oa.txn)
                    || (ob.order == Order::Session && oa.txn && oa.client == ob.client)
                    || (oa.node == ob.node)
            };
            if edge {
                adj[a].insert(b);
            }
        }
    }

    // Kahn's topological sort: cycle exists iff some vertex cannot be peeled.
    let mut indeg = vec![0usize; n];
    for nbrs in &adj {
        for &v in nbrs {
            indeg[v] += 1;
        }
    }
    let mut q: VecDeque<usize> = (0..n).filter(|&u| indeg[u] == 0).collect();
    let mut visited = 0usize;
    while let Some(u) = q.pop_front() {
        visited += 1;
        for &v in &adj[u] {
            indeg[v] -= 1;
            if indeg[v] == 0 {
                q.push_back(v);
            }
        }
    }
    visited < n
}

fn is_cycle_anomaly(kind: &str) -> bool {
    matches!(
        kind,
        "G0" | "G1c"
            | "G-single"
            | "G2"
            | "realtime"
            | "G0-realtime"
            | "G1c-realtime"
            | "G-single-realtime"
            | "G2-realtime"
    )
}

/// Property-tests `sqlog::sim::checker::check` against an un-compressed O(N^2) reference oracle.
/// Deliberately stresses timestamp 0, instantaneous ops (`invoke == complete`), touching ops
/// (`complete == next.invoke`), `Unknown` queries on unseen nodes, `Stale`/`Session`/`Strict`
/// orders, and injected stale reads that break real-time ordering.
#[hegel::test(test_cases = 80)]
fn elle_checker_matches_bruteforce_realtime_oracle_hegel(tc: hegel::TestCase) {
    let n_keys = tc.draw(gs::integers::<u64>().min_value(1).max_value(4));
    let n_ops = tc.draw(gs::integers::<usize>().min_value(3).max_value(20));

    // Build a ground-truth serial version timeline per key, then draw ops whose reads sample
    // either the current version or a stale historical snapshot (which may or may not violate RT).
    let mut versions: Vec<BTreeMap<u64, Vec<u64>>> = vec![BTreeMap::new()];
    let mut ops: Vec<Op> = Vec::with_capacity(n_ops + 2);
    let mut next_val = 1u64;
    let mut clock = 0u64;

    for _ in 0..n_ops {
        let client = tc.draw(gs::integers::<u64>().min_value(0).max_value(3));
        let node = tc.draw(gs::integers::<u64>().min_value(0).max_value(4));
        let txn = tc.draw(gs::booleans());
        let order = if txn {
            Order::Strict
        } else {
            match tc.draw(gs::integers::<u8>().min_value(0).max_value(2)) {
                0 => Order::Stale,
                1 => Order::Session,
                _ => Order::Strict,
            }
        };

        // Allow timestamp 0, touching timestamps (delta = 0), overlapping timestamps, and
        // instantaneous ops (`invoke == complete`).
        let advance_invoke = tc.draw(gs::integers::<u64>().min_value(0).max_value(2));
        let backtrack = if clock > 0 && tc.draw(gs::booleans()) {
            tc.draw(gs::integers::<u64>().min_value(0).max_value(clock.min(3)))
        } else {
            0
        };
        let invoke = clock.saturating_add(advance_invoke).saturating_sub(backtrack);
        let dur = tc.draw(gs::integers::<u64>().min_value(0).max_value(3));
        let complete = invoke + dur;
        clock = clock.max(complete);

        let status = match tc.draw(gs::integers::<u8>().min_value(0).max_value(9)) {
            0 => Status::Aborted,
            1 => Status::Unknown,
            _ => Status::Ok,
        };

        let mut mops = Vec::new();
        if !txn {
            // Query: read 1..=2 keys from a chosen snapshot version.
            let snap_idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(versions.len() - 1));
            let snap = &versions[snap_idx];
            let n_reads = tc.draw(gs::integers::<usize>().min_value(1).max_value(2));
            let mut seen_k = BTreeSet::new();
            for _ in 0..n_reads {
                let key = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
                if !seen_k.insert(key) {
                    continue;
                }
                let list = if status == Status::Ok {
                    Some(snap.get(&key).cloned().unwrap_or_default())
                } else {
                    None
                };
                mops.push(Mop::Read { key, list });
            }
        } else {
            // Transaction: read from either latest or a slightly stale version, plus 0..=2 appends.
            let apply_effect = match status {
                Status::Ok => true,
                Status::Aborted => false,
                Status::Unknown => tc.draw(gs::booleans()),
            };
            let stale_read = tc.draw(gs::integers::<u8>().min_value(0).max_value(4)) == 0;
            let snap_idx = if stale_read {
                tc.draw(gs::integers::<usize>().min_value(0).max_value(versions.len() - 1))
            } else {
                versions.len() - 1
            };
            let read_key = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
            if tc.draw(gs::booleans()) {
                let list = if status == Status::Ok {
                    Some(versions[snap_idx].get(&read_key).cloned().unwrap_or_default())
                } else {
                    None
                };
                mops.push(Mop::Read { key: read_key, list });
            }
            let n_appends = tc.draw(gs::integers::<usize>().min_value(0).max_value(2));
            let mut next_state = versions.last().unwrap().clone();
            for _ in 0..n_appends {
                let key = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
                let val = next_val;
                next_val += 1;
                mops.push(Mop::Append { key, val });
                if apply_effect {
                    next_state.entry(key).or_default().push(val);
                }
            }
            if apply_effect && n_appends > 0 {
                versions.push(next_state);
            }
        }

        ops.push(Op { client, node, txn, order, invoke, complete, status, mops });
    }

    // Add an Unknown query on a brand-new unseen node to verify zero panic.
    ops.push(Op {
        client: 99,
        node: 9999,
        txn: false,
        order: Order::Stale,
        invoke: clock + 1,
        complete: clock + 2,
        status: Status::Unknown,
        mops: vec![Mop::Read { key: 0, list: None }],
    });

    // Final catch-up read of all keys at the latest version so all Ok appends are visible.
    let final_snap = versions.last().unwrap();
    let final_mops: Vec<Mop> = (0..n_keys)
        .map(|k| Mop::Read { key: k, list: Some(final_snap.get(&k).cloned().unwrap_or_default()) })
        .collect();
    ops.push(Op {
        client: 100,
        node: 100,
        txn: true,
        order: Order::Strict,
        invoke: clock + 3,
        complete: clock + 4,
        status: Status::Ok,
        mops: final_mops,
    });

    let anomalies = checker::check(&ops);
    let checker_cycle = anomalies.iter().any(|a| is_cycle_anomaly(&a.kind));
    let ref_cycle = reference_has_cycle(&ops);

    assert_eq!(
        checker_cycle, ref_cycle,
        "checker cycle detection ({checker_cycle}) disagreed with O(N^2) reference oracle ({ref_cycle})\nanomalies: {anomalies:?}\nops: {ops:#?}"
    );
}

// ============================================================================
// 2. Multi-pin PageStore VFS GC & restore shrink/regrow property (Hegel, 50 cases)
// ============================================================================

fn open_exec_conn(name: &str) -> Connection {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let c = Connection::open_with_flags_and_vfs(vfs::path(name, true), flags, vfs::VFS_NAME).unwrap();
    c.execute_batch("PRAGMA page_size=4096; PRAGMA journal_mode=MEMORY; PRAGMA synchronous=OFF;").unwrap();
    c
}

fn open_snap_conn(name: &str) -> Connection {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    Connection::open_with_flags_and_vfs(vfs::path(name, false), flags, vfs::VFS_NAME).unwrap()
}

fn read_all_rows(conn: &Connection) -> Vec<(i64, String)> {
    let mut st = conn.prepare("SELECT id, v FROM kv ORDER BY id").unwrap();
    st.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

/// Property-tests `PageStore` version retention and garbage collection with multiple concurrent
/// SQLite snapshot readers pinned at distinct historical versions across inserts, deletes,
/// `VACUUM` shrinks, `discard_pending()`, and `install_at` version jumps (simulating `restore()`).
#[hegel::test(test_cases = 50)]
fn page_store_multi_pin_gc_and_restore_shrink_regrow_hegel(tc: hegel::TestCase) {
    static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let store_name = format!("hegel-pin-gc-{}", NEXT_ID.fetch_add(1, Relaxed));
    let store = PageStore::new();
    vfs::register_store(&store_name, store.clone());

    let mut exec = open_exec_conn(&store_name);
    exec.execute_batch("CREATE TABLE kv(id INTEGER PRIMARY KEY, v TEXT NOT NULL);").unwrap();
    store.commit_pending();

    let mut model: BTreeMap<i64, String> = BTreeMap::new();
    // Pinned readers: `(connection, expected_rows_at_pin_version)`.
    let mut pinned: Vec<(Connection, Vec<(i64, String)>)> = Vec::new();

    let steps = tc.draw(gs::integers::<usize>().min_value(8).max_value(20));
    for step in 0..steps {
        let op = tc.draw(gs::integers::<u8>().min_value(0).max_value(6));
        match op {
            0 | 1 => {
                // Insert / update a row with variable payload size (triggers page splits/growth).
                let id = tc.draw(gs::integers::<i64>().min_value(1).max_value(20));
                let len = tc.draw(gs::integers::<usize>().min_value(16).max_value(6000));
                let ch = (b'a' + (step % 26) as u8) as char;
                let val: String = std::iter::repeat_n(ch, len).collect();
                exec.execute("INSERT OR REPLACE INTO kv VALUES (?1, ?2)", rusqlite::params![id, val]).unwrap();
                store.commit_pending();
                model.insert(id, val);
            }
            2 => {
                // Delete a subset of rows and VACUUM (triggers VFS xTruncate shrink).
                let cutoff = tc.draw(gs::integers::<i64>().min_value(1).max_value(20));
                exec.execute("DELETE FROM kv WHERE id >= ?1", [cutoff]).unwrap();
                exec.execute_batch("VACUUM").unwrap();
                store.commit_pending();
                model.retain(|&k, _| k < cutoff);
            }
            3 => {
                // Uncommitted write + discard_pending must not leak to any reader or next exec.
                exec.execute("INSERT OR REPLACE INTO kv VALUES (9999, 'ghost')", []).unwrap();
                store.discard_pending();
                drop(exec);
                exec = open_exec_conn(&store_name);
            }
            4 => {
                // Pin a new snapshot reader at the current version and hold a read txn open!
                if pinned.len() < 4 {
                    let r = open_snap_conn(&store_name);
                    r.execute_batch("BEGIN").unwrap();
                    let expected: Vec<(i64, String)> = model.iter().map(|(&k, v)| (k, v.clone())).collect();
                    assert_eq!(read_all_rows(&r), expected, "initial pinned read mismatch");
                    pinned.push((r, expected));
                }
            }
            5 => {
                // Release one pinned reader so GC floor can advance on subsequent installs.
                if !pinned.is_empty() {
                    let idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(pinned.len() - 1));
                    let (r, expected) = pinned.remove(idx);
                    assert_eq!(read_all_rows(&r), expected, "pinned read drifted before release");
                    r.execute_batch("COMMIT").unwrap();
                    // After releasing pin, next query must see the latest model.
                    let latest_expected: Vec<(i64, String)> = model.iter().map(|(&k, v)| (k, v.clone())).collect();
                    assert_eq!(read_all_rows(&r), latest_expected, "unpinned reader missed latest state");
                }
            }
            _ => {
                // Simulate a forward snapshot restore jump (`install_at` with version gap +
                // shrink or regrow) produced by another node ahead of us, keeping SQLite's
                // file change counter monotonic just like `SqlNode::restore()`.
                let ahead_name = format!("{store_name}-ahead-{step}");
                let ahead = PageStore::new();
                vfs::register_store(&ahead_name, ahead.clone());
                let cur_pages: Vec<(u32, Page)> =
                    store.capture().into_iter().enumerate().map(|(i, p)| (i as u32 + 1, p)).collect();
                ahead.install(cur_pages, store.latest_size());
                let ahead_exec = open_exec_conn(&ahead_name);
                if tc.draw(gs::booleans()) {
                    let id = tc.draw(gs::integers::<i64>().min_value(1).max_value(20));
                    let len = tc.draw(gs::integers::<usize>().min_value(16).max_value(6000));
                    let ch = (b'A' + (step % 26) as u8) as char;
                    let val: String = std::iter::repeat_n(ch, len).collect();
                    ahead_exec.execute("INSERT OR REPLACE INTO kv VALUES (?1, ?2)", rusqlite::params![id, val]).unwrap();
                    model.insert(id, val);
                } else {
                    let cutoff = tc.draw(gs::integers::<i64>().min_value(1).max_value(20));
                    ahead_exec.execute("DELETE FROM kv WHERE id >= ?1", [cutoff]).unwrap();
                    ahead_exec.execute_batch("VACUUM").unwrap();
                    model.retain(|&k, _| k < cutoff);
                }
                ahead.commit_pending();
                drop(ahead_exec);

                let jump = tc.draw(gs::integers::<u64>().min_value(2).max_value(10));
                let new_v = store.latest() + jump;
                let numbered: Vec<(u32, Page)> =
                    ahead.capture().into_iter().enumerate().map(|(i, p)| (i as u32 + 1, p)).collect();
                store.install_at(new_v, numbered, ahead.latest_size());
                vfs::unregister_store(&ahead_name);
                drop(exec);
                exec = open_exec_conn(&store_name);
            }
        }

        // Every still-pinned reader MUST continue seeing its exact historical snapshot!
        for (idx, (r, expected)) in pinned.iter().enumerate() {
            assert_eq!(
                read_all_rows(r),
                *expected,
                "pinned reader #{idx} corrupted at step {step} (latest v={})",
                store.latest()
            );
        }

        // A fresh reader must see the exact latest model and pass PRAGMA integrity_check.
        let fresh = open_snap_conn(&store_name);
        let latest_expected: Vec<(i64, String)> = model.iter().map(|(&k, v)| (k, v.clone())).collect();
        assert_eq!(read_all_rows(&fresh), latest_expected, "fresh reader mismatch at step {step}");
        let ic: String = fresh.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(ic, "ok", "integrity_check failed at step {step}");
    }

    // Release all remaining pins, do one more install to trigger GC, and verify final state.
    for (r, expected) in pinned {
        assert_eq!(read_all_rows(&r), expected);
        r.execute_batch("COMMIT").unwrap();
    }
    exec.execute("INSERT OR REPLACE INTO kv VALUES (10000, 'final')", []).unwrap();
    store.commit_pending();
    model.insert(10000, "final".into());

    let fresh = open_snap_conn(&store_name);
    let expected: Vec<(i64, String)> = model.iter().map(|(&k, v)| (k, v.clone())).collect();
    assert_eq!(read_all_rows(&fresh), expected);
    assert_eq!(fresh.query_row::<String, _, _>("PRAGMA integrity_check", [], |r| r.get(0)).unwrap(), "ok");
    // Ensure captured pages all have exact PAGE_SIZE.
    assert!(store.capture().iter().all(|p| p.len() == PAGE_SIZE));
    drop(fresh);
    drop(exec);
    vfs::unregister_store(&store_name);
}

// ============================================================================
// 3. Late-joining & partitioned SQL producer takeover after log trim (NetEm)
// ============================================================================

fn sql_txn(sql: &str) -> SqlTxn {
    SqlTxn { stmts: vec![Stmt { sql: sql.into(), params: vec![] }], ..Default::default() }
}

fn js_txn(code: &str, args: Json) -> SqlTxn {
    SqlTxn { js: Some(code.into()), args, ..Default::default() }
}

async fn connect_sql_logs(base: &str, prefix: &str) -> Logs {
    Logs {
        cmd: Arc::new(S2Log::connect_base(base, &format!("{prefix}-cmd"), "tok", false).await.unwrap()),
        fx: Arc::new(S2Log::connect_base(base, &format!("{prefix}-fx"), "tok", false).await.unwrap()),
        snap: Arc::new(S2Log::connect_base(base, &format!("{prefix}-snap"), "tok", false).await.unwrap()),
    }
}

/// Tests TWO producer recovery scenarios simultaneously over NetEm + trimmed S2 logs:
/// 1. Producer B is already running, gets partitioned while Producer A snapshots & trims BOTH
///    `cmd` and `fx` logs far past B's progress, then heals and restores.
/// 2. Producer C boots brand-new AFTER both `cmd` and `fx` logs are already trimmed.
/// 3. Producer A is then STOPPED completely, and B + C must seamlessly take over producing
///    fresh SQL + JS transactions with zero divergence and identical digests.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_late_joining_and_partitioned_producer_takeover_after_trim_under_netem() {
    let (s2_addr, s2_state, s2_handle) = start_mock_s2().await;

    let proxy_a = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    let proxy_b = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    let proxy_c = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;

    let mild = NetEmProfile { c2s_delay_ms: 2, s2c_delay_ms: 2, ..Default::default() };
    proxy_a.controls.apply(mild);
    proxy_b.controls.apply(mild);
    proxy_c.controls.apply(mild);

    let prefix = "takeover";
    let logs_a = connect_sql_logs(&format!("{}/v1", proxy_a.http_endpoint()), prefix).await;
    let logs_b = connect_sql_logs(&format!("{}/v1", proxy_b.http_endpoint()), prefix).await;

    let prod_a = SqlNode::start(
        logs_a,
        SqlConfig { producer: true, snapshot_every: 4, epoch: Duration::from_millis(5), ..Default::default() },
    );
    let prod_b = SqlNode::start(
        logs_b,
        SqlConfig { producer: true, snapshot_every: 4, epoch: Duration::from_millis(5), ..Default::default() },
    );

    // Bootstrap schema and initial row while both A and B are healthy.
    let init = prod_a
        .execute(SqlTxn {
            stmts: vec![
                Stmt { sql: "CREATE TABLE ledger(id INTEGER PRIMARY KEY, v INTEGER)".into(), params: vec![] },
                Stmt { sql: "INSERT INTO ledger VALUES (0, 100)".into(), params: vec![] },
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(init.outcome, TxnOutcome::Committed { .. }), "init failed: {:?}", init.outcome);
    prod_b.wait_fx(init.fx_seq + 1).await;
    let b_fx_before = prod_b.progress().fx_next;

    // Partition Producer B completely!
    proxy_b.controls.partition();

    // Drive Producer A through 22 transactions so multiple snapshots + log trims execute.
    for i in 1..=22i64 {
        let r = prod_a
            .execute(sql_txn(&format!("INSERT INTO ledger VALUES ({i}, {})", i * 10)))
            .await
            .unwrap();
        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }), "tx {i} failed: {:?}", r.outcome);
    }

    // Wait until mock S2 has trimmed BOTH fx and cmd logs past B's old position.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let fx_trim = s2_state.trim_point(&format!("{prefix}-fx"));
        let cmd_trim = s2_state.trim_point(&format!("{prefix}-cmd"));
        if fx_trim > b_fx_before && cmd_trim > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "logs never trimmed past b_fx_before={b_fx_before}: fx_trim={fx_trim}, cmd_trim={cmd_trim}"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // Heal B AND boot a brand-new Producer C onto the already-trimmed cluster!
    proxy_b.controls.heal();
    proxy_b.controls.apply(mild);

    let logs_c = connect_sql_logs(&format!("{}/v1", proxy_c.http_endpoint()), prefix).await;
    let prod_c = SqlNode::start(
        logs_c,
        SqlConfig { producer: true, snapshot_every: 4, epoch: Duration::from_millis(5), ..Default::default() },
    );

    // Wait for B and C to restore from snapshot and catch up to A.
    let a_fx = prod_a.progress().fx_next;
    tokio::time::timeout(Duration::from_secs(10), async {
        prod_b.wait_fx(a_fx).await;
        prod_c.wait_fx(a_fx).await;
    })
    .await
    .expect("B and C should restore and catch up to A");

    assert!(prod_b.stats.restores.load(Relaxed) >= 1, "B should have restored from snapshot");
    assert!(prod_c.stats.restores.load(Relaxed) >= 1, "C should have restored from snapshot");

    // Now KILL Producer A! B and C must take over all future production seamlessly.
    prod_a.stop();

    // Submit 12 more transactions (mix of SQL and JS) alternating between B and C concurrently.
    let mut handles = Vec::new();
    for i in 23..=34i64 {
        let node = if i % 2 == 0 { prod_b.clone() } else { prod_c.clone() };
        handles.push(tokio::spawn(async move {
            let txn = if i % 3 == 0 {
                js_txn(
                    "db.exec('INSERT INTO ledger VALUES (?1, ?2)', [args.id, args.v]); return db.query('SELECT count(*) AS c FROM ledger')[0].c;",
                    json!({ "id": i, "v": i * 10 }),
                )
            } else {
                sql_txn(&format!("INSERT INTO ledger VALUES ({i}, {})", i * 10))
            };
            let res = tokio::time::timeout(Duration::from_secs(15), node.execute(txn))
                .await
                .expect("takeover execute timed out")
                .expect("takeover execute errored");
            assert!(matches!(res.outcome, TxnOutcome::Committed { .. }), "tx {i} aborted: {:?}", res.outcome);
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // Converge B and C to identical fx_next and digest.
    loop {
        let target = prod_b.progress().fx_next.max(prod_c.progress().fx_next);
        prod_b.wait_fx(target).await;
        prod_c.wait_fx(target).await;
        if prod_b.progress().fx_next == prod_c.progress().fx_next {
            break;
        }
    }

    assert_eq!(prod_b.digest(), prod_c.digest(), "B and C diverged after takeover");
    assert_eq!(prod_b.stats.diverged.load(Relaxed), 0);
    assert_eq!(prod_c.stats.diverged.load(Relaxed), 0);

    let expected_sum: i64 = 100 + (1..=34i64).map(|i| i * 10).sum::<i64>();
    for (name, node) in [("B", &prod_b), ("C", &prod_c)] {
        let q = node.query("SELECT count(*), sum(v) FROM ledger", &[], 0).await.unwrap();
        assert_eq!(q.rows, vec![vec![Json::from(35), Json::from(expected_sum)]], "wrong ledger on {name}");
        let ic = node.query("PRAGMA integrity_check", &[], 0).await.unwrap();
        assert_eq!(ic.rows[0][0], Json::from("ok"), "integrity_check failed on {name}");
    }

    prod_b.stop();
    prod_c.stop();
    proxy_a.shutdown();
    proxy_b.shutdown();
    proxy_c.shutdown();
    s2_handle.abort();
}

// ============================================================================
// 4. Comprehensive SQL Authorizer & QuickJS Edge Isolation over NetEm
// ============================================================================

/// Exercises every SQL authorizer rule and tricky QuickJS edge case across 2 racing producers
/// and 1 reader over NetEm, proving none corrupt state, stall producers, or cause divergence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_authorizer_and_js_isolation_comprehensive_under_netem() {
    let (s2_addr, _s2_state, s2_handle) = start_mock_s2().await;
    let proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile { c2s_delay_ms: 2, s2c_delay_ms: 2, ..Default::default() });

    let logs = connect_sql_logs(&format!("{}/v1", proxy.http_endpoint()), "authjs").await;
    let p1 = SqlNode::start(logs.clone(), SqlConfig { producer: true, epoch: Duration::from_millis(3), ..Default::default() });
    let p2 = SqlNode::start(logs.clone(), SqlConfig { producer: true, epoch: Duration::from_millis(3), ..Default::default() });
    let reader = SqlNode::start(logs, SqlConfig::default());

    let r = p1
        .execute(SqlTxn {
            stmts: vec![
                Stmt { sql: "CREATE TABLE t(k TEXT PRIMARY KEY, v INTEGER)".into(), params: vec![] },
                Stmt { sql: "INSERT INTO t VALUES ('seed', 1)".into(), params: vec![] },
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(r.outcome, TxnOutcome::Committed { .. }), "seed failed: {:?}", r.outcome);

    // Every denied SQL authorizer case must abort cleanly without side effects.
    let denied_sqls = [
        "BEGIN IMMEDIATE",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT sp1",
        "PRAGMA journal_mode = WAL",
        "PRAGMA foreign_keys = ON",
        "ATTACH ':memory:' AS aux",
        "DETACH aux",
        "CREATE TEMP TABLE tmp(x)",
        "CREATE TABLE temp.tmp2(x)",
        "CREATE TEMP VIEW tv AS SELECT 1",
        "CREATE TEMP TRIGGER tt AFTER INSERT ON t BEGIN SELECT 1; END",
        "CREATE TEMP INDEX ti ON t(v)",
        "SELECT load_extension('nope')",
        "SELECT total_changes()",
        "UPDATE _sqlog_meta SET cmd_next = 0",
        "DELETE FROM _SQLOG_META",
        "INSERT INTO _sqlog_writers VALUES (1, 1)",
        "ALTER TABLE _sqlog_writers RENAME TO hacked",
        "DROP TABLE _sqlog_writers",
        "CREATE TABLE _sqlog_custom(x)",
        "CREATE INDEX idx_int ON _sqlog_meta(cmd_next)",
        "ANALYZE _sqlog_meta",
    ];
    for (idx, sql) in denied_sqls.iter().enumerate() {
        let node = if idx % 2 == 0 { &p1 } else { &p2 };
        let res = node.execute(sql_txn(sql)).await.unwrap();
        assert!(
            matches!(res.outcome, TxnOutcome::Aborted { .. }),
            "denied SQL unexpectedly committed: {sql} -> {:?}",
            res.outcome
        );
    }

    // Tricky JS transactions that MUST abort and leave zero trace in table `t`.
    let aborting_js = [
        ("handled_then_unhandled", "db.exec(\"INSERT INTO t VALUES ('bad1', 1)\"); Promise.reject(new Error('h')).catch(() => {}); Promise.reject(new Error('real_unhandled')); return 1;", "real_unhandled"),
        ("sync_throw_after_async_exec", "Promise.resolve().then(() => db.exec(\"INSERT INTO t VALUES ('bad2', 1)\")); throw new Error('sync_boom');", "sync_boom"),
        ("infinite_microtask_budget", "const f = () => { Promise.resolve().then(f); }; f(); return 1;", "budget"),
        ("chained_promise_budget", "const f = () => Promise.resolve().then(f); f(); return 1;", "budget"),
        ("bigint_return", "db.exec(\"INSERT INTO t VALUES ('bad3', 1)\"); return BigInt(42);", "BigInt"),
        ("non_array_params", "return db.query('SELECT 1', 123);", "sequence"),
        ("js_internal_table", "return db.exec('DELETE FROM _sqlog_meta');", "authorized"),
    ];
    for (label, code, expect_sub) in aborting_js {
        let res = p1.execute(js_txn(code, Json::Null)).await.unwrap();
        match &res.outcome {
            TxnOutcome::Aborted { error } => {
                assert!(
                    error.to_lowercase().contains(&expect_sub.to_lowercase()),
                    "JS case {label} aborted with unexpected message: {error} (expected substring {expect_sub:?})"
                );
            }
            other => panic!("JS case {label} unexpectedly committed: {other:?}"),
        }
    }

    // Tricky JS transactions that MUST commit cleanly with exact expected JSON results.
    let ok_js = [
        ("undefined_return", "return undefined;", Json::Null),
        ("function_return", "return () => 42;", Json::Null),
        ("nan_infinity", "return [NaN, Infinity, -Infinity, null, true, false];", json!([null, null, null, null, true, false])),
        (
            "async_exec_and_insert",
            "Promise.resolve().then(() => db.exec(\"INSERT INTO t VALUES ('from_promise', 7)\")); return { ok: true };",
            json!({ "ok": true }),
        ),
    ];
    for (label, code, expected) in ok_js {
        let res = p2.execute(js_txn(code, Json::Null)).await.unwrap();
        match res.outcome {
            TxnOutcome::Committed { result: Some(actual), .. } => {
                assert_eq!(actual, expected, "JS case {label} result mismatch");
            }
            other => panic!("JS case {label} failed: {other:?}"),
        }
    }

    // Final convergence across both racing producers and the reader.
    let target = p1.progress().fx_next.max(p2.progress().fx_next);
    p1.wait_fx(target).await;
    p2.wait_fx(target).await;
    reader.wait_fx(target).await;

    assert_eq!(p1.digest(), p2.digest());
    assert_eq!(p1.digest(), reader.digest());
    assert_eq!(p1.stats.diverged.load(Relaxed), 0);
    assert_eq!(p2.stats.diverged.load(Relaxed), 0);

    let rows = reader.query("SELECT k, v FROM t ORDER BY k", &[], 0).await.unwrap();
    assert_eq!(rows.rows, vec![vec![json!("from_promise"), json!(7)], vec![json!("seed"), json!(1)]]);
    assert_eq!(reader.query("PRAGMA integrity_check", &[], 0).await.unwrap().rows[0][0], json!("ok"));

    p1.stop();
    p2.stop();
    reader.stop();
    proxy.shutdown();
    s2_handle.abort();
}
