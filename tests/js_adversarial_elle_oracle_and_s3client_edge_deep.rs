mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt;
use hegel::generators as gs;
use serde_json::{Value as Json, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::AbortHandle;

use sqlog::bench::{BenchConfig as KvBenchConfig, run as run_kv_bench};
use sqlog::log::{AppendError, Log, MemLog, Record};
use sqlog::node::NodeConfig;
use sqlog::s2::S2Log;
use sqlog::s3log::client::S3Client;
use sqlog::s3log::{PutError, Store};
use sqlog::sim::checker::{Mop, Op, Order, Status, check as elle_check};
use sqlog::sql::bench::{SqlBenchConfig, run as run_sql_bench};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs as SqlLogs, SqlConfig, SqlNode};

use common::{
    NetEmControls, NetEmProfile, NetEmProxy, local_rt, start_mock_s2, start_s3mem,
    wait_sql_quiesced,
};

struct AbortGuard(Vec<AbortHandle>);

impl Drop for AbortGuard {
    fn drop(&mut self) {
        for h in &self.0 {
            h.abort();
        }
    }
}

struct SqlNodesGuard(Vec<Arc<SqlNode>>);

impl Drop for SqlNodesGuard {
    fn drop(&mut self) {
        for n in &self.0 {
            n.stop();
        }
    }
}

fn js_txn(code: &str, args: Json) -> SqlTxn {
    SqlTxn {
        js: Some(code.into()),
        args,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn js_frame_lost_swallowed_exception_stack_overflow_serialization_and_multi_producer_over_netem() {
    let (s2_addr, s2_state, s2_handle) = start_mock_s2().await;
    let _srv = AbortGuard(vec![s2_handle]);
    let proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile {
        c2s_delay_ms: 3,
        s2c_delay_ms: 3,
        c2s_slice: 256,
        s2c_slice: 256,
        ..Default::default()
    });
    let base = format!("{}/v1", proxy.http_endpoint());
    let make_logs = || {
        let base = base.clone();
        async move {
            SqlLogs {
                cmd: Arc::new(S2Log::connect_base(&base, "js-adv-cmd", "tok", false).await.unwrap()),
                fx: Arc::new(S2Log::connect_base(&base, "js-adv-fx", "tok", false).await.unwrap()),
                snap: Arc::new(S2Log::connect_base(&base, "js-adv-snap", "tok", false).await.unwrap()),
            }
        }
    };

    let p0 = SqlNode::start(
        make_logs().await,
        SqlConfig { producer: true, epoch: Duration::from_millis(25), snapshot_every: 0, ..Default::default() },
    );
    let p1 = SqlNode::start(
        make_logs().await,
        SqlConfig { producer: true, epoch: Duration::from_millis(25), snapshot_every: 0, ..Default::default() },
    );
    let rd = SqlNode::start(
        make_logs().await,
        SqlConfig { producer: false, epoch: Duration::from_millis(2), snapshot_every: 0, ..Default::default() },
    );
    let _guard = SqlNodesGuard(vec![p0.clone(), p1.clone(), rd.clone()]);

    // Create schema + seed row id=1.
    let r = p0
        .execute(SqlTxn {
            stmts: vec![
                Stmt { sql: "CREATE TABLE items(id INTEGER PRIMARY KEY, val TEXT NOT NULL)".into(), params: vec![] },
                Stmt { sql: "INSERT INTO items VALUES (1, 'seed')".into(), params: vec![] },
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));

    // 1. Swallowed `INSERT OR ROLLBACK` (FrameLost) batched alongside valid JS transactions!
    // Even though JS catches the SQLite error and returns "swallowed", `run_txn` must detect
    // `conn.is_autocommit()` (FrameLost), abort ONLY the offending txn, and commit its siblings!
    let t_before = p0.execute(js_txn(
        "db.exec('INSERT INTO items VALUES (2, ?1)', ['before']); return 'b';",
        Json::Null,
    ));
    let t_poison = p0.execute(js_txn(
        "try { db.exec(\"INSERT OR ROLLBACK INTO items VALUES (1, 'dup')\"); } catch (e) {} return 'swallowed';",
        Json::Null,
    ));
    let t_after = p0.execute(js_txn(
        "db.exec('INSERT INTO items VALUES (3, ?1)', ['after']); return 'a';",
        Json::Null,
    ));
    let (r_before, r_poison, r_after) = tokio::join!(t_before, t_poison, t_after);
    assert!(
        matches!(r_before.unwrap().outcome, TxnOutcome::Committed { result: Some(Json::String(ref s)), .. } if s == "b"),
        "sibling before FrameLost must commit"
    );
    assert!(
        matches!(r_poison.unwrap().outcome, TxnOutcome::Aborted { .. }),
        "JS swallowing ON CONFLICT ROLLBACK must abort via FrameLost"
    );
    assert!(
        matches!(r_after.unwrap().outcome, TxnOutcome::Committed { result: Some(Json::String(ref s)), .. } if s == "a"),
        "sibling after FrameLost must commit"
    );

    // 2. Stack overflow aborts cleanly without poisoning the VM or rolling back unrelated state.
    let so = p0
        .execute(js_txn(
            "db.exec('INSERT INTO items VALUES (99, ?1)', ['rolled-back']); function f(){ return f(); } f();",
            Json::Null,
        ))
        .await
        .unwrap();
    assert!(matches!(so.outcome, TxnOutcome::Aborted { .. }));

    // 3. Non-serializable returns (BigInt, circular object) abort cleanly & roll back prior db.exec.
    for code in [
        "db.exec('INSERT INTO items VALUES (98, ?1)', ['rb1']); return 1n;",
        "db.exec('INSERT INTO items VALUES (97, ?1)', ['rb2']); const o = {}; o.self = o; return o;",
    ] {
        let res = p0.execute(js_txn(code, Json::Null)).await.unwrap();
        assert!(matches!(res.outcome, TxnOutcome::Aborted { .. }), "expected abort for {code}");
    }

    // 4. Special JSON-coercible returns (undefined -> null, NaN/Infinity -> null) & trailing // comment.
    let special = p0
        .execute(js_txn("return; // trailing comment at EOF", Json::Null))
        .await
        .unwrap();
    assert_eq!(
        special.outcome,
        TxnOutcome::Committed { changes: 0, rows: vec![], result: Some(Json::Null) }
    );
    let special2 = p0
        .execute(js_txn("return [NaN, Infinity, -Infinity, null, undefined]; // comment", Json::Null))
        .await
        .unwrap();
    assert_eq!(
        special2.outcome,
        TxnOutcome::Committed {
            changes: 0,
            rows: vec![],
            result: Some(json!([null, null, null, null, null])),
        }
    );

    // 5. Invalid params & multi-statement SQL inside db.query / db.exec throw catchable JS errors.
    let caught = p0
        .execute(js_txn(
            r#"
            const errs = [];
            for (const fn of [
                () => db.query("SELECT 1; SELECT 2"),
                () => db.exec("INSERT INTO items VALUES (50, 'x'); INSERT INTO items VALUES (51, 'y')"),
                () => db.query("SELECT 1", 123),
                () => db.exec("SELECT 1", "not-an-array"),
            ]) {
                try { fn(); errs.push("UNEXPECTED_OK"); } catch (e) { errs.push("CAUGHT"); }
            }
            return errs;
            "#,
            Json::Null,
        ))
        .await
        .unwrap();
    assert_eq!(
        caught.outcome,
        TxnOutcome::Committed {
            changes: 0,
            rows: vec![],
            result: Some(json!(["CAUGHT", "CAUGHT", "CAUGHT", "CAUGHT"])),
        }
    );

    // 6. Frozen intrinsic prototypes cannot be mutated across transactions.
    for mutate in [
        "Object.prototype.x = 1;",
        "Date.prototype.x = 1;",
        "Map.prototype.x = 1;",
        "Set.prototype.x = 1;",
        "Promise.prototype.x = 1;",
        "RegExp.prototype.x = 1;",
        "Uint8Array.prototype.x = 1;",
        "db.exec = () => 0;",
        "globalThis.injected = 42;",
    ] {
        let res = p0.execute(js_txn(mutate, Json::Null)).await.unwrap();
        assert!(matches!(res.outcome, TxnOutcome::Aborted { .. }), "mutation unexpectedly allowed: {mutate}");
    }

    // 7. Quiesce and verify all three nodes match identically, zero divergence, and only rows 1, 2, 3 exist.
    wait_sql_quiesced(
        &[p0.clone(), p1.clone(), rd.clone()],
        &s2_state,
        "js-adv-cmd",
        "js-adv-fx",
        "js-adv-snap",
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(p0.digest(), p1.digest());
    assert_eq!(p0.digest(), rd.digest());
    assert_eq!(p0.stats.diverged.load(Ordering::Relaxed), 0);
    assert_eq!(p1.stats.diverged.load(Ordering::Relaxed), 0);

    let rows = rd.query("SELECT id, val FROM items ORDER BY id", &[], 0).await.unwrap().rows;
    assert_eq!(rows, vec![vec![json!(1), json!("seed")], vec![json!(2), json!("before")], vec![json!(3), json!("after")]]);
    let ic = rd.query("PRAGMA integrity_check", &[], 0).await.unwrap().rows;
    assert_eq!(ic, vec![vec![json!("ok")]]);
}

/// Independent uncompressed O(N^2) cycle check matching Elle's data + real-time specification.
fn uncompressed_has_cycle(ops: &[Op]) -> bool {
    let n = ops.len();
    let mut writers: BTreeMap<u64, usize> = BTreeMap::new();
    for (i, op) in ops.iter().enumerate() {
        for m in &op.mops {
            if let Mop::Append { val, .. } = m {
                writers.insert(*val, i);
            }
        }
    }
    let mut longest: BTreeMap<u64, &[u64]> = BTreeMap::new();
    for op in ops.iter().filter(|op| op.status == Status::Ok) {
        for m in &op.mops {
            if let Mop::Read { key, list: Some(list) } = m {
                let l = longest.entry(*key).or_default();
                if list.len() > l.len() {
                    *l = list;
                }
            }
        }
    }

    let mut adj = vec![vec![false; n]; n];
    // Ww
    for list in longest.values() {
        for pair in list.windows(2) {
            if let (Some(&a), Some(&b)) = (writers.get(&pair[0]), writers.get(&pair[1]))
                && a != b
            {
                adj[a][b] = true;
            }
        }
    }
    // Wr & Rw
    for (i, op) in ops.iter().enumerate().filter(|(_, op)| op.status == Status::Ok) {
        let mut touched = BTreeSet::new();
        for m in &op.mops {
            match m {
                Mop::Append { key, .. } => {
                    touched.insert(*key);
                }
                Mop::Read { key, list: Some(list) } if touched.insert(*key) => {
                    if let Some(&w) = list.last().and_then(|v| writers.get(v))
                        && w != i
                    {
                        adj[w][i] = true;
                    }
                    if let Some(&w) = longest[key].get(list.len()).and_then(|v| writers.get(v))
                        && w != i
                    {
                        adj[i][w] = true;
                    }
                }
                Mop::Read { .. } => {}
            }
        }
    }
    // Uncompressed O(N^2) Rt edges:
    for (a, opa) in ops.iter().enumerate() {
        if opa.status != Status::Ok {
            continue;
        }
        for (b, opb) in ops.iter().enumerate() {
            if a == b || opb.status == Status::Aborted || opa.complete >= opb.invoke {
                continue;
            }
            let rt = if opb.txn {
                true
            } else {
                (opb.order == Order::Strict && opa.txn)
                    || (opb.order == Order::Session && opa.txn && opa.client == opb.client)
                    || (opa.node == opb.node)
            };
            if rt {
                adj[a][b] = true;
            }
        }
    }
    // Floyd-Warshall transitive closure: cycle iff any adj[i][i] == true.
    for k in 0..n {
        let row_k = adj[k].clone();
        for row_i in &mut adj {
            if row_i[k] {
                for (dst, &via) in row_i.iter_mut().zip(&row_k) {
                    *dst |= via;
                }
            }
        }
    }
    (0..n).any(|i| adj[i][i])
}

#[hegel::test(test_cases = 80)]
fn hegel_elle_checker_uncompressed_realtime_differential_oracle(tc: hegel::TestCase) {
    let n_ops: usize = tc.draw(gs::integers::<usize>().min_value(3).max_value(8));
    let n_keys: u64 = tc.draw(gs::integers::<u64>().min_value(1).max_value(3));

    // Build a global version order per key so data reads are well-formed (no G1a/G1b/incompatible-order)
    // while allowing arbitrary serializability / real-time cycles to stress `add_realtime` compression!
    let mut ops = Vec::with_capacity(n_ops + 1);
    let mut next_val = 1u64;
    let mut versions: BTreeMap<u64, Vec<u64>> = (0..n_keys).map(|k| (k, Vec::new())).collect();

    struct Pending {
        client: u64,
        node: u64,
        txn: bool,
        order: Order,
        invoke: u64,
        complete: u64,
        status: Status,
        appends: Vec<(u64, u64)>,
        read_keys: Vec<u64>,
    }
    let mut pending = Vec::with_capacity(n_ops);
    for _ in 0..n_ops {
        let client: u64 = tc.draw(gs::integers::<u64>().min_value(0).max_value(2));
        let node: u64 = tc.draw(gs::integers::<u64>().min_value(0).max_value(2));
        let txn: bool = tc.draw(gs::booleans());
        let order = if txn {
            Order::Strict
        } else {
            tc.draw(gs::sampled_from(vec![Order::Strict, Order::Session, Order::Stale]))
        };
        let invoke: u64 = tc.draw(gs::integers::<u64>().min_value(0).max_value(8));
        let dur: u64 = tc.draw(gs::integers::<u64>().min_value(0).max_value(4));
        let complete = invoke + dur;
        let status = tc.draw(gs::sampled_from(vec![Status::Ok, Status::Ok, Status::Ok, Status::Unknown, Status::Aborted]));

        let mut appends = Vec::new();
        let mut read_keys = Vec::new();
        if txn && tc.draw(gs::booleans()) {
            let k: u64 = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
            let val = next_val;
            next_val += 1;
            appends.push((k, val));
            let applied = match status {
                Status::Ok => true,
                Status::Aborted => false,
                Status::Unknown => tc.draw(gs::booleans()),
            };
            if applied {
                versions.get_mut(&k).unwrap().push(val);
            }
        }
        if !txn || tc.draw(gs::booleans()) {
            let k: u64 = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
            if !appends.iter().any(|(ak, _)| *ak == k) {
                read_keys.push(k);
            }
        }
        pending.push(Pending { client, node, txn, order, invoke, complete, status, appends, read_keys });
    }

    for p in pending {
        let mut mops = Vec::new();
        for k in p.read_keys {
            let full = &versions[&k];
            let list = if p.status == Status::Ok {
                let prefix_len = tc.draw(gs::integers::<usize>().min_value(0).max_value(full.len()));
                Some(full[..prefix_len].to_vec())
            } else {
                None
            };
            mops.push(Mop::Read { key: k, list });
        }
        for (k, val) in p.appends {
            mops.push(Mop::Append { key: k, val });
        }
        ops.push(Op {
            client: p.client,
            node: p.node,
            txn: p.txn,
            order: p.order,
            invoke: p.invoke,
            complete: p.complete,
            status: p.status,
            mops,
        });
    }

    // Final reader after all ops so every applied append is visible in `longest`.
    let final_mops: Vec<Mop> = versions
        .iter()
        .map(|(&k, v)| Mop::Read { key: k, list: Some(v.clone()) })
        .collect();
    ops.push(Op {
        client: 99,
        node: 99,
        txn: true,
        order: Order::Strict,
        invoke: 20,
        complete: 21,
        status: Status::Ok,
        mops: final_mops,
    });

    let anomalies = elle_check(&ops);
    // All generated histories have valid prefixes and no non-cycle anomalies.
    for a in &anomalies {
        assert!(
            matches!(
                a.kind.as_str(),
                "G0" | "G1c" | "G-single" | "G2" | "realtime"
                    | "G0-realtime" | "G1c-realtime" | "G-single-realtime" | "G2-realtime"
            ),
            "unexpected non-cycle anomaly: {a:?}"
        );
    }
    let compressed_cycle = !anomalies.is_empty();
    let reference_cycle = uncompressed_has_cycle(&ops);
    assert_eq!(
        compressed_cycle, reference_cycle,
        "compressed add_realtime disagreed with uncompressed O(N^2) oracle!\nops={ops:#?}\nanomalies={anomalies:#?}"
    );
}

#[hegel::test(test_cases = 60)]
fn hegel_elle_checker_valid_serial_histories_with_unknowns_and_queries(tc: hegel::TestCase) {
    let n_steps: usize = tc.draw(gs::integers::<usize>().min_value(3).max_value(12));
    let n_keys: u64 = tc.draw(gs::integers::<u64>().min_value(1).max_value(3));

    // Track true state snapshots after each serial step: snap[step][key] = list.
    let mut state: BTreeMap<u64, Vec<u64>> = (0..n_keys).map(|k| (k, Vec::new())).collect();
    let mut snaps: Vec<BTreeMap<u64, Vec<u64>>> = vec![state.clone()];
    let mut node_min_snap: BTreeMap<u64, usize> = BTreeMap::new();
    let mut client_min_snap: BTreeMap<u64, usize> = BTreeMap::new();
    let mut next_val = 1u64;
    let mut clock = 0u64;
    let mut ops = Vec::new();

    for _ in 0..n_steps {
        let client: u64 = tc.draw(gs::integers::<u64>().min_value(0).max_value(2));
        let node: u64 = tc.draw(gs::integers::<u64>().min_value(0).max_value(2));
        let is_txn: bool = tc.draw(gs::booleans());
        let invoke = clock;
        clock += tc.draw(gs::integers::<u64>().min_value(1).max_value(2));
        let complete = clock;
        clock += 1;

        if is_txn {
            let status = tc.draw(gs::sampled_from(vec![Status::Ok, Status::Ok, Status::Unknown, Status::Aborted]));
            let apply = match status {
                Status::Ok => true,
                Status::Aborted => false,
                Status::Unknown => tc.draw(gs::booleans()),
            };
            let n_mops: usize = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
            let mut mops = Vec::new();
            let mut scratch = state.clone();
            for _ in 0..n_mops {
                let k: u64 = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
                if tc.draw(gs::booleans()) {
                    let v = next_val;
                    next_val += 1;
                    scratch.get_mut(&k).unwrap().push(v);
                    mops.push(Mop::Append { key: k, val: v });
                } else {
                    let list = if status == Status::Ok { Some(scratch[&k].clone()) } else { None };
                    mops.push(Mop::Read { key: k, list });
                }
            }
            if apply {
                state = scratch;
                snaps.push(state.clone());
            }
            let cur = snaps.len() - 1;
            if status == Status::Ok {
                node_min_snap.entry(node).and_modify(|s| *s = (*s).max(cur)).or_insert(cur);
                client_min_snap.entry(client).and_modify(|s| *s = (*s).max(cur)).or_insert(cur);
            }
            ops.push(Op { client, node, txn: true, order: Order::Strict, invoke, complete, status, mops });
        } else {
            let order = tc.draw(gs::sampled_from(vec![Order::Strict, Order::Session, Order::Stale]));
            let cur = snaps.len() - 1;
            let floor_node = node_min_snap.get(&node).copied().unwrap_or(0);
            let floor_client = client_min_snap.get(&client).copied().unwrap_or(0);
            let min_snap = match order {
                Order::Strict => cur,
                Order::Session => floor_node.max(floor_client),
                Order::Stale => floor_node,
            };
            let chosen = tc.draw(gs::integers::<usize>().min_value(min_snap).max_value(cur));
            node_min_snap.entry(node).and_modify(|s| *s = (*s).max(chosen)).or_insert(chosen);
            let k: u64 = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
            ops.push(Op {
                client,
                node,
                txn: false,
                order,
                invoke,
                complete,
                status: Status::Ok,
                mops: vec![Mop::Read { key: k, list: Some(snaps[chosen][&k].clone()) }],
            });
        }
    }

    // Final observer sees all committed writes.
    let final_mops: Vec<Mop> = state.iter().map(|(&k, v)| Mop::Read { key: k, list: Some(v.clone()) }).collect();
    ops.push(Op {
        client: 99,
        node: 99,
        txn: true,
        order: Order::Strict,
        invoke: clock + 1,
        complete: clock + 2,
        status: Status::Ok,
        mops: final_mops,
    });

    let anomalies = elle_check(&ops);
    assert!(anomalies.is_empty(), "valid serial history flagged anomalies: {anomalies:?}\nops={ops:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3client_http_edge_cases_chunked_trailers_multi_1xx_malformed_and_pool_over_netem() {
    // 1. Endpoint URL validation.
    for bad in [
        "ftp://127.0.0.1:9000",
        "127.0.0.1:9000",
        "http://",
        "http://127.0.0.1:9000/extra/path",
    ] {
        assert!(S3Client::new(bad, "b", "ak", "sk", "us-east-1").is_err(), "expected error for {bad}");
    }

    // 2. Programmable raw TCP HTTP/1.1 server behind NetEmProxy with tiny 7-byte slicing!
    type Script = Vec<(Vec<u8>, bool)>; // (raw response bytes, keep_alive_for_next_req)
    let scripts: Arc<Mutex<Vec<Script>>> = Arc::new(Mutex::new(Vec::new()));
    let accepted = Arc::new(AtomicUsize::new(0));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let srv_addr = listener.local_addr().unwrap();
    let scripts_srv = scripts.clone();
    let accepted_srv = accepted.clone();
    let srv_handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else { break };
            accepted_srv.fetch_add(1, Ordering::Relaxed);
            let script = {
                let mut q = scripts_srv.lock().unwrap();
                if q.is_empty() { break }
                q.remove(0)
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                for (resp, keep_alive) in script {
                    // Read request headers (+ body if Content-Length).
                    let mut req = Vec::new();
                    let head_end = loop {
                        let Ok(n) = sock.read(&mut buf).await else { return };
                        if n == 0 { return; }
                        req.extend_from_slice(&buf[..n]);
                        if let Some(pos) = req.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let head_str = String::from_utf8_lossy(&req[..head_end]).to_ascii_lowercase();
                    let cl: usize = head_str
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse().ok())
                        .unwrap_or(0);
                    while req.len() < head_end + cl {
                        let Ok(n) = sock.read(&mut buf).await else { return };
                        if n == 0 { return; }
                        req.extend_from_slice(&buf[..n]);
                    }
                    let _ = sock.write_all(&resp).await;
                    let _ = sock.flush().await;
                    if !keep_alive {
                        break;
                    }
                }
                let _ = sock.shutdown().await;
            });
        }
    })
    .abort_handle();
    let _guard = AbortGuard(vec![srv_handle]);

    let proxy = NetEmProxy::start(srv_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile {
        c2s_delay_ms: 1,
        s2c_delay_ms: 1,
        c2s_slice: 32,
        s2c_slice: 7, // fragment chunk headers, CRLFs, trailers, and 1xx responses!
        ..Default::default()
    });
    let client = S3Client::new(&proxy.http_endpoint(), "b", "ak", "sk", "us-east-1").unwrap();

    // Scenario A: Multi-chunk response with trailers + keep-alive reuse into a 1xx+1xx+200 response on SAME conn!
    let chunked_with_trailers = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nETag: \"e1\"\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\nX-Trailer-One: val1\r\nX-Trailer-Two: val2\r\n\r\n".to_vec();
    let multi_1xx_ok = b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 102 Processing\r\n\r\nHTTP/1.1 200 OK\r\nETag: \"e2\"\r\nContent-Length: 2\r\n\r\nok".to_vec();
    scripts.lock().unwrap().push(vec![
        (chunked_with_trailers, true),
        (multi_1xx_ok, false),
    ]);

    let (body1, etag1) = client.get("k1").await.unwrap().unwrap();
    assert_eq!(body1, Bytes::from_static(b"hello world"));
    assert_eq!(etag1, "\"e1\"");
    let before_conns = accepted.load(Ordering::Relaxed);
    let (body2, etag2) = client.get("k2").await.unwrap().unwrap();
    assert_eq!(body2, Bytes::from_static(b"ok"));
    assert_eq!(etag2, "\"e2\"");
    assert_eq!(accepted.load(Ordering::Relaxed), before_conns, "second GET should reuse pooled keep-alive conn");

    // Wait briefly for server to close conn after second response, then queue remaining single-shot scripts.
    // Note: take_idle() checks `conn.open()`, or if keep-alive wasn't closed yet, let's make sure the second response sends Connection: close.
    // Even if server already sent FIN, next dial opens a fresh connection.
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Scenario B: 304 on create -> PutError::Condition.
    scripts.lock().unwrap().push(vec![(b"HTTP/1.1 304 Not Modified\r\nConnection: close\r\n\r\n".to_vec(), false)]);
    assert!(matches!(client.create("k304", Bytes::from_static(b"x")).await, Err(PutError::Condition)));

    // Scenario C: 409 on create & update -> PutError::Condition.
    scripts.lock().unwrap().push(vec![(b"HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(), false)]);
    assert!(matches!(client.create("k409", Bytes::from_static(b"x")).await, Err(PutError::Condition)));
    scripts.lock().unwrap().push(vec![(b"HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(), false)]);
    assert!(matches!(client.update("k409", "\"1\"", Bytes::from_static(b"x")).await, Err(PutError::Condition)));

    // Scenario D: 404 on update -> PutError::Condition.
    scripts.lock().unwrap().push(vec![(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(), false)]);
    assert!(matches!(client.update("k404", "\"1\"", Bytes::from_static(b"x")).await, Err(PutError::Condition)));

    // Scenario E: 200 OK without ETag on create -> PutError::Unknown.
    scripts.lock().unwrap().push(vec![(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(), false)]);
    assert!(matches!(client.create("knoetag", Bytes::from_static(b"x")).await, Err(PutError::Unknown(_))));

    // Scenario F: Malformed chunk missing trailing CRLF -> Err (not panic, not reused).
    scripts.lock().unwrap().push(vec![(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabcXX0\r\n\r\n".to_vec(), false)]);
    assert!(client.get("kbadchunk").await.is_err());

    // Scenario G: Unsupported Transfer-Encoding: gzip -> Err.
    scripts.lock().unwrap().push(vec![(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\nConnection: close\r\n\r\nabc".to_vec(), false)]);
    assert!(client.get("kgzip").await.is_err());

    // Scenario H: HTTP/1.0 EOF-delimited body (no Content-Length) -> reads full body cleanly.
    scripts.lock().unwrap().push(vec![(b"HTTP/1.0 200 OK\r\nETag: \"eof\"\r\n\r\neof-body-bytes".to_vec(), false)]);
    let (body_eof, etag_eof) = client.get("keof").await.unwrap().unwrap();
    assert_eq!(body_eof, Bytes::from_static(b"eof-body-bytes"));
    assert_eq!(etag_eof, "\"eof\"");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3mem_direct_http_edge_cases_xml_escaping_query_validation_and_etag_cas_over_netem() {
    let (s3_addr, s3_handle) = start_s3mem().await;
    let _guard = AbortGuard(vec![s3_handle]);
    let proxy = NetEmProxy::start(s3_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile {
        c2s_delay_ms: 2,
        s2c_delay_ms: 2,
        c2s_slice: 64,
        s2c_slice: 64,
        ..Default::default()
    });
    let base = proxy.http_endpoint();
    let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap();

    // 1. Invalid UTF-8 percent-escape in path -> 400 InvalidURI.
    let r = http.get(format!("{base}/b/%FF")).send().await.unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(r.text().await.unwrap().contains("InvalidURI"));

    // 2. Unsupported methods & headers -> 501 NotImplemented.
    assert_eq!(http.delete(format!("{base}/b/k")).send().await.unwrap().status(), reqwest::StatusCode::NOT_IMPLEMENTED);
    assert_eq!(http.post(format!("{base}/b/k")).send().await.unwrap().status(), reqwest::StatusCode::NOT_IMPLEMENTED);
    assert_eq!(http.post(format!("{base}/b")).send().await.unwrap().status(), reqwest::StatusCode::NOT_IMPLEMENTED);
    let r = http
        .put(format!("{base}/b/k"))
        .header("if-none-match", "\"not-star\"")
        .body("x")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::NOT_IMPLEMENTED);

    // 3. ListObjectsV2 query validation: missing list-type=2, unknown param, bad max-keys.
    assert_eq!(http.get(format!("{base}/b?prefix=a")).send().await.unwrap().status(), reqwest::StatusCode::NOT_IMPLEMENTED);
    assert_eq!(http.get(format!("{base}/b?list-type=2&unknown=1")).send().await.unwrap().status(), reqwest::StatusCode::NOT_IMPLEMENTED);
    assert_eq!(http.get(format!("{base}/b?list-type=2&max-keys=abc")).send().await.unwrap().status(), reqwest::StatusCode::BAD_REQUEST);

    // 4. If-Match on missing key -> 404 NoSuchKey.
    let r = http
        .put(format!("{base}/b/missing"))
        .header("if-match", "\"1\"")
        .body("x")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::NOT_FOUND);
    assert!(r.text().await.unwrap().contains("NoSuchKey"));

    // 5. XML metacharacters, Unicode, spaces, '+' round-trip through S3Client + raw ListObjectsV2 max-keys=0 + dual start-after & continuation-token!
    let lean = S3Client::new(&base, "b", "ak", "sk", "us-east-1").unwrap();
    let special_keys = [
        "dir/a&b<c>\"d'e",
        "dir/f sp+ace",
        "dir/z-ü-日本",
    ];
    for k in &special_keys {
        lean.create(k, Bytes::from(k.as_bytes().to_vec())).await.unwrap();
    }
    let listed: Vec<String> = lean.list("dir", "").try_collect().await.unwrap();
    assert_eq!(listed, special_keys.iter().map(|s| s.to_string()).collect::<Vec<_>>());
    for k in &special_keys {
        let (body, _) = lean.get(k).await.unwrap().unwrap();
        assert_eq!(body.as_ref(), k.as_bytes());
    }

    // max-keys=0 must return KeyCount=0 and IsTruncated=false even when keys exist.
    let xml_zero = http
        .get(format!("{base}/b?list-type=2&prefix=dir/&max-keys=0"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(xml_zero.contains("<KeyCount>0</KeyCount>"), "{xml_zero}");
    assert!(xml_zero.contains("<IsTruncated>false</IsTruncated>"), "{xml_zero}");

    // Both start-after and continuation-token supplied -> advances past max(start-after, continuation-token).
    let xml_both = http
        .get(format!("{base}/b?list-type=2&prefix=dir/&start-after=dir/a&continuation-token=dir/f%20sp%2Bace"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(xml_both.contains("<KeyCount>1</KeyCount>"), "{xml_both}");
    assert!(xml_both.contains("dir/z-ü-日本"), "{xml_both}");
}

struct CountingLog {
    inner: Arc<dyn Log>,
    ops: Arc<AtomicU64>,
}

#[async_trait]
impl Log for CountingLog {
    async fn append(&self, expected: Option<u64>, body: Bytes) -> Result<u64, AppendError> {
        self.ops.fetch_add(1, Ordering::Relaxed);
        self.inner.append(expected, body).await
    }

    async fn read(&self, from: u64, wait: Duration) -> anyhow::Result<Vec<Record>> {
        self.ops.fetch_add(1, Ordering::Relaxed);
        self.inner.read(from, wait).await
    }

    async fn trim(&self, seq: u64) -> anyhow::Result<()> {
        self.ops.fetch_add(1, Ordering::Relaxed);
        self.inner.trim(seq).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_bench_validation_writers_zero_js_snapshots_and_cancellation_cleanup() {
    // 1. Config validation errors.
    let mem_logs = || async {
        let m = || -> Arc<dyn Log> { Arc::new(MemLog::new(Duration::from_millis(1), 0.0)) };
        Ok(SqlLogs { cmd: m(), fx: m(), snap: m() })
    };
    let base_cfg = || SqlBenchConfig {
        writers: 0,
        producers: 1,
        readers: 1,
        clients: 2,
        accounts: 4,
        duration: Duration::from_millis(100),
        js: false,
        node: SqlConfig::default(),
    };
    assert!(run_sql_bench(mem_logs, SqlBenchConfig { producers: 0, ..base_cfg() }).await.is_err());
    assert!(run_sql_bench(mem_logs, SqlBenchConfig { accounts: 0, ..base_cfg() }).await.is_err());
    assert!(run_sql_bench(mem_logs, SqlBenchConfig { clients: 0, ..base_cfg() }).await.is_err());
    assert!(run_sql_bench(mem_logs, SqlBenchConfig { duration: Duration::ZERO, ..base_cfg() }).await.is_err());

    // 2. Full run with writers=0 (clients submit directly to producers), js=true, snapshot_every=4 over NetEmProxy!
    let (s2_addr, _s2_state, s2_handle) = start_mock_s2().await;
    let _srv = AbortGuard(vec![s2_handle]);
    let proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile {
        c2s_delay_ms: 2,
        s2c_delay_ms: 2,
        ..Default::default()
    });
    let base = format!("{}/v1", proxy.http_endpoint());
    let ok = run_sql_bench(
        || {
            let base = base.clone();
            async move {
                Ok(SqlLogs {
                    cmd: Arc::new(S2Log::connect_base(&base, "sqlb-cmd", "tok", false).await?),
                    fx: Arc::new(S2Log::connect_base(&base, "sqlb-fx", "tok", false).await?),
                    snap: Arc::new(S2Log::connect_base(&base, "sqlb-snap", "tok", false).await?),
                })
            }
        },
        SqlBenchConfig {
            writers: 0,
            producers: 2,
            readers: 1,
            clients: 4,
            accounts: 12,
            duration: Duration::from_millis(350),
            js: true,
            node: SqlConfig {
                epoch: Duration::from_millis(5),
                snapshot_every: 4,
                ..Default::default()
            },
        },
    )
    .await
    .unwrap();
    assert!(ok, "sql::bench with writers=0, js=true, snapshot_every=4 should pass");

    // 3. Cancellation mid-run stops all SqlNodes AND client tasks immediately (even with 30s duration).
    tokio::task::spawn_blocking(|| {
        let t_cancel = std::time::Instant::now();
        let ops = Arc::new(AtomicU64::new(0));
        let cmd_log: Arc<dyn Log> = Arc::new(CountingLog {
            inner: Arc::new(MemLog::new(Duration::from_millis(2), 0.0)),
            ops: ops.clone(),
        });
        let fx_log: Arc<dyn Log> = Arc::new(CountingLog {
            inner: Arc::new(MemLog::new(Duration::from_millis(2), 0.0)),
            ops: ops.clone(),
        });
        let snap_log: Arc<dyn Log> = Arc::new(CountingLog {
            inner: Arc::new(MemLog::new(Duration::from_millis(2), 0.0)),
            ops: ops.clone(),
        });
        let sql_rt = local_rt();
        sql_rt.block_on(async {
            let cancelled = tokio::time::timeout(
                Duration::from_millis(200),
                run_sql_bench(
                    || {
                        let (c, f, s) = (cmd_log.clone(), fx_log.clone(), snap_log.clone());
                        async move { Ok(SqlLogs { cmd: c, fx: f, snap: s }) }
                    },
                    SqlBenchConfig {
                        writers: 1,
                        producers: 1,
                        readers: 1,
                        clients: 4,
                        accounts: 6,
                        duration: Duration::from_secs(30),
                        js: false,
                        node: SqlConfig::default(),
                    },
                ),
            )
            .await;
            assert!(cancelled.is_err(), "outer timeout should cancel long sql::bench run");
            tokio::time::sleep(Duration::from_millis(120)).await;
            let ops_a = ops.load(Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(200)).await;
            let ops_b = ops.load(Ordering::Relaxed);
            assert_eq!(ops_a, ops_b, "SqlNodes leaked background polling after bench cancellation ({ops_a} -> {ops_b})");
        });
        drop(sql_rt);
        assert!(
            t_cancel.elapsed() < Duration::from_secs(3),
            "sql::bench runtime teardown took {:?} (detached spinning clients?)",
            t_cancel.elapsed()
        );

        // 4. Same cancellation + runtime teardown check for KV bench::run.
        let t_kv = std::time::Instant::now();
        let kv_ops = Arc::new(AtomicU64::new(0));
        let kv_log: Arc<dyn Log> = Arc::new(CountingLog {
            inner: Arc::new(MemLog::new(Duration::from_millis(2), 0.0)),
            ops: kv_ops.clone(),
        });
        let kv_rt = local_rt();
        kv_rt.block_on(async {
            let cancelled = tokio::time::timeout(
                Duration::from_millis(200),
                run_kv_bench(
                    || {
                        let l = kv_log.clone();
                        async move { Ok(l) }
                    },
                    KvBenchConfig {
                        writers: 2,
                        replicas: 1,
                        clients: 4,
                        accounts: 6,
                        duration: Duration::from_secs(30),
                        node: NodeConfig::default(),
                    },
                ),
            )
            .await;
            assert!(cancelled.is_err(), "outer timeout should cancel long KV bench run");
            tokio::time::sleep(Duration::from_millis(120)).await;
            let a = kv_ops.load(Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(200)).await;
            let b = kv_ops.load(Ordering::Relaxed);
            assert_eq!(a, b, "KV Nodes leaked background polling after bench cancellation ({a} -> {b})");
        });
        drop(kv_rt);
        assert!(
            t_kv.elapsed() < Duration::from_secs(3),
            "KV bench runtime teardown took {:?} (detached spinning clients?)",
            t_kv.elapsed()
        );
    })
    .await
    .unwrap();
}
