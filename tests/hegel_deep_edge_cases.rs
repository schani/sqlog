//! Wave 5 Suite 11: Deep Hegel + NetEm edge-case coverage across `S3Client` (chunked
//! extensions, uppercase hex, concurrent pool + `kill_all` cross-talk stress), `SqlNode`
//! (`max_batch_bytes` splitting & `effect_target_bytes` chunking), Elle strict-serializability
//! checker (`Order::Strict`/`Session`/`Stale` + full anomaly family), `S2Log` (trim gap,
//! binary payloads, concurrent long-poll wakeups, 12-way CAS storm), and deterministic
//! simulator `hostile: true` mode.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use common::{NetEmControls, NetEmProfile, NetEmProxy, exec_sql_barrier, local_rt, rt, start_mock_s2, start_s3mem, wait_sql_quiesced};
use futures::TryStreamExt;
use hegel::generators as gs;
use serde_json::json;
use sqlog::log::{AppendError, Log};
use sqlog::s2::S2Log;
use sqlog::s3log::Store;
use sqlog::s3log::client::S3Client;
use sqlog::sim::checker::{self, Mop, Op, Order, Status};
use sqlog::sim::log::Bug;
use sqlog::sim::run::{Options as SimOptions, run_seed};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::AbortHandle;

// =========================================================================
// 1. S3Client chunked extensions, uppercase hex, empty bodies (Hegel + NetEm)
// =========================================================================

async fn read_one_http_request(stream: &mut TcpStream, buf: &mut Vec<u8>) -> std::io::Result<Option<(String, String, Vec<u8>)>> {
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let mut tmp = [0u8; 4096];
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof in headers"));
        }
        buf.extend_from_slice(&tmp[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let first = head.lines().next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("").to_string();
    let mut clen = 0usize;
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-length")
            && let Ok(n) = v.trim().parse::<usize>()
        {
            clen = n;
        }
    }
    while buf.len() < head_end + clen {
        let mut tmp = [0u8; 4096];
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof in body"));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let body = buf[head_end..head_end + clen].to_vec();
    buf.drain(..head_end + clen);
    Ok(Some((method, target, body)))
}

async fn start_chunked_edge_server() -> (SocketAddr, AbortHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else { break };
            let _ = stream.set_nodelay(true);
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                while let Ok(Some((method, target, body))) = read_one_http_request(&mut stream, &mut buf).await {
                    let resp: Vec<u8> = match (method.as_str(), target.as_str()) {
                        ("PUT", "/bkt/empty") => {
                            assert!(body.is_empty(), "expected empty PUT body");
                            b"HTTP/1.1 200 OK\r\nETag: \"empty-etag\"\r\nContent-Length: 0\r\n\r\n".to_vec()
                        }
                        ("GET", "/bkt/empty") => {
                            b"HTTP/1.1 200 OK\r\nETag: \"empty-etag\"\r\nContent-Length: 0\r\n\r\n".to_vec()
                        }
                        ("GET", "/bkt/chunked-ext") => concat!(
                            "HTTP/1.1 200 OK\r\n",
                            "Transfer-Encoding: chunked\r\n",
                            "ETag: \"ext\"\r\n\r\n",
                            "5;foo=bar;baz=\"1\"\r\nhello\r\n",
                            "A;upper=true\r\n0123456789\r\n",
                            "10\r\nabcdefghijklmnop\r\n",
                            "0;last=yes\r\n",
                            "X-Trailer-1: alpha\r\n",
                            "X-Trailer-2: beta\r\n\r\n"
                        )
                        .as_bytes()
                        .to_vec(),
                        ("GET", "/bkt/bad-te") => {
                            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\nContent-Length: 2\r\n\r\nhi".to_vec()
                        }
                        _ => b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_vec(),
                    };
                    if stream.write_all(&resp).await.is_err() {
                        break;
                    }
                    let _ = stream.flush().await;
                }
            });
        }
    })
    .abort_handle();
    (addr, handle)
}

#[hegel::test(test_cases = 20)]
fn s3client_chunked_extensions_uppercase_hex_and_empty_body_under_netem(tc: hegel::TestCase) {
    let s2c_slice = tc.draw(gs::integers::<usize>().min_value(1).max_value(48));
    let c2s_slice = tc.draw(gs::integers::<usize>().min_value(8).max_value(96));

    rt().block_on(async {
        let (srv_addr, srv_task) = start_chunked_edge_server().await;
        let ctrl = NetEmControls::clean();
        ctrl.apply(NetEmProfile { c2s_slice, s2c_slice, ..Default::default() });
        let proxy = NetEmProxy::start(srv_addr, ctrl).await;

        let client = S3Client::new(&proxy.http_endpoint(), "bkt", "ak", "sk", "us-east-1").unwrap();

        // Zero-byte PUT & GET.
        let etag = client.create("empty", Bytes::new()).await.unwrap();
        assert_eq!(etag, "\"empty-etag\"");
        assert_eq!(client.get("empty").await.unwrap(), Some((Bytes::new(), "\"empty-etag\"".into())));

        // Chunked response with chunk extensions, uppercase & lowercase hex, and multiple trailers!
        let (body, etag) = client.get("chunked-ext").await.unwrap().unwrap();
        assert_eq!(etag, "\"ext\"");
        assert_eq!(body.as_ref(), b"hello0123456789abcdefghijklmnop");

        // Unsupported Transfer-Encoding must error cleanly without panicking.
        let err = client.get("bad-te").await.unwrap_err();
        assert!(err.to_string().contains("transfer-encoding"), "unexpected err: {err}");

        // Next request on fresh socket still works cleanly!
        assert_eq!(client.get("empty").await.unwrap(), Some((Bytes::new(), "\"empty-etag\"".into())));

        proxy.shutdown();
        srv_task.abort();
    });
}

// =========================================================================
// 2. S3Client high-concurrency pool stress + kill_all() (no response cross-talk!)
// =========================================================================

#[test]
fn s3client_concurrent_pool_kill_all_stress_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s3_addr, s3_task) = start_s3mem().await;
        let ctrl = NetEmControls::clean();
        ctrl.apply(NetEmProfile { c2s_slice: 256, s2c_slice: 256, ..Default::default() });
        let proxy = NetEmProxy::start(s3_addr, ctrl.clone()).await;

        let client = Arc::new(S3Client::new(&proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap());

        // Pre-populate 48 distinct keys with unique payloads (different lengths & content).
        for i in 0..48usize {
            let key = format!("pool/k{i:03}");
            let val = format!("payload-{i:03}-{}", "a".repeat((i * 73) % 1500 + 16));
            client.create(&key, Bytes::from(val)).await.unwrap();
        }

        // Spawn a background disruptor calling `kill_all()` periodically while 24 concurrent
        // workers hammer GET, PUT, and LIST through the SAME shared S3Client connection pool!
        let stop = Arc::new(AtomicBool::new(false));
        let killer = {
            let ctrl = ctrl.clone();
            let stop = stop.clone();
            tokio::spawn(async move {
                let mut kills = 0usize;
                while !stop.load(Ordering::Relaxed) {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    ctrl.kill_all();
                    kills += 1;
                }
                kills
            })
        };

        let ok_reads = Arc::new(AtomicUsize::new(0));
        let ok_lists = Arc::new(AtomicUsize::new(0));
        let mut workers = Vec::new();
        for w in 0..24usize {
            let c = client.clone();
            let ok_r = ok_reads.clone();
            let ok_l = ok_lists.clone();
            workers.push(tokio::spawn(async move {
                for step in 0..25usize {
                    let i = (w * 7 + step) % 48;
                    let key = format!("pool/k{i:03}");
                    let want = format!("payload-{i:03}-{}", "a".repeat((i * 73) % 1500 + 16));
                    // Under kill_all(), a GET may transiently fail if reset mid-flight on the
                    // fresh retry, but if it returns Ok(Some(body)), body MUST EXACTLY match `want`
                    // (zero cross-talk between pooled sockets!).
                    if let Ok(Some((got, _))) = c.get(&key).await {
                        assert_eq!(got.as_ref(), want.as_bytes(), "response cross-talk on {key}!");
                        ok_r.fetch_add(1, Ordering::Relaxed);
                    }
                    if step % 10 == 0
                        && let Ok(keys) = c.list("pool", "").try_collect::<Vec<String>>().await
                    {
                        assert_eq!(keys.len(), 48, "corrupted LIST response under pool stress");
                        ok_l.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }

        for h in workers {
            h.await.expect("pool worker panicked");
        }
        stop.store(true, Ordering::Relaxed);
        let kills = killer.await.unwrap();
        assert!(kills >= 1, "expected kill_all disruptor to fire");
        assert!(ok_reads.load(Ordering::Relaxed) >= 100, "expected >=100 verified reads");
        assert!(ok_lists.load(Ordering::Relaxed) >= 5, "expected >=5 verified lists");

        // After stopping kills, heal and verify 100% clean reads on all 48 keys.
        ctrl.heal();
        for i in 0..48usize {
            let key = format!("pool/k{i:03}");
            let want = format!("payload-{i:03}-{}", "a".repeat((i * 73) % 1500 + 16));
            let (got, _) = client.get(&key).await.unwrap().unwrap();
            assert_eq!(got.as_ref(), want.as_bytes());
        }

        proxy.shutdown();
        s3_task.abort();
    });
}

// =========================================================================
// 3. SqlNode tiny `max_batch_bytes` & `effect_target_bytes` (Hegel + NetEm)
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

#[hegel::test(test_cases = 10)]
fn sql_max_batch_bytes_splitting_and_effect_target_bytes_hegel_under_netem(tc: hegel::TestCase) {
    let max_batch_bytes = tc.draw(gs::integers::<usize>().min_value(64).max_value(384));
    let effect_target_bytes = tc.draw(gs::integers::<usize>().min_value(1024).max_value(8192));
    let n_txns = tc.draw(gs::integers::<usize>().min_value(8).max_value(16));

    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_task) = start_mock_s2().await;
        let p0 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p1 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let pw = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        for p in [&p0, &p1, &pw] {
            p.controls.apply(NetEmProfile { c2s_slice: 256, s2c_slice: 256, ..Default::default() });
        }

        let p_cfg = SqlConfig {
            producer: true,
            snapshot_every: 0,
            epoch: Duration::from_millis(5),
            effect_target_bytes,
            ..Default::default()
        };
        let n0 = SqlNode::start(
            Logs {
                cmd: connect_s2(&p0.http_endpoint(), "cmd").await,
                fx: connect_s2(&p0.http_endpoint(), "fx").await,
                snap: connect_s2(&p0.http_endpoint(), "snap").await,
            },
            p_cfg.clone(),
        );
        let n1 = SqlNode::start(
            Logs {
                cmd: connect_s2(&p1.http_endpoint(), "cmd").await,
                fx: connect_s2(&p1.http_endpoint(), "fx").await,
                snap: connect_s2(&p1.http_endpoint(), "snap").await,
            },
            p_cfg,
        );
        let writer = SqlNode::start(
            Logs {
                cmd: connect_s2(&pw.http_endpoint(), "cmd").await,
                fx: connect_s2(&pw.http_endpoint(), "fx").await,
                snap: connect_s2(&pw.http_endpoint(), "snap").await,
            },
            SqlConfig {
                producer: false,
                snapshot_every: 0,
                epoch: Duration::from_millis(25),
                max_batch_bytes,
                ..Default::default()
            },
        );

        let init = writer
            .execute(sql_txn(vec![("CREATE TABLE kv(id INTEGER PRIMARY KEY, body TEXT NOT NULL)", vec![])]))
            .await
            .unwrap();
        assert!(matches!(init.outcome, TxnOutcome::Committed { .. }));

        // Fire `n_txns` concurrent multi-statement transactions (every 4th intentionally aborts
        // via duplicate PK after a first insert, verifying rollback atomicity!).
        let mut tasks = Vec::new();
        for i in 0..n_txns {
            let w = writer.clone();
            tasks.push(tokio::spawn(async move {
                let id = (i as i64) + 1;
                let payload = format!("row-{id}-{}", "z".repeat(400));
                if i % 4 == 3 {
                    // Insert then hit duplicate PK -> must roll back!
                    let r = w
                        .execute(sql_txn(vec![
                            ("INSERT INTO kv VALUES (?1, ?2)", vec![json!(id + 1000), json!(payload)]),
                            ("INSERT INTO kv VALUES (?1, 'dup')", vec![json!(id + 1000)]),
                        ]))
                        .await
                        .unwrap();
                    (false, r)
                } else {
                    let r = w
                        .execute(sql_txn(vec![
                            ("INSERT INTO kv VALUES (?1, ?2)", vec![json!(id), json!(payload)]),
                            ("UPDATE kv SET body = body || '-ok' WHERE id = ?1", vec![json!(id)]),
                        ]))
                        .await
                        .unwrap();
                    (true, r)
                }
            }));
        }

        let mut expected_committed = 0i64;
        for h in tasks {
            let (want_commit, r) = h.await.unwrap();
            if want_commit {
                assert!(matches!(r.outcome, TxnOutcome::Committed { .. }), "expected commit, got {:?}", r.outcome);
                expected_committed += 1;
            } else {
                assert!(matches!(r.outcome, TxnOutcome::Aborted { .. }), "expected abort, got {:?}", r.outcome);
            }
        }

        // Tiny `max_batch_bytes` MUST have forced splitting into multiple command batches!
        assert!(
            writer.stats.cmd_batches.load(Ordering::Relaxed) >= 3,
            "expected max_batch_bytes={max_batch_bytes} to split batches, got {}",
            writer.stats.cmd_batches.load(Ordering::Relaxed)
        );

        let all = [n0.clone(), n1.clone(), writer.clone()];
        let barrier = exec_sql_barrier(&writer, Duration::from_secs(10)).await;
        for n in &all {
            n.wait_cmd(barrier.cmd_seq + 1).await;
            n.wait_fx(barrier.fx_seq + 1).await;
        }
        wait_sql_quiesced(&all, &s2_state, "cmd", "fx", "snap", Duration::from_secs(10)).await;

        let want = n0.digest();
        for (idx, n) in all.iter().enumerate() {
            assert_eq!(n.stats.diverged.load(Ordering::Relaxed), 0, "node {idx} diverged");
            assert_eq!(n.digest(), want, "node {idx} digest mismatch");
            let cnt = n.query("SELECT COUNT(*) FROM kv", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(cnt.rows, vec![vec![json!(expected_committed)]]);
            let ic = n.query("PRAGMA integrity_check", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(ic.rows, vec![vec![json!("ok")]]);
        }

        for n in all {
            n.stop();
        }
        for p in [p0, p1, pw] {
            p.shutdown();
        }
        s2_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 4. Elle checker Hegel property test: Order::Strict/Session/Stale & anomalies
// =========================================================================

#[hegel::test(test_cases = 40)]
fn elle_checker_hegel_order_semantics_and_anomaly_detection(tc: hegel::TestCase) {
    let n_keys = tc.draw(gs::integers::<u64>().min_value(1).max_value(3));
    let n_txns = tc.draw(gs::integers::<usize>().min_value(3).max_value(9));
    let n_clients = tc.draw(gs::integers::<u64>().min_value(1).max_value(3));
    let n_nodes = tc.draw(gs::integers::<u64>().min_value(1).max_value(3));

    // Build a true sequential execution history with snapshots at every step, then attach
    // valid `Strict`, `Session`, and `Stale` queries, plus `Aborted` and `Unknown` txns.
    let mut snapshots: Vec<BTreeMap<u64, Vec<u64>>> = vec![BTreeMap::new()];
    let mut ops: Vec<Op> = Vec::new();
    let mut next_val = 1u64;
    let mut clock = 1u64;
    // Track per-client last committed snapshot index and per-node last shown snapshot index.
    let mut client_snap: BTreeMap<u64, usize> = BTreeMap::new();
    let mut node_snap: BTreeMap<u64, usize> = BTreeMap::new();

    for _ in 0..n_txns {
        let client = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_clients - 1));
        let node = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_nodes - 1));
        let kind = tc.draw(gs::integers::<u8>().min_value(0).max_value(5));
        let invoke = clock;
        clock += 1;

        match kind {
            // Committed read-write transaction (with 1..=3 mops, including read-your-own-writes!).
            0..=2 => {
                let mut cur = snapshots.last().unwrap().clone();
                let n_mops = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
                let mut mops = Vec::new();
                for _ in 0..n_mops {
                    let key = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
                    if tc.draw(gs::booleans()) {
                        let val = next_val;
                        next_val += 1;
                        cur.entry(key).or_default().push(val);
                        mops.push(Mop::Append { key, val });
                    } else {
                        let list = cur.get(&key).cloned().unwrap_or_default();
                        mops.push(Mop::Read { key, list: Some(list) });
                    }
                }
                snapshots.push(cur);
                let idx = snapshots.len() - 1;
                client_snap.insert(client, idx);
                let ns = node_snap.entry(node).or_insert(0);
                *ns = (*ns).max(idx);
                let complete = clock;
                clock += 1;
                ops.push(Op { client, node, txn: true, order: Order::Strict, invoke, complete, status: Status::Ok, mops });
            }
            // Aborted transaction (its appends are NEVER applied to `snapshots`).
            3 => {
                let key = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
                let val = next_val;
                next_val += 1;
                let complete = clock;
                clock += 1;
                ops.push(Op {
                    client,
                    node,
                    txn: true,
                    order: Order::Strict,
                    invoke,
                    complete,
                    status: Status::Aborted,
                    mops: vec![Mop::Append { key, val }],
                });
            }
            // Unknown transaction: randomly either fully applied or not applied at all.
            4 => {
                let key = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
                let v1 = next_val;
                let v2 = next_val + 1;
                next_val += 2;
                if tc.draw(gs::booleans()) {
                    let mut cur = snapshots.last().unwrap().clone();
                    cur.entry(key).or_default().extend([v1, v2]);
                    snapshots.push(cur);
                }
                let complete = clock;
                clock += 1;
                ops.push(Op {
                    client,
                    node,
                    txn: true,
                    order: Order::Strict,
                    invoke,
                    complete,
                    status: Status::Unknown,
                    mops: vec![Mop::Append { key, val: v1 }, Mop::Append { key, val: v2 }],
                });
            }
            // Read-only query (Strict / Session / Stale) respecting its exact order promise!
            _ => {
                let order = match tc.draw(gs::integers::<u8>().min_value(0).max_value(2)) {
                    0 => Order::Strict,
                    1 => Order::Session,
                    _ => Order::Stale,
                };
                let latest = snapshots.len() - 1;
                let min_idx = match order {
                    Order::Strict => latest,
                    Order::Session => (*client_snap.get(&client).unwrap_or(&0)).max(*node_snap.get(&node).unwrap_or(&0)),
                    Order::Stale => *node_snap.get(&node).unwrap_or(&0),
                };
                let pick = tc.draw(gs::integers::<usize>().min_value(min_idx).max_value(latest));
                node_snap.insert(node, pick);
                let key = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
                let list = snapshots[pick].get(&key).cloned().unwrap_or_default();
                let complete = clock;
                clock += 1;
                ops.push(Op {
                    client,
                    node,
                    txn: false,
                    order,
                    invoke,
                    complete,
                    status: Status::Ok,
                    mops: vec![Mop::Read { key, list: Some(list) }],
                });
            }
        }
    }

    // Final strict read across all keys so every committed write is observed in `longest`.
    let final_snap = snapshots.last().unwrap();
    let final_mops: Vec<Mop> = (0..n_keys)
        .map(|k| Mop::Read { key: k, list: Some(final_snap.get(&k).cloned().unwrap_or_default()) })
        .collect();
    ops.push(Op {
        client: 99,
        node: 99,
        txn: false,
        order: Order::Strict,
        invoke: clock,
        complete: clock + 1,
        status: Status::Ok,
        mops: final_mops,
    });

    // 1. Valid history MUST pass with 0 anomalies!
    let anomalies = checker::check(&ops);
    assert!(anomalies.is_empty(), "valid history rejected: {anomalies:?}");

    // 2. Injecting G1a (reading an aborted append) MUST be caught!
    if let Some(aborted_val) = ops.iter().find_map(|o| {
        (o.status == Status::Aborted).then(|| {
            o.mops.iter().find_map(|m| if let Mop::Append { key, val } = m { Some((*key, *val)) } else { None })
        })?
    }) {
        let mut bad = ops.clone();
        let (k, v) = aborted_val;
        let mut polluted = final_snap.get(&k).cloned().unwrap_or_default();
        polluted.push(v);
        bad.push(Op {
            client: 100,
            node: 100,
            txn: false,
            order: Order::Strict,
            invoke: clock + 2,
            complete: clock + 3,
            status: Status::Ok,
            mops: vec![Mop::Read { key: k, list: Some(polluted) }],
        });
        assert!(checker::check(&bad).iter().any(|a| a.kind == "G1a"), "checker missed G1a");
    }

    // 3. Injecting garbage-read (value nobody appended) MUST be caught!
    {
        let mut bad = ops.clone();
        let mut polluted = final_snap.get(&0).cloned().unwrap_or_default();
        polluted.push(999_999);
        bad.push(Op {
            client: 101,
            node: 101,
            txn: false,
            order: Order::Strict,
            invoke: clock + 2,
            complete: clock + 3,
            status: Status::Ok,
            mops: vec![Mop::Read { key: 0, list: Some(polluted) }],
        });
        assert!(checker::check(&bad).iter().any(|a| a.kind == "garbage-read"), "checker missed garbage-read");
    }

    // 4. Injecting partial-effect (half of an Unknown txn visible) MUST be caught!
    {
        let mut bad = ops.clone();
        let v1 = next_val;
        let v2 = next_val + 1;
        bad.push(Op {
            client: 102,
            node: 102,
            txn: true,
            order: Order::Strict,
            invoke: clock + 2,
            complete: clock + 3,
            status: Status::Unknown,
            mops: vec![Mop::Append { key: 0, val: v1 }, Mop::Append { key: 0, val: v2 }],
        });
        let mut partial = final_snap.get(&0).cloned().unwrap_or_default();
        partial.push(v1);
        bad.push(Op {
            client: 103,
            node: 103,
            txn: false,
            order: Order::Strict,
            invoke: clock + 4,
            complete: clock + 5,
            status: Status::Ok,
            mops: vec![Mop::Read { key: 0, list: Some(partial) }],
        });
        assert!(checker::check(&bad).iter().any(|a| a.kind == "partial-effect"), "checker missed partial-effect");
    }

    // 5. Injecting internal violation (txn appends v1 then reads list NOT ending in v1) MUST be caught!
    {
        let mut bad = ops.clone();
        let v1 = next_val + 10;
        let stale = final_snap.get(&0).cloned().unwrap_or_default();
        bad.push(Op {
            client: 104,
            node: 104,
            txn: true,
            order: Order::Strict,
            invoke: clock + 2,
            complete: clock + 3,
            status: Status::Ok,
            mops: vec![Mop::Append { key: 0, val: v1 }, Mop::Read { key: 0, list: Some(stale) }],
        });
        assert!(checker::check(&bad).iter().any(|a| a.kind == "internal"), "checker missed internal violation");
    }
}

// =========================================================================
// 5. S2Log trim gap, binary payloads, concurrent long-poll wakeups & CAS storm
// =========================================================================

#[test]
fn s2log_trim_gap_binary_bodies_and_concurrent_waiters_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, _s2_state, s2_task) = start_mock_s2().await;
        let ctrl = NetEmControls::clean();
        ctrl.apply(NetEmProfile { c2s_slice: 128, s2c_slice: 128, ..Default::default() });
        let proxy = NetEmProxy::start(s2_addr, ctrl).await;

        let log = connect_s2(&proxy.http_endpoint(), "edge-stream").await;

        // 1. Append 20 varied binary payloads (empty, all-zero, all-0xFF, 0..=255, 64KB blob).
        let mut expected: Vec<Bytes> = vec![
            Bytes::new(),
            Bytes::from(vec![0u8; 32]),
            Bytes::from(vec![0xFFu8; 32]),
            Bytes::from((0u8..=255).collect::<Vec<_>>()),
            Bytes::from((0..65_536usize).map(|i| (i * 31 % 251) as u8).collect::<Vec<_>>()),
        ];
        for i in 5..20usize {
            expected.push(Bytes::from(format!("rec-{i:02}")));
        }
        for (i, body) in expected.iter().enumerate() {
            let seq = log.append(Some(i as u64), body.clone()).await.unwrap();
            assert_eq!(seq, i as u64);
        }

        // 2. Trim to seq 10 -> read(0) MUST jump cleanly to seq 10 with exact payloads + command trim record!
        log.trim(10).await.unwrap();
        let after_trim = log.read(0, Duration::ZERO).await.unwrap();
        assert_eq!(after_trim[0].seq, 10, "expected trim jump to seq 10");
        for (i, want) in expected.iter().enumerate().skip(10) {
            let rec = after_trim.iter().find(|r| r.seq == i as u64).expect("missing record after trim");
            assert!(!rec.command);
            assert_eq!(&rec.body, want);
        }
        let trim_rec = after_trim.iter().find(|r| r.seq == 20).expect("missing trim command record");
        assert!(trim_rec.command, "trim record must have command=true");

        // 3. 8 concurrent long-poll readers waiting at tail=21 -> single append wakes ALL 8!
        let mut pollers = Vec::new();
        for _ in 0..8 {
            let l = log.clone();
            pollers.push(tokio::spawn(async move {
                tokio::time::timeout(Duration::from_secs(5), l.read(21, Duration::from_secs(5)))
                    .await
                    .expect("long-poll timed out")
                    .expect("long-poll errored")
            }));
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
        let wake_seq = log.append(Some(21), Bytes::from_static(b"wake-all")).await.unwrap();
        assert_eq!(wake_seq, 21);
        for h in pollers {
            let recs = h.await.unwrap();
            assert_eq!(recs.len(), 1);
            assert_eq!(recs[0].seq, 21);
            assert_eq!(recs[0].body, Bytes::from_static(b"wake-all"));
        }

        // 4. 12-way concurrent CAS storm across 5 consecutive sequence numbers!
        for (tail, round) in (22u64..).zip(0..5u64) {
            let mut racers = Vec::new();
            for r in 0..12usize {
                let l = log.clone();
                racers.push(tokio::spawn(async move {
                    l.append(Some(tail), Bytes::from(format!("r{round}-w{r}"))).await
                }));
            }
            let mut winners = 0usize;
            let mut mismatches = 0usize;
            for h in racers {
                match h.await.unwrap() {
                    Ok(seq) => {
                        assert_eq!(seq, tail);
                        winners += 1;
                    }
                    Err(AppendError::Mismatch { tail: reported }) => {
                        assert_eq!(reported, tail + 1);
                        mismatches += 1;
                    }
                    Err(AppendError::Other(e)) => panic!("unexpected CAS error: {e:#}"),
                }
            }
            assert_eq!((winners, mismatches), (1, 11), "round {round}: expected 1 winner & 11 mismatches");
        }

        // Verify all 5 CAS winners are present & unique.
        let cas_recs = log.read(22, Duration::ZERO).await.unwrap();
        let seqs: BTreeSet<u64> = cas_recs.iter().map(|r| r.seq).collect();
        assert_eq!(seqs, (22..27).collect::<BTreeSet<_>>());

        proxy.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 6. Deterministic simulator `hostile: true` mode + multi-seed determinism
// =========================================================================

#[test]
fn sim_runner_hostile_mode_and_determinism() {
    for seed in [7u64, 42, 1337] {
        let opts = SimOptions { secs: 25, bug: Bug::None, hostile: true };
        let (r, ops) = run_seed(seed, &opts);
        assert!(
            r.failures.is_empty(),
            "hostile sim seed {seed} failed: {:?}",
            r.failures
        );
        assert!(checker::check(&ops).is_empty(), "hostile sim seed {seed} checker failed");
        assert!(r.committed > 0, "seed {seed}: expected committed txns");
        assert!(r.aborted > 0, "seed {seed}: expected hostile/planned aborts");
        assert!(r.effects > 0, "seed {seed}: expected effects");
    }

    // Replaying the same hostile seed MUST produce the exact same trace hash!
    let opts = SimOptions { secs: 25, bug: Bug::None, hostile: true };
    let (a, _) = run_seed(42, &opts);
    let (b, _) = run_seed(42, &opts);
    assert_eq!(a.trace, b.trace, "hostile sim trace was non-deterministic");
}
