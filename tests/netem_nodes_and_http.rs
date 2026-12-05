mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{patch, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use hegel::TestCase;
use hegel::generators as gs;
use serde::Deserialize;
use serde_json::{Value as JsonVal, json};
use sqlog::log::{Log, MemLog};
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::state::{Proc, Value};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep, timeout_at};

use common::{NetEmControls, NetEmProfile, NetEmProxy};

// --- Minimal in-memory S2 REST server matching `src/s2.rs` ---

#[derive(Clone)]
struct MockRecord {
    seq_num: u64,
    body: String,
    headers: Vec<(String, String)>,
}

#[derive(Default)]
struct MockStream {
    records: Vec<MockRecord>,
    trim_point: u64,
}

#[derive(Default)]
struct MockS2State {
    streams: Mutex<HashMap<String, MockStream>>,
    notify: Notify,
}

#[derive(Deserialize)]
struct CreateStreamReq {
    stream: String,
}

#[derive(Deserialize)]
struct AppendRecordReq {
    body: String,
    #[serde(default)]
    headers: Vec<(String, String)>,
}

#[derive(Deserialize)]
struct AppendReq {
    records: Vec<AppendRecordReq>,
    match_seq_num: Option<u64>,
}

#[derive(Deserialize)]
struct ReadQuery {
    seq_num: u64,
    #[serde(default = "default_count")]
    count: usize,
    #[serde(default)]
    wait: u64,
}

fn default_count() -> usize {
    1000
}

async fn s2_create_stream(
    State(st): State<Arc<MockS2State>>,
    Json(req): Json<CreateStreamReq>,
) -> StatusCode {
    let mut map = st.streams.lock().unwrap();
    match map.entry(req.stream) {
        std::collections::hash_map::Entry::Vacant(e) => {
            e.insert(MockStream::default());
            StatusCode::CREATED
        }
        std::collections::hash_map::Entry::Occupied(_) => StatusCode::CONFLICT,
    }
}

async fn s2_patch_stream() -> StatusCode {
    StatusCode::OK
}

async fn s2_append(
    State(st): State<Arc<MockS2State>>,
    Path(stream): Path<String>,
    Json(req): Json<AppendReq>,
) -> (StatusCode, Json<JsonVal>) {
    let mut map = st.streams.lock().unwrap();
    let s = map.entry(stream).or_default();
    let tail = s.records.len() as u64;
    if let Some(exp) = req.match_seq_num
        && exp != tail
    {
        return (
            StatusCode::PRECONDITION_FAILED,
            Json(json!({ "seq_num_mismatch": tail })),
        );
    }
    let start = tail;
    for rec in req.records {
        let seq = s.records.len() as u64;
        // Detect trim command record: headers == [["", base64("trim")]]
        if let [(k, v)] = rec.headers.as_slice()
            && k.is_empty()
            && B64.decode(v).ok().as_deref() == Some(b"trim")
            && let Ok(bytes) = B64.decode(&rec.body)
            && bytes.len() == 8
        {
            let target = u64::from_be_bytes(bytes.try_into().unwrap());
            s.trim_point = s.trim_point.max(target.min(seq + 1));
        }
        s.records.push(MockRecord {
            seq_num: seq,
            body: rec.body,
            headers: rec.headers,
        });
    }
    drop(map);
    st.notify.notify_waiters();
    (StatusCode::OK, Json(json!({ "start": { "seq_num": start } })))
}

async fn s2_read(
    State(st): State<Arc<MockS2State>>,
    Path(stream): Path<String>,
    Query(q): Query<ReadQuery>,
) -> (StatusCode, Json<JsonVal>) {
    // Cap long-poll wait in tests to 250ms so partitions/shutdowns stay responsive.
    let wait_dur = Duration::from_secs(q.wait).min(Duration::from_millis(250));
    let deadline = Instant::now() + wait_dur;
    loop {
        let notified = st.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let batch: Vec<JsonVal> = {
            let map = st.streams.lock().unwrap();
            let Some(s) = map.get(&stream) else {
                return (StatusCode::NOT_FOUND, Json(json!({ "error": "no such stream" })));
            };
            let from = q.seq_num.max(s.trim_point) as usize;
            s.records
                .iter()
                .skip(from)
                .take(q.count)
                .map(|r| {
                    json!({
                        "seq_num": r.seq_num,
                        "body": r.body,
                        "headers": r.headers,
                    })
                })
                .collect()
        };
        if !batch.is_empty() {
            return (StatusCode::OK, Json(json!({ "records": batch })));
        }
        if wait_dur.is_zero() || timeout_at(deadline, notified).await.is_err() {
            return (StatusCode::RANGE_NOT_SATISFIABLE, Json(json!({})));
        }
    }
}

async fn start_mock_s2() -> (SocketAddr, AbortHandle) {
    let state = Arc::new(MockS2State::default());
    let app = Router::new()
        .route("/v1/streams", post(s2_create_stream))
        .route("/v1/streams/{stream}", patch(s2_patch_stream))
        .route("/v1/streams/{stream}/records", post(s2_append).get(s2_read))
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    })
    .abort_handle();
    (addr, handle)
}

fn local_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build local tokio runtime")
}

#[hegel::test(test_cases = 16)]
fn s2log_kv_nodes_under_netem(tc: TestCase) {
    let conditional = tc.draw(gs::booleans());
    let append = if conditional { AppendMode::Conditional } else { AppendMode::Unconditional };
    let n_writers = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
    let n_ops = tc.draw(gs::integers::<usize>().min_value(4).max_value(12));
    let slice = tc.draw(gs::sampled_from(vec![0usize, 32, 128]));
    let max_term = if slice > 0 && slice < 64 { 0.004 } else { 0.06 };
    let s2c_term = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(max_term));
    let delay_ms = if slice == 0 {
        tc.draw(gs::integers::<u64>().min_value(0).max_value(4))
    } else {
        0
    };
    let do_partition = tc.draw(gs::booleans());

    let mut ops = Vec::with_capacity(n_ops);
    for _ in 0..n_ops {
        let from = tc.draw(gs::integers::<usize>().min_value(0).max_value(4));
        let to = tc.draw(gs::integers::<usize>().min_value(0).max_value(4));
        let amount = tc.draw(gs::integers::<i64>().min_value(-5).max_value(80));
        ops.push((from, to, amount));
    }

    tc.note(&format!(
        "append={append:?} writers={n_writers} ops={n_ops} slice={slice} delay={delay_ms}ms s2c_term={s2c_term:.3} partition={do_partition}"
    ));

    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_task) = start_mock_s2().await;
        let controls = NetEmControls::clean();
        let proxy = NetEmProxy::start(s2_addr, controls.clone()).await;
        let base = format!("{}/v1", proxy.http_endpoint());

        let cfg = NodeConfig {
            epoch: Duration::from_millis(2),
            append,
            ..Default::default()
        };

        let mut writers = Vec::with_capacity(n_writers);
        for _ in 0..n_writers {
            let log: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "kv", "tok", false).await.unwrap());
            writers.push(Node::start(log, cfg.clone()));
        }
        let replica_log: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "kv", "tok", false).await.unwrap());
        let replica = Node::start(replica_log, cfg);

        // Seed 5 accounts with 100 each (total = 500) before turning on chaos.
        let mut last_seq = 0;
        for i in 0..5 {
            let r = writers[0]
                .submit(Proc::Put { key: format!("a/{i}"), value: Value::Int(100) })
                .await
                .expect("seed account");
            last_seq = r.seq + 1;
        }
        replica.wait_applied(last_seq).await;

        // Enable netem impairments (including server->client connection kills = real lost ACKs!).
        controls.apply(NetEmProfile {
            c2s_delay_ms: delay_ms,
            s2c_delay_ms: delay_ms,
            c2s_slice: slice,
            s2c_slice: slice,
            s2c_terminate: s2c_term,
            ..Default::default()
        });

        let part_task = {
            let controls = controls.clone();
            tokio::spawn(async move {
                if do_partition {
                    sleep(Duration::from_millis(25)).await;
                    controls.partition();
                    sleep(Duration::from_millis(45)).await;
                    controls.heal();
                }
            })
        };

        // Run concurrent transfers across writers!
        let mut handles = Vec::new();
        for (idx, (from, to, amount)) in ops.into_iter().enumerate() {
            let w = writers[idx % writers.len()].clone();
            handles.push(tokio::spawn(async move {
                w.submit(Proc::Transfer {
                    from: format!("a/{from}"),
                    to: format!("a/{to}"),
                    amount,
                })
                .await
            }));
        }

        let _ = part_task.await;
        let mut max_ack_seq = last_seq;
        for h in handles {
            if let Ok(Ok(res)) = h.await {
                max_ack_seq = max_ack_seq.max(res.seq + 1);
            }
        }

        // Heal network and commit one final barrier transfer so every node catches up past all writes.
        controls.heal();
        let barrier = writers[0]
            .submit(Proc::Incr { key: "barrier".into(), by: 1 })
            .await
            .expect("barrier commit after heal");
        let target_seq = max_ack_seq.max(barrier.seq + 1);

        for w in &writers {
            tokio::time::timeout(Duration::from_secs(5), w.wait_applied(target_seq))
                .await
                .expect("writer catch-up timed out");
        }
        tokio::time::timeout(Duration::from_secs(5), replica.wait_applied(target_seq))
            .await
            .expect("replica catch-up timed out");

        // Verify linearizable read-your-writes on replica for the barrier key.
        let (r_seq, r_val) = replica.get("barrier", barrier.seq + 1).await;
        assert!(r_seq > barrier.seq);
        assert_eq!(r_val, Some(Value::Int(1)));

        // Verify byte-identical hashes and exact money conservation across ALL nodes!
        let want_hash = replica.with_state(|s| s.hash());
        let want_sum: i64 = replica.with_state(|s| {
            (0..5)
                .map(|i| match s.kv.get(&format!("a/{i}")) {
                    Some(Value::Int(v)) => {
                        assert!(*v >= 0, "negative balance on a/{i}: {v}");
                        *v
                    }
                    other => panic!("bad account a/{i}: {other:?}"),
                })
                .sum()
        });
        assert_eq!(want_sum, 500, "money not conserved: {want_sum} != 500");

        for (i, w) in writers.iter().enumerate() {
            assert_eq!(
                w.with_state(|s| s.hash()),
                want_hash,
                "writer {i} state hash diverged from replica"
            );
        }

        proxy.shutdown();
        s2_task.abort();
        // Give aborted tasks one tick to observe cancellation before shutting down the runtime.
        tokio::task::yield_now().await;
    });
    rt.shutdown_timeout(Duration::from_millis(50));
}

#[hegel::test(test_cases = 8)]
fn s2log_sql_nodes_with_snapshots_under_netem(tc: TestCase) {
    let n_producers = tc.draw(gs::integers::<usize>().min_value(1).max_value(2));
    let snapshot_every = tc.draw(gs::sampled_from(vec![0u64, 3, 5]));
    let use_js = tc.draw(gs::booleans());
    let n_txns = tc.draw(gs::integers::<usize>().min_value(5).max_value(10));
    let slice = tc.draw(gs::sampled_from(vec![0usize, 64, 256]));
    let s2c_term = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(0.04));
    let do_partition = tc.draw(gs::booleans());

    let mut transfers = Vec::with_capacity(n_txns);
    for _ in 0..n_txns {
        let from = tc.draw(gs::integers::<i64>().min_value(0).max_value(3));
        let to = tc.draw(gs::integers::<i64>().min_value(0).max_value(3));
        let amt = tc.draw(gs::integers::<i64>().min_value(1).max_value(120));
        transfers.push((from, to, amt));
    }

    tc.note(&format!(
        "producers={n_producers} snap_every={snapshot_every} js={use_js} txns={n_txns} slice={slice} term={s2c_term:.3} partition={do_partition}"
    ));

    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_task) = start_mock_s2().await;
        let controls = NetEmControls::clean();
        let proxy = NetEmProxy::start(s2_addr, controls.clone()).await;
        let base = format!("{}/v1", proxy.http_endpoint());

        let connect_logs = || async {
            Logs {
                cmd: Arc::new(S2Log::connect_base(&base, "sql-cmd", "tok", true).await.unwrap()),
                fx: Arc::new(S2Log::connect_base(&base, "sql-fx", "tok", true).await.unwrap()),
                snap: Arc::new(S2Log::connect_base(&base, "sql-snap", "tok", true).await.unwrap()),
            }
        };

        let mut nodes = Vec::new();
        for i in 0..n_producers {
            let cfg = SqlConfig {
                producer: true,
                epoch: Duration::from_millis(2),
                snapshot_every,
                id: Some(100 + i as u64),
                ..Default::default()
            };
            nodes.push(SqlNode::start(connect_logs().await, cfg));
        }
        let writer = SqlNode::start(
            connect_logs().await,
            SqlConfig { producer: false, epoch: Duration::from_millis(2), id: Some(200), ..Default::default() },
        );
        let reader = SqlNode::start(
            connect_logs().await,
            SqlConfig { producer: false, id: Some(300), ..Default::default() },
        );

        // Initialize schema & 4 accounts with balance 100 each (sum = 400).
        let init = writer
            .execute(SqlTxn {
                stmts: vec![
                    Stmt {
                        sql: "CREATE TABLE acct(id INTEGER PRIMARY KEY, bal INTEGER NOT NULL CHECK(bal >= 0))".into(),
                        params: vec![],
                    },
                    Stmt {
                        sql: "INSERT INTO acct VALUES (0, 100), (1, 100), (2, 100), (3, 100)".into(),
                        params: vec![],
                    },
                ],
                ..Default::default()
            })
            .await
            .expect("init schema");
        assert!(matches!(init.outcome, TxnOutcome::Committed { .. }), "init failed: {:?}", init.outcome);
        reader.wait_cmd(init.cmd_seq + 1).await;

        // Enable netem impairments on the S2 wire!
        controls.apply(NetEmProfile {
            c2s_slice: slice,
            s2c_slice: slice,
            s2c_terminate: s2c_term,
            ..Default::default()
        });

        let part_task = {
            let controls = controls.clone();
            tokio::spawn(async move {
                if do_partition {
                    sleep(Duration::from_millis(25)).await;
                    controls.partition();
                    sleep(Duration::from_millis(45)).await;
                    controls.heal();
                }
            })
        };

        let mut handles = Vec::new();
        for (i, (from, to, amt)) in transfers.into_iter().enumerate() {
            let submitter = if i % 2 == 0 { writer.clone() } else { nodes[0].clone() };
            handles.push(tokio::spawn(async move {
                let txn = if use_js {
                    SqlTxn {
                        js: Some(
                            "const r = db.query('SELECT bal FROM acct WHERE id = ?1', [args.from]); \
                             if (r[0].bal < args.amt) throw 'insufficient'; \
                             db.exec('UPDATE acct SET bal = bal - ?1 WHERE id = ?2', [args.amt, args.from]); \
                             db.exec('UPDATE acct SET bal = bal + ?1 WHERE id = ?2', [args.amt, args.to]); \
                             return r[0].bal - args.amt;"
                                .into(),
                        ),
                        args: json!({ "from": from, "to": to, "amt": amt }),
                        ..Default::default()
                    }
                } else {
                    SqlTxn {
                        stmts: vec![
                            Stmt {
                                sql: "UPDATE acct SET bal = bal - ?1 WHERE id = ?2".into(),
                                params: vec![json!(amt), json!(from)],
                            },
                            Stmt {
                                sql: "UPDATE acct SET bal = bal + ?1 WHERE id = ?2".into(),
                                params: vec![json!(amt), json!(to)],
                            },
                        ],
                        ..Default::default()
                    }
                };
                submitter.execute(txn).await
            }));
        }

        let _ = part_task.await;
        for h in handles {
            let _ = h.await;
        }

        // Heal network and execute a barrier no-op transaction.
        controls.heal();
        let barrier = writer
            .execute(SqlTxn {
                stmts: vec![Stmt { sql: "SELECT 1".into(), params: vec![] }],
                ..Default::default()
            })
            .await
            .expect("sql barrier after heal");
        assert!(matches!(barrier.outcome, TxnOutcome::Committed { .. }));

        // Also start a late-joining reader AFTER trimming/snapshots to verify restore over S2Log!
        let late_reader = SqlNode::start(
            connect_logs().await,
            SqlConfig { producer: false, id: Some(400), ..Default::default() },
        );

        let all_nodes: Vec<Arc<SqlNode>> = nodes
            .iter()
            .cloned()
            .chain([writer.clone(), reader.clone(), late_reader.clone()])
            .collect();

        // Wait for every node to apply past the barrier's cmd_seq and fx_seq.
        let target_fx = barrier.fx_seq + 1;
        for (i, n) in all_nodes.iter().enumerate() {
            tokio::time::timeout(Duration::from_secs(10), async {
                n.wait_cmd(barrier.cmd_seq + 1).await;
                n.wait_fx(target_fx).await;
            })
            .await
            .unwrap_or_else(|_| panic!("sql node {i} failed to catch up to fx {target_fx} (at {:?})", n.progress()));
        }
        // Let any in-flight snapshot announcements settle so all nodes reach the exact same fx_next.
        let max_fx = all_nodes.iter().map(|n| n.progress().fx_next).max().unwrap();
        for n in &all_nodes {
            tokio::time::timeout(Duration::from_secs(5), n.wait_fx(max_fx))
                .await
                .expect("final fx sync");
        }

        let want_digest = reader.digest();
        for (i, n) in all_nodes.iter().enumerate() {
            assert_eq!(n.stats.diverged.load(Relaxed), 0, "sql node {i} diverged!");
            assert_eq!(n.digest(), want_digest, "sql node {i} digest diverged from reader!");
            let integrity = n.query("PRAGMA integrity_check", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(integrity.rows, vec![vec![json!("ok")]], "sql node {i} failed integrity_check");
            let sum = n.query("SELECT SUM(bal), MIN(bal) FROM acct", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(sum.rows[0][0], json!(400), "sql money conservation violated on node {i}");
            assert!(sum.rows[0][1].as_i64().unwrap() >= 0, "negative SQL balance on node {i}");
        }

        for n in all_nodes {
            n.stop();
        }
        proxy.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

#[hegel::test(test_cases = 16)]
fn http_kv_and_sql_servers_under_netem(tc: TestCase) {
    let slice = tc.draw(gs::sampled_from(vec![0usize, 8, 32]));
    let delay_ms = if slice == 0 {
        tc.draw(gs::integers::<u64>().min_value(0).max_value(5))
    } else {
        0
    };
    let s2c_term = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(0.04));
    let n_writes = tc.draw(gs::integers::<usize>().min_value(3).max_value(8));
    let mut keys_and_vals = Vec::with_capacity(n_writes);
    for _ in 0..n_writes {
        let k = format!("k{}", tc.draw(gs::integers::<u8>().min_value(0).max_value(4)));
        let v = tc.draw(gs::integers::<i64>().min_value(1).max_value(20));
        let use_js = tc.draw(gs::booleans());
        keys_and_vals.push((k, v, use_js));
    }

    let rt = local_rt();
    rt.block_on(async {
        // Start KV HTTP server behind NetEmProxy.
        let kv_log: Arc<dyn Log> = Arc::new(MemLog::new(Duration::from_millis(2), 0.05));
        let kv_node = Node::start(kv_log, NodeConfig::default());
        let kv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let kv_addr = kv_listener.local_addr().unwrap();
        let kv_srv = tokio::spawn(async move {
            let _ = axum::serve(kv_listener, sqlog::server::router(kv_node)).await;
        })
        .abort_handle();

        // Start SQL HTTP server behind NetEmProxy.
        let mem = || -> Arc<dyn Log> { Arc::new(MemLog::new(Duration::from_millis(2), 0.05)) };
        let sql_node = SqlNode::start(
            Logs { cmd: mem(), fx: mem(), snap: mem() },
            SqlConfig { producer: true, ..Default::default() },
        );
        let sql_node_handle = sql_node.clone();
        let sql_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sql_addr = sql_listener.local_addr().unwrap();
        let sql_srv = tokio::spawn(async move {
            let _ = axum::serve(sql_listener, sqlog::sql::server::router(sql_node)).await;
        })
        .abort_handle();

        let controls = NetEmControls::clean();
        let kv_proxy = NetEmProxy::start(kv_addr, controls.clone()).await;
        let sql_proxy = NetEmProxy::start(sql_addr, controls.clone()).await;
        let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build().unwrap();

        let kv_base = kv_proxy.http_endpoint();
        let sql_base = sql_proxy.http_endpoint();

        // Create SQL table cleanly before enabling netem impairments.
        let r = http
            .post(format!("{sql_base}/txn"))
            .json(&json!({"stmts":[{"sql":"CREATE TABLE IF NOT EXISTS c(k TEXT PRIMARY KEY, v INTEGER CHECK(v >= 0))"}]}))
            .send()
            .await
            .expect("create table");
        assert!(r.status().is_success());

        // Now enable netem impairments on both HTTP links!
        controls.apply(NetEmProfile {
            c2s_delay_ms: delay_ms,
            s2c_delay_ms: delay_ms,
            c2s_slice: slice,
            s2c_slice: slice,
            s2c_terminate: if slice > 0 { 0.003 } else { s2c_term },
            ..Default::default()
        });

        let mut last_kv_seq = 0u64;
        let mut last_sql_cmd = 0u64;
        let mut acked_kv_keys = Vec::new();
        for (k, v, use_js) in &keys_and_vals {
            if let Ok(r) = http
                .post(format!("{kv_base}/txn"))
                .json(&json!({"op":"incr","key":k,"by":v}))
                .send()
                .await
                && r.status().is_success()
                && let Ok(body) = r.json::<JsonVal>().await
                && let Some(seq) = body.get("seq").and_then(|s| s.as_u64())
            {
                last_kv_seq = last_kv_seq.max(seq + 1);
                acked_kv_keys.push(k.clone());
            }

            let sql_payload = if *use_js {
                json!({
                    "js": "db.exec('INSERT INTO c VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = v + excluded.v', [args.k, args.v]); return args.v;",
                    "args": {"k": k, "v": v}
                })
            } else {
                json!({
                    "stmts":[{
                        "sql":"INSERT INTO c VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = v + excluded.v",
                        "params":[k, v]
                    }]
                })
            };
            if let Ok(r) = http
                .post(format!("{sql_base}/txn"))
                .json(&sql_payload)
                .send()
                .await
                && r.status().is_success()
                && let Ok(body) = r.json::<JsonVal>().await
                && let Some(cmd) = body.get("cmd_seq").and_then(|s| s.as_u64())
            {
                last_sql_cmd = last_sql_cmd.max(cmd + 1);
            }
        }

        // Also send an intentionally aborting SQL transaction under netem (violating CHECK(v >= 0)).
        let _ = http
            .post(format!("{sql_base}/txn"))
            .json(&json!({"stmts":[{"sql":"INSERT INTO c VALUES ('neg', -1)"}]}))
            .send()
            .await;

        // Heal network and verify linearizable reads, /get/{key}, /scan, /query, & /status on both servers!
        controls.heal();
        let kv_scan: JsonVal = http
            .get(format!("{kv_base}/scan?prefix=k&min_seq={last_kv_seq}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(kv_scan["seq"].as_u64().unwrap() >= last_kv_seq);

        if let Some(k) = acked_kv_keys.first() {
            let kv_get: JsonVal = http
                .get(format!("{kv_base}/get/{k}?min_seq={last_kv_seq}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert!(kv_get["value"].as_i64().unwrap() > 0, "acked key {k} missing: {kv_get}");
        }

        let kv_status: JsonVal = http
            .get(format!("{kv_base}/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(kv_status["next_seq"].as_u64().unwrap() >= last_kv_seq);

        let sql_q: JsonVal = http
            .post(format!("{sql_base}/query"))
            .json(&json!({"sql":"SELECT k, v FROM c ORDER BY k", "min_cmd": last_sql_cmd}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let rows = sql_q["rows"].as_array().expect("expected rows array");
        for row in rows {
            assert_ne!(row[0], json!("neg"), "aborted negative row should never be visible");
            assert!(row[1].as_i64().unwrap() >= 0);
        }

        let sql_status: JsonVal = http
            .get(format!("{sql_base}/status"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(sql_status["diverged"].as_u64(), Some(0));

        sql_node_handle.stop();
        kv_proxy.shutdown();
        sql_proxy.shutdown();
        kv_srv.abort();
        sql_srv.abort();
    });
    rt.shutdown_background();
}

// --- Stateful Hegel chaos machine for SqlNode over S2Log + NetEm ---

struct SqlChaosEnv {
    rt: tokio::runtime::Runtime,
    s2_task: AbortHandle,
    proxy: NetEmProxy,
    controls: NetEmControls,
    base: String,
    producers: Vec<Arc<SqlNode>>,
    writer: Arc<SqlNode>,
    reader: Arc<SqlNode>,
    late_readers: Vec<Arc<SqlNode>>,
    next_id: u64,
    last_cmd: u64,
}

impl SqlChaosEnv {
    fn new() -> Self {
        let rt = local_rt();
        let (s2_task, proxy, controls, base, producers, writer, reader, last_cmd) = rt.block_on(async {
            let (s2_addr, s2_task) = start_mock_s2().await;
            let controls = NetEmControls::clean();
            let proxy = NetEmProxy::start(s2_addr, controls.clone()).await;
            let base = format!("{}/v1", proxy.http_endpoint());

            let connect = |base: String| async move {
                Logs {
                    cmd: Arc::new(S2Log::connect_base(&base, "chaos-cmd", "tok", true).await.unwrap()),
                    fx: Arc::new(S2Log::connect_base(&base, "chaos-fx", "tok", true).await.unwrap()),
                    snap: Arc::new(S2Log::connect_base(&base, "chaos-snap", "tok", true).await.unwrap()),
                }
            };

            let p0 = SqlNode::start(
                connect(base.clone()).await,
                SqlConfig { producer: true, epoch: Duration::from_millis(2), snapshot_every: 3, id: Some(1), ..Default::default() },
            );
            let p1 = SqlNode::start(
                connect(base.clone()).await,
                SqlConfig { producer: true, epoch: Duration::from_millis(2), snapshot_every: 3, id: Some(2), ..Default::default() },
            );
            let writer = SqlNode::start(
                connect(base.clone()).await,
                SqlConfig { producer: false, epoch: Duration::from_millis(2), id: Some(10), ..Default::default() },
            );
            let reader = SqlNode::start(
                connect(base.clone()).await,
                SqlConfig { producer: false, id: Some(20), ..Default::default() },
            );

            let init = writer
                .execute(SqlTxn {
                    stmts: vec![
                        Stmt {
                            sql: "CREATE TABLE acct(id INTEGER PRIMARY KEY, bal INTEGER NOT NULL CHECK(bal >= 0))".into(),
                            params: vec![],
                        },
                        Stmt {
                            sql: "INSERT INTO acct VALUES (0, 100), (1, 100), (2, 100), (3, 100)".into(),
                            params: vec![],
                        },
                    ],
                    ..Default::default()
                })
                .await
                .expect("init sql chaos schema");
            assert!(matches!(init.outcome, TxnOutcome::Committed { .. }));
            reader.wait_cmd(init.cmd_seq + 1).await;

            (s2_task, proxy, controls, base, vec![p0, p1], writer, reader, init.cmd_seq + 1)
        });

        Self {
            rt,
            s2_task,
            proxy,
            controls,
            base,
            producers,
            writer,
            reader,
            late_readers: Vec::new(),
            next_id: 100,
            last_cmd,
        }
    }

    fn connect_logs(&self) -> Logs {
        let base = self.base.clone();
        self.rt.block_on(async move {
            Logs {
                cmd: Arc::new(S2Log::connect_base(&base, "chaos-cmd", "tok", true).await.unwrap()),
                fx: Arc::new(S2Log::connect_base(&base, "chaos-fx", "tok", true).await.unwrap()),
                snap: Arc::new(S2Log::connect_base(&base, "chaos-snap", "tok", true).await.unwrap()),
            }
        })
    }

    fn teardown_and_verify(&mut self) {
        self.controls.heal();
        let all_nodes: Vec<Arc<SqlNode>> = self
            .producers
            .iter()
            .cloned()
            .chain([self.writer.clone(), self.reader.clone()])
            .chain(self.late_readers.iter().cloned())
            .collect();

        self.rt.block_on(async {
            let barrier = tokio::time::timeout(
                Duration::from_secs(10),
                self.writer.execute(SqlTxn {
                    stmts: vec![Stmt { sql: "SELECT 1".into(), params: vec![] }],
                    ..Default::default()
                }),
            )
            .await
            .expect("sql chaos final barrier timed out")
            .expect("sql chaos final barrier failed");
            assert!(matches!(barrier.outcome, TxnOutcome::Committed { .. }));

            let target_fx = barrier.fx_seq + 1;
            for (i, n) in all_nodes.iter().enumerate() {
                tokio::time::timeout(Duration::from_secs(10), async {
                    n.wait_cmd(barrier.cmd_seq + 1).await;
                    n.wait_fx(target_fx).await;
                })
                .await
                .unwrap_or_else(|_| panic!("sql chaos node {i} stalled at {:?} (want fx {target_fx})", n.progress()));
            }
            let max_fx = all_nodes.iter().map(|n| n.progress().fx_next).max().unwrap();
            for n in &all_nodes {
                tokio::time::timeout(Duration::from_secs(5), n.wait_fx(max_fx))
                    .await
                    .expect("final sql chaos fx sync");
            }

            let want_digest = self.reader.digest();
            for (i, n) in all_nodes.iter().enumerate() {
                assert_eq!(n.stats.diverged.load(Relaxed), 0, "sql chaos node {i} diverged");
                assert_eq!(n.digest(), want_digest, "sql chaos node {i} digest mismatch");
                let ic = n.query("PRAGMA integrity_check", &[], barrier.cmd_seq + 1).await.unwrap();
                assert_eq!(ic.rows, vec![vec![json!("ok")]], "integrity_check failed on node {i}");
                let sum = n.query("SELECT SUM(bal), MIN(bal) FROM acct", &[], barrier.cmd_seq + 1).await.unwrap();
                assert_eq!(sum.rows[0][0], json!(400), "money conservation broken on node {i}");
                assert!(sum.rows[0][1].as_i64().unwrap() >= 0, "negative balance on node {i}");
            }

            for n in &all_nodes {
                n.stop();
            }
            self.proxy.shutdown();
            self.s2_task.abort();
        });
    }
}

struct SqlChaosMachine(Arc<Mutex<Option<SqlChaosEnv>>>);

impl Drop for SqlChaosMachine {
    fn drop(&mut self) {
        // Only abort early if unwinding (e.g. invariant failure or tc.assume); on normal
        // completion, `s2log_sql_stateful_chaos_machine` runs `teardown_and_verify` next.
        if std::thread::panicking()
            && let Ok(mut guard) = self.0.lock()
            && let Some(env) = guard.take()
        {
            for n in env
                .producers
                .iter()
                .chain([&env.writer, &env.reader])
                .chain(env.late_readers.iter())
            {
                n.stop();
            }
            env.proxy.shutdown();
            env.s2_task.abort();
            env.rt.shutdown_background();
        }
    }
}

#[hegel::state_machine]
impl SqlChaosMachine {
    #[rule]
    fn sql_transfer(&mut self, tc: TestCase) {
        let from = tc.draw(gs::integers::<i64>().min_value(0).max_value(3));
        let to = tc.draw(gs::integers::<i64>().min_value(0).max_value(3));
        let amt = tc.draw(gs::integers::<i64>().min_value(1).max_value(120));
        let mut guard = self.0.lock().unwrap();
        let env = guard.as_mut().unwrap();
        let w = env.writer.clone();
        let res = env.rt.block_on(async {
            tokio::time::timeout(
                Duration::from_millis(600),
                w.execute(SqlTxn {
                    stmts: vec![
                        Stmt { sql: "UPDATE acct SET bal = bal - ?1 WHERE id = ?2".into(), params: vec![json!(amt), json!(from)] },
                        Stmt { sql: "UPDATE acct SET bal = bal + ?1 WHERE id = ?2".into(), params: vec![json!(amt), json!(to)] },
                    ],
                    ..Default::default()
                }),
            )
            .await
        });
        if let Ok(Ok(r)) = res {
            env.last_cmd = env.last_cmd.max(r.cmd_seq + 1);
        }
    }

    #[rule]
    fn js_transfer(&mut self, tc: TestCase) {
        let from = tc.draw(gs::integers::<i64>().min_value(0).max_value(3));
        let to = tc.draw(gs::integers::<i64>().min_value(0).max_value(3));
        let amt = tc.draw(gs::integers::<i64>().min_value(1).max_value(120));
        let mut guard = self.0.lock().unwrap();
        let env = guard.as_mut().unwrap();
        let w = env.producers[0].clone();
        let res = env.rt.block_on(async {
            tokio::time::timeout(
                Duration::from_millis(600),
                w.execute(SqlTxn {
                    js: Some(
                        "const r = db.query('SELECT bal FROM acct WHERE id = ?1', [args.from]); \
                         if (r[0].bal < args.amt) throw 'insufficient'; \
                         db.exec('UPDATE acct SET bal = bal - ?1 WHERE id = ?2', [args.amt, args.from]); \
                         db.exec('UPDATE acct SET bal = bal + ?1 WHERE id = ?2', [args.amt, args.to]); \
                         return r[0].bal - args.amt;"
                            .into(),
                    ),
                    args: json!({ "from": from, "to": to, "amt": amt }),
                    ..Default::default()
                }),
            )
            .await
        });
        if let Ok(Ok(r)) = res {
            env.last_cmd = env.last_cmd.max(r.cmd_seq + 1);
        }
    }

    #[rule]
    fn set_netem(&mut self, tc: TestCase) {
        let slice = tc.draw(gs::sampled_from(vec![0usize, 64, 256]));
        let s2c_term = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(0.03));
        let delay_ms = if slice == 0 {
            tc.draw(gs::integers::<u64>().min_value(0).max_value(4))
        } else {
            0
        };
        let guard = self.0.lock().unwrap();
        let env = guard.as_ref().unwrap();
        env.controls.apply(NetEmProfile {
            c2s_delay_ms: delay_ms,
            s2c_delay_ms: delay_ms,
            c2s_slice: slice,
            s2c_slice: slice,
            s2c_terminate: s2c_term,
            ..Default::default()
        });
    }

    #[rule]
    fn partition_and_heal(&mut self, tc: TestCase) {
        let dur_ms = tc.draw(gs::integers::<u64>().min_value(15).max_value(50));
        let guard = self.0.lock().unwrap();
        let env = guard.as_ref().unwrap();
        env.controls.partition();
        env.rt.block_on(async { sleep(Duration::from_millis(dur_ms)).await });
        env.controls.heal();
    }

    #[rule]
    fn crash_and_replace_producer(&mut self, tc: TestCase) {
        let idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(1));
        let mut guard = self.0.lock().unwrap();
        let env = guard.as_mut().unwrap();
        env.controls.heal();
        env.producers[idx].stop();
        let id = env.next_id;
        env.next_id += 1;
        let logs = env.connect_logs();
        let replacement = env.rt.block_on(async {
            SqlNode::start(
                logs,
                SqlConfig { producer: true, epoch: Duration::from_millis(2), snapshot_every: 3, id: Some(id), ..Default::default() },
            )
        });
        env.producers[idx] = replacement;
    }

    #[rule]
    fn spawn_late_reader(&mut self, tc: TestCase) {
        let too_many = {
            let guard = self.0.lock().unwrap();
            guard.as_ref().unwrap().late_readers.len() >= 2
        };
        if too_many {
            tc.assume(false);
        }
        let mut guard = self.0.lock().unwrap();
        let env = guard.as_mut().unwrap();
        env.controls.heal();
        let id = env.next_id;
        env.next_id += 1;
        let logs = env.connect_logs();
        let r = env.rt.block_on(async {
            SqlNode::start(logs, SqlConfig { producer: false, id: Some(id), ..Default::default() })
        });
        env.late_readers.push(r);
    }

    #[invariant]
    fn no_divergence_and_money_conserved(&self, _tc: TestCase) {
        let guard = self.0.lock().unwrap();
        let env = guard.as_ref().unwrap();
        for n in env
            .producers
            .iter()
            .chain([&env.writer, &env.reader])
            .chain(env.late_readers.iter())
        {
            assert_eq!(n.stats.diverged.load(Relaxed), 0, "sql producer diverged!");
        }
        // Check reader's current snapshot (without blocking on partitioned network) always conserves money.
        let res = env.rt.block_on(env.reader.query("SELECT SUM(bal), MIN(bal) FROM acct", &[], 0)).unwrap();
        assert_eq!(res.rows[0][0], json!(400), "live SQL reader violated money conservation!");
        assert!(res.rows[0][1].as_i64().unwrap() >= 0, "live SQL reader observed negative balance!");
    }
}

#[hegel::test(test_cases = 10)]
fn s2log_sql_stateful_chaos_machine(tc: TestCase) {
    let shared = Arc::new(Mutex::new(Some(SqlChaosEnv::new())));
    hegel::stateful::machine(SqlChaosMachine(shared.clone())).steps(12).run(tc);
    let mut env = shared
        .lock()
        .unwrap()
        .take()
        .expect("SqlChaosEnv must still be live for final convergence verification");
    env.teardown_and_verify();
    env.rt.shutdown_background();
}
