//! Wave 6 Suite 13: High-scale S3Log pagination (>1000 commands across ListObjectsV2 pages),
//! overlapping-prefix isolation, Axum HTTP SQL & KV error matrices + concurrent bursts over
//! NetEm, and raw HTTP/1.1 S3Client edge cases (`Connection: close`, 1xx Continue/Processing,
//! 204/304, EOF-delimited body, trailing garbage non-reuse, and IPv6 loopback).

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common::{NetEmControls, NetEmProfile, NetEmProxy, start_mock_s2, start_s3mem};
use serde_json::{Value as Json, json};
use sqlog::log::{AppendError, Log, Record};
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::s3log::client::S3Client;
use sqlog::s3log::{Config as S3Config, Outcome as S3Outcome, PutError, Replica, S3Log, StateMachine, Store, Submit};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::state::{Proc, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Clone, Default)]
struct SeqLedger {
    count: u64,
    sum: u64,
    last: Vec<u8>,
}

impl StateMachine for SeqLedger {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        let n: u64 = std::str::from_utf8(body).unwrap().parse().unwrap();
        self.count += 1;
        self.sum += n;
        self.last = body.to_vec();
        format!("{}:{}", self.count, self.sum).into_bytes()
    }
}

// ============================================================================
// 1. S3Log >1,000 commands pagination across ListObjectsV2 pages (Lean + ObjectStore)
// ============================================================================

/// Submits 1,150 commands (> S3's 1,000-key ListObjectsV2 page boundary) through NetEm into
/// `s3mem`, verifying that `S3Log::commands()` paginates cleanly across continuation tokens,
/// chains multiple effects (`max_batch = 400`), resolves every `wait_outcome` / `find()` across
/// all 1,150 commands, and converges bit-for-bit across both `S3Client` (Lean) and `object_store`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3log_over_1000_commands_pagination_and_multi_effect_under_netem() {
    let (s3_addr, s3_handle) = start_s3mem().await;
    let proxy = NetEmProxy::start(s3_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile { c2s_delay_ms: 1, s2c_delay_ms: 1, ..Default::default() });
    let endpoint = proxy.http_endpoint();

    let lean_store = sqlog::s3log::s3_lean(&endpoint, "sqlog", "ak", "sk", "us-east-1").unwrap();
    let obj_store = sqlog::s3log::s3(&endpoint, "sqlog", "ak", "sk", "us-east-1").unwrap();

    let cfg = S3Config {
        lag: Duration::from_millis(50),
        poll: Duration::from_millis(15),
        max_batch: 400,
    };
    let log_lean = S3Log::new(lean_store, "scale", cfg.clone());
    let log_obj = S3Log::new(obj_store, "scale", cfg);

    // Submit 1,150 commands concurrently BEFORE starting any producer so all 1,150 sit in
    // `scale/cmd/` at once — forcing multi-page ListObjectsV2 (`> 1000` keys) on the first scan!
    const TOTAL: u64 = 1_150;
    let mut names = Vec::with_capacity(TOTAL as usize);
    let mut futs = Vec::new();
    for i in 1..=TOTAL {
        let log = if i % 2 == 0 { log_lean.clone() } else { log_obj.clone() };
        futs.push(tokio::spawn(async move {
            let s = log.submit(i.to_string().into_bytes(), Duration::ZERO).await;
            match s {
                Submit::Acked(name) | Submit::Unknown(name) => (i, name),
            }
        }));
    }
    for f in futs {
        names.push(f.await.unwrap());
    }
    // Let the watermark lag elapse so every single command is below `now - lag`.
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Directly check `commands()` spans >1000 keys when max = 1500 on BOTH clients.
    let wm_target = sqlog::s3log::bound(u64::MAX >> 16);
    let listed_lean = log_lean.commands("", &wm_target, 1500).await.unwrap();
    let listed_obj = log_obj.commands("", &wm_target, 1500).await.unwrap();
    assert_eq!(listed_lean.len(), TOTAL as usize, "lean client missed commands across pages");
    assert_eq!(listed_obj, listed_lean, "object_store and lean listing differed across pages");

    // Now start 1 Lean producer + 1 ObjectStore follower and let them effect all 1,150 commands
    // across ceil(1150 / 400) = 3 effects!
    let (prod, prod_h) = Replica::start(log_lean.clone(), SeqLedger::default(), true);
    let (foll, foll_h) = Replica::start(log_obj.clone(), SeqLedger::default(), false);

    // Wait for the lexicographically largest command to be resolved on both replicas.
    let max_name = listed_lean.last().unwrap().clone();
    tokio::time::timeout(Duration::from_secs(20), async {
        let o1 = prod.wait_outcome(&max_name).await.unwrap();
        let o2 = foll.wait_outcome(&max_name).await.unwrap();
        assert_eq!(o1, o2);
        assert!(matches!(o1, S3Outcome::Ran(_)));
    })
    .await
    .expect("replicas did not effect all 1150 commands in time");

    let expected_sum: u64 = (1..=TOTAL).sum();
    assert_eq!(prod.state().count, TOTAL);
    assert_eq!(prod.state().sum, expected_sum);
    assert_eq!(foll.state().count, TOTAL);
    assert_eq!(foll.state().sum, expected_sum);
    assert_eq!(prod.stats.diverged.load(Ordering::Relaxed), 0);
    assert_eq!(foll.stats.diverged.load(Ordering::Relaxed), 0);

    let effects = log_lean.effects().await.unwrap();
    assert!(effects.len() >= 3, "expected >=3 effects for 1150 cmds with max_batch=400, got {}", effects.len());

    // Spot-check `wait_outcome` (which exercises backward `find()` across multiple effects!) on
    // early, middle, and late commands.
    for idx in [0usize, 1, 399, 400, 799, 800, 1149] {
        let name = &listed_lean[idx];
        let o_prod = prod.wait_outcome(name).await.unwrap();
        let o_foll = foll.wait_outcome(name).await.unwrap();
        assert_eq!(o_prod, o_foll, "find() disagreed at idx {idx}");
        assert!(matches!(o_prod, S3Outcome::Ran(_)), "expected Ran at idx {idx}, got {o_prod:?}");
    }

    prod_h.abort();
    foll_h.abort();
    proxy.shutdown();
    s3_handle.abort();
}

// ============================================================================
// 2. S3Log overlapping-prefix isolation (`db`, `db/sub`, `db2`) under NetEm
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3log_overlapping_prefixes_isolation_under_netem() {
    let (s3_addr, s3_handle) = start_s3mem().await;
    let proxy = NetEmProxy::start(s3_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile { c2s_delay_ms: 1, s2c_delay_ms: 1, ..Default::default() });
    let endpoint = proxy.http_endpoint();
    let store = sqlog::s3log::s3_lean(&endpoint, "shared-bucket", "ak", "sk", "us-east-1").unwrap();

    let cfg = S3Config { lag: Duration::from_millis(30), poll: Duration::from_millis(15), max_batch: 16 };
    let prefixes = [("db", 10u64, 100u64), ("db/sub", 15u64, 1000u64), ("db2", 12u64, 10_000u64)];

    let mut handles = Vec::new();
    let mut replicas = Vec::new();
    let mut last_names = Vec::new();

    for (prefix, count, base) in prefixes {
        let log = S3Log::new(store.clone(), prefix, cfg.clone());
        let (rep, h) = Replica::start(log.clone(), SeqLedger::default(), true);
        handles.push(h);
        replicas.push((prefix, count, base, rep, log.clone()));

        let mut max_name = String::new();
        for i in 1..=count {
            let val = base + i;
            let s = log.submit(val.to_string().into_bytes(), Duration::ZERO).await;
            let name = match s {
                Submit::Acked(n) | Submit::Unknown(n) => n,
            };
            if name > max_name {
                max_name = name;
            }
        }
        last_names.push(max_name);
    }

    tokio::time::sleep(Duration::from_millis(80)).await;

    for ((prefix, count, base, rep, _), max_name) in replicas.into_iter().zip(last_names) {
        let outcome = tokio::time::timeout(Duration::from_secs(10), rep.wait_outcome(&max_name))
            .await
            .expect("prefix timed out")
            .unwrap();
        assert!(matches!(outcome, S3Outcome::Ran(_)), "prefix {prefix} last cmd dead");

        let expected_sum: u64 = (1..=count).map(|i| base + i).sum();
        assert_eq!(rep.state().count, count, "prefix {prefix} saw cross-prefix commands");
        assert_eq!(rep.state().sum, expected_sum, "prefix {prefix} sum corrupted");
        assert_eq!(rep.stats.diverged.load(Ordering::Relaxed), 0);
    }

    for h in handles {
        h.abort();
    }
    proxy.shutdown();
    s3_handle.abort();
}

// ============================================================================
// 3. Axum HTTP SQL & KV Servers Error Matrix + Concurrent Burst over NetEm
// ============================================================================

/// A `Log` that always fails `append` (used to trigger KV HTTP `/txn` 503 Service Unavailable).
struct AlwaysFailAppendLog;

#[async_trait]
impl Log for AlwaysFailAppendLog {
    async fn append(&self, _expected: Option<u64>, _body: Bytes) -> Result<u64, AppendError> {
        Err(AppendError::Other(anyhow::anyhow!("injected backend failure")))
    }

    async fn read(&self, _from: u64, wait: Duration) -> anyhow::Result<Vec<Record>> {
        if !wait.is_zero() {
            tokio::time::sleep(wait.min(Duration::from_millis(50))).await;
        }
        Ok(Vec::new())
    }

    async fn trim(&self, _seq: u64) -> anyhow::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_sql_and_kv_servers_error_matrix_and_concurrent_burst_under_netem() {
    let (s2_addr, _s2_state, s2_handle) = start_mock_s2().await;
    let s2_proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    s2_proxy.controls.apply(NetEmProfile { c2s_delay_ms: 1, s2c_delay_ms: 1, ..Default::default() });
    let s2_base = format!("{}/v1", s2_proxy.http_endpoint());

    // --- SQL HTTP servers (1 producer + 1 reader) ---
    let sql_logs = Logs {
        cmd: Arc::new(S2Log::connect_base(&s2_base, "http-sql-cmd", "tok", false).await.unwrap()),
        fx: Arc::new(S2Log::connect_base(&s2_base, "http-sql-fx", "tok", false).await.unwrap()),
        snap: Arc::new(S2Log::connect_base(&s2_base, "http-sql-snap", "tok", false).await.unwrap()),
    };
    let sql_prod = SqlNode::start(sql_logs.clone(), SqlConfig { producer: true, epoch: Duration::from_millis(2), ..Default::default() });
    let sql_read = SqlNode::start(sql_logs, SqlConfig::default());

    let l_prod = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let prod_addr = l_prod.local_addr().unwrap();
    let h_sql_prod = tokio::spawn({
        let n = sql_prod.clone();
        async move { let _ = axum::serve(l_prod, sqlog::sql::server::router(n)).await; }
    })
    .abort_handle();

    let l_read = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let read_addr = l_read.local_addr().unwrap();
    let h_sql_read = tokio::spawn({
        let n = sql_read.clone();
        async move { let _ = axum::serve(l_read, sqlog::sql::server::router(n)).await; }
    })
    .abort_handle();

    let http_sql_prod_proxy = NetEmProxy::start(prod_addr, NetEmControls::clean()).await;
    let http_sql_read_proxy = NetEmProxy::start(read_addr, NetEmControls::clean()).await;
    let sql_prod_url = http_sql_prod_proxy.http_endpoint();
    let sql_read_url = http_sql_read_proxy.http_endpoint();

    let client = reqwest::Client::builder().timeout(Duration::from_secs(15)).build().unwrap();

    // Error matrix on SQL HTTP server: 404, 405, 422/400 malformed JSON, 400 invalid SQL query.
    assert_eq!(client.get(format!("{sql_prod_url}/nope")).send().await.unwrap().status().as_u16(), 404);
    assert_eq!(client.get(format!("{sql_prod_url}/txn")).send().await.unwrap().status().as_u16(), 405);
    let bad_json = client
        .post(format!("{sql_prod_url}/txn"))
        .header("content-type", "application/json")
        .body("{not-json")
        .send()
        .await
        .unwrap();
    assert!(bad_json.status().is_client_error(), "expected 4xx on malformed JSON, got {}", bad_json.status());

    let bad_q = client
        .post(format!("{sql_read_url}/query"))
        .json(&json!({ "sql": "SELECT * FROM nonexistent_tbl" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_q.status().as_u16(), 400);
    let bad_q_body: Json = bad_q.json().await.unwrap();
    assert!(bad_q_body["error"].as_str().unwrap().contains("no such table"));

    // Create schema via HTTP /txn and verify cross-node min_cmd read-your-writes barrier on /query.
    let create = client
        .post(format!("{sql_prod_url}/txn"))
        .json(&json!({
            "stmts": [
                { "sql": "CREATE TABLE acc(id INTEGER PRIMARY KEY, bal INTEGER)" },
                { "sql": "INSERT INTO acc VALUES (1, 1000), (2, 1000)" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status().as_u16(), 200);
    let create_json: Json = create.json().await.unwrap();
    assert!(create_json["outcome"]["committed"].is_object(), "create aborted: {create_json}");
    let min_cmd = create_json["cmd_seq"].as_u64().unwrap() + 1;

    // Aborted SQL syntax error via /txn returns 200 with outcome.aborted.
    let syntax_err = client
        .post(format!("{sql_prod_url}/txn"))
        .json(&json!({ "stmts": [{ "sql": "SELECT * FROM missing_tbl" }] }))
        .send()
        .await
        .unwrap();
    assert_eq!(syntax_err.status().as_u16(), 200);
    let syntax_json: Json = syntax_err.json().await.unwrap();
    assert!(syntax_json["outcome"]["aborted"]["error"].as_str().is_some());

    // Immediately query reader with `min_cmd`: must see both seeded accounts!
    let q = client
        .post(format!("{sql_read_url}/query"))
        .json(&json!({ "sql": "SELECT sum(bal) AS total FROM acc", "min_cmd": min_cmd }))
        .send()
        .await
        .unwrap();
    assert_eq!(q.status().as_u16(), 200);
    let q_json: Json = q.json().await.unwrap();
    assert_eq!(q_json["columns"], json!(["total"]));
    assert_eq!(q_json["rows"], json!([[2000]]));

    // 16-client concurrent HTTP burst (mix of SQL transfers + JS transfers + /query) conserving 2000.
    let mut workers = Vec::new();
    for w in 0..16u64 {
        let c = client.clone();
        let prod_u = sql_prod_url.clone();
        let read_u = sql_read_url.clone();
        workers.push(tokio::spawn(async move {
            let mut last_cmd = min_cmd;
            for step in 0..4u64 {
                let (from, to) = if (w + step) % 2 == 0 { (1, 2) } else { (2, 1) };
                let body = if step % 2 == 0 {
                    json!({
                        "stmts": [
                            { "sql": "UPDATE acc SET bal = bal - ?1 WHERE id = ?2", "params": [10, from] },
                            { "sql": "UPDATE acc SET bal = bal + ?1 WHERE id = ?2", "params": [10, to] }
                        ]
                    })
                } else {
                    json!({
                        "js": "db.exec('UPDATE acc SET bal = bal - ?1 WHERE id = ?2', [args.amt, args.from]); db.exec('UPDATE acc SET bal = bal + ?1 WHERE id = ?2', [args.amt, args.to]); return db.query('SELECT sum(bal) AS s FROM acc')[0].s;",
                        "args": { "amt": 5, "from": from, "to": to }
                    })
                };
                let resp = c.post(format!("{prod_u}/txn")).json(&body).send().await.unwrap();
                assert_eq!(resp.status().as_u16(), 200);
                let j: Json = resp.json().await.unwrap();
                assert!(j["outcome"]["committed"].is_object(), "burst txn aborted: {j}");
                last_cmd = last_cmd.max(j["cmd_seq"].as_u64().unwrap() + 1);

                // Read conservation invariant on the reader with min_cmd.
                let qr = c
                    .post(format!("{read_u}/query"))
                    .json(&json!({ "sql": "SELECT sum(bal) FROM acc", "min_cmd": last_cmd }))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(qr.status().as_u16(), 200);
                let qj: Json = qr.json().await.unwrap();
                assert_eq!(qj["rows"], json!([[2000]]), "money conservation violated during HTTP burst");
            }
            last_cmd
        }));
    }
    let mut final_cmd = min_cmd;
    for w in workers {
        final_cmd = final_cmd.max(w.await.unwrap());
    }
    sql_prod.wait_cmd(final_cmd).await;
    sql_read.wait_cmd(final_cmd).await;

    let st: Json = client.get(format!("{sql_prod_url}/status")).send().await.unwrap().json().await.unwrap();
    assert_eq!(st["producer"], json!(true));
    assert_eq!(st["diverged"], json!(0));
    assert!(st["effects_published"].as_u64().unwrap() >= 1);

    // --- KV HTTP server: normal + /scan prefix/limit/min_seq + 503 on failing log ---
    let kv_log: Arc<dyn Log> = Arc::new(S2Log::connect_base(&s2_base, "http-kv", "tok", false).await.unwrap());
    let kv_node = Node::start(kv_log, NodeConfig { append: AppendMode::Conditional, epoch: Duration::from_millis(2), ..Default::default() });
    let l_kv = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let kv_addr = l_kv.local_addr().unwrap();
    let h_kv = tokio::spawn({
        let n = kv_node.clone();
        async move { let _ = axum::serve(l_kv, sqlog::server::router(n)).await; }
    })
    .abort_handle();
    let http_kv_proxy = NetEmProxy::start(kv_addr, NetEmControls::clean()).await;
    let kv_url = http_kv_proxy.http_endpoint();

    let mut max_seq = 0u64;
    for (k, v) in [("item:a", 1), ("item:b", 2), ("item:c", 3), ("other:x", 9)] {
        let r = client
            .post(format!("{kv_url}/txn"))
            .json(&Proc::Put { key: k.into(), value: Value::Int(v) })
            .send()
            .await
            .unwrap();
        assert_eq!(r.status().as_u16(), 200);
        let j: Json = r.json().await.unwrap();
        max_seq = max_seq.max(j["seq"].as_u64().unwrap() + 1);
    }
    let scan: Json = client
        .get(format!("{kv_url}/scan?prefix=item:&limit=2&min_seq={max_seq}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(scan["items"].as_array().unwrap().len(), 2);
    assert_eq!(scan["items"][0][0], json!("item:a"));
    assert_eq!(scan["items"][1][0], json!("item:b"));

    let kv_status: Json = client.get(format!("{kv_url}/status")).send().await.unwrap().json().await.unwrap();
    assert_eq!(kv_status["keys"], json!(4));
    assert_eq!(kv_status["txns_applied"], json!(4));

    // Failing KV backend must return 503 Service Unavailable with error payload.
    let broken_kv = Node::start(Arc::new(AlwaysFailAppendLog), NodeConfig::default());
    let l_broken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broken_addr = l_broken.local_addr().unwrap();
    let h_broken = tokio::spawn(async move { let _ = axum::serve(l_broken, sqlog::server::router(broken_kv)).await; }).abort_handle();
    let broken_resp = client
        .post(format!("http://{broken_addr}/txn"))
        .json(&Proc::Put { key: "k".into(), value: Value::Int(1) })
        .send()
        .await
        .unwrap();
    assert_eq!(broken_resp.status().as_u16(), 503);
    let broken_json: Json = broken_resp.json().await.unwrap();
    assert!(broken_json["error"].as_str().unwrap().contains("outcome unknown"));

    sql_prod.stop();
    sql_read.stop();
    h_sql_prod.abort();
    h_sql_read.abort();
    h_kv.abort();
    h_broken.abort();
    http_sql_prod_proxy.shutdown();
    http_sql_read_proxy.shutdown();
    http_kv_proxy.shutdown();
    s2_proxy.shutdown();
    s2_handle.abort();
}

// ============================================================================
// 4. Raw HTTP/1.1 S3Client edge cases + IPv6 loopback over NetEm
// ============================================================================

/// Reads one HTTP/1.1 request (headers + Content-Length body) from a raw TCP stream.
async fn read_http_req(stream: &mut tokio::net::TcpStream) -> Option<String> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 1024];
    let head_end = loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let content_len: usize = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length").then(|| v.trim().parse::<usize>().ok()).flatten()
        })
        .unwrap_or(0);
    while buf.len() < head_end + content_len {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    Some(head)
}

/// Tests raw HTTP/1.1 protocol edge cases in `S3Client` over NetEm byte-slicing:
/// - `100 Continue` and `102 Processing` informational responses before `200 OK`
/// - `Connection: keep-alive, close` (multi-token close prevents broken pool reuse)
/// - `HTTP/1.0 200 OK` (default close)
/// - `204 No Content` and `304 Not Modified` (mapped to `PutError::Condition` on `create`)
/// - EOF-delimited body (no `Content-Length`, no `Transfer-Encoding`)
/// - Trailing garbage bytes past `Content-Length` (must NOT poison pooled connections!)
/// - IPv6 `[::1]` endpoint parsing & live request (when IPv6 loopback is available).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3client_connection_close_1xx_eof_trailing_garbage_and_ipv6_under_netem() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raw_addr = listener.local_addr().unwrap();
    let conn_count = Arc::new(AtomicUsize::new(0));
    let conn_count_srv = conn_count.clone();

    let srv = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            conn_count_srv.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                loop {
                    let Some(head) = read_http_req(&mut stream).await else { break };
                    let first_line = head.lines().next().unwrap_or("");
                    let path = first_line.split_whitespace().nth(1).unwrap_or("");

                    if path.ends_with("/multi-1xx") {
                        let resp = b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 102 Processing\r\n\r\nHTTP/1.1 200 OK\r\nETag: \"e1\"\r\nContent-Length: 5\r\n\r\nhello";
                        let _ = stream.write_all(resp).await;
                    } else if path.ends_with("/conn-close") {
                        let resp = b"HTTP/1.1 200 OK\r\nConnection: keep-alive, close\r\nETag: \"e2\"\r\nContent-Length: 6\r\n\r\nclosed";
                        let _ = stream.write_all(resp).await;
                        let _ = stream.shutdown().await;
                        break;
                    } else if path.ends_with("/http10") {
                        let resp = b"HTTP/1.0 200 OK\r\nETag: \"e3\"\r\nContent-Length: 3\r\n\r\nv10";
                        let _ = stream.write_all(resp).await;
                        let _ = stream.shutdown().await;
                        break;
                    } else if path.ends_with("/eof-body") {
                        let resp = b"HTTP/1.1 200 OK\r\nETag: \"e4\"\r\n\r\neof-delimited-payload";
                        let _ = stream.write_all(resp).await;
                        let _ = stream.shutdown().await;
                        break;
                    } else if path.ends_with("/status-204") {
                        let resp = b"HTTP/1.1 204 No Content\r\nETag: \"e204\"\r\n\r\n";
                        let _ = stream.write_all(resp).await;
                    } else if path.ends_with("/status-304") {
                        let resp = b"HTTP/1.1 304 Not Modified\r\n\r\n";
                        let _ = stream.write_all(resp).await;
                    } else if path.ends_with("/trailing-garbage") {
                        // Valid 4-byte body PLUS 7 unrequested trailing bytes; client must NOT
                        // put this connection back into its idle pool!
                        let resp = b"HTTP/1.1 200 OK\r\nETag: \"eg\"\r\nContent-Length: 4\r\n\r\ngoodGARBAGE";
                        let _ = stream.write_all(resp).await;
                        // Keep socket open briefly so only the client's `!self.inp.is_empty()` check discards it.
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        break;
                    } else {
                        let resp = b"HTTP/1.1 200 OK\r\nETag: \"ok\"\r\nContent-Length: 2\r\n\r\nok";
                        let _ = stream.write_all(resp).await;
                    }
                }
            });
        }
    })
    .abort_handle();

    let proxy = NetEmProxy::start(raw_addr, NetEmControls::clean()).await;
    // Slice responses into tiny 7-byte TCP segments to exercise incremental parsing on every edge case!
    proxy.controls.apply(NetEmProfile { s2c_slice: 7, ..Default::default() });

    let client = S3Client::new(&proxy.http_endpoint(), "bkt", "ak", "sk", "us-east-1").unwrap();

    // 1. Multiple 1xx informational responses before 200 OK (and connection stays reusable!).
    let (body, etag) = client.get("multi-1xx").await.unwrap().unwrap();
    assert_eq!((body.as_ref(), etag.as_str()), (b"hello".as_slice(), "\"e1\""));
    let c1 = conn_count.load(Ordering::SeqCst);

    // 2. 204 No Content reuses the same keep-alive connection.
    let (body, etag) = client.get("status-204").await.unwrap().unwrap();
    assert_eq!((body.as_ref(), etag.as_str()), (b"".as_slice(), "\"e204\""));
    assert_eq!(conn_count.load(Ordering::SeqCst), c1, "keep-alive connection should have been reused");

    // 3. 304 Not Modified on PUT create maps to PutError::Condition.
    assert!(matches!(client.create("status-304", Bytes::from_static(b"x")).await, Err(PutError::Condition)));

    // 4. Connection: keep-alive, close must NOT be returned to pool.
    let (body, _) = client.get("conn-close").await.unwrap().unwrap();
    assert_eq!(body.as_ref(), b"closed");
    let before_next = conn_count.load(Ordering::SeqCst);
    let (body, _) = client.get("after-close").await.unwrap().unwrap();
    assert_eq!(body.as_ref(), b"ok");
    assert!(conn_count.load(Ordering::SeqCst) > before_next, "Connection: close should force fresh dial");

    // 5. HTTP/1.0 response defaults to close.
    let (body, _) = client.get("http10").await.unwrap().unwrap();
    assert_eq!(body.as_ref(), b"v10");

    // 6. EOF-delimited body (no Content-Length / Transfer-Encoding).
    let (body, etag) = client.get("eof-body").await.unwrap().unwrap();
    assert_eq!((body.as_ref(), etag.as_str()), (b"eof-delimited-payload".as_slice(), "\"e4\""));

    // 7. Trailing garbage past Content-Length: response succeeds AND next request does not desync.
    proxy.controls.apply(NetEmProfile::default()); // deliver response + trailing garbage in one read
    let (body, _) = client.get("trailing-garbage").await.unwrap().unwrap();
    assert_eq!(body.as_ref(), b"good");
    let (body, _) = client.get("clean-after-garbage").await.unwrap().unwrap();
    assert_eq!(body.as_ref(), b"ok");

    // 8. IPv6 `[::1]` endpoint parsing & live s3mem round-trip if IPv6 loopback binds.
    if let Ok(v6_listener) = TcpListener::bind("[::1]:0").await {
        let v6_addr = v6_listener.local_addr().unwrap();
        let v6_handle = tokio::spawn(async move { let _ = sqlog::s3mem::serve(v6_listener).await; }).abort_handle();
        let v6_client = S3Client::new(&format!("http://[::1]:{}", v6_addr.port()), "v6bkt", "ak", "sk", "us-east-1").unwrap();
        let etag = v6_client.create("k/ipv6", Bytes::from_static(b"hello-v6")).await.unwrap();
        let (body, got_etag) = v6_client.get("k/ipv6").await.unwrap().unwrap();
        assert_eq!(body.as_ref(), b"hello-v6");
        assert_eq!(got_etag, etag);
        v6_handle.abort();
    }

    proxy.shutdown();
    srv.abort();
}
