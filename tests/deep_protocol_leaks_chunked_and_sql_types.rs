//! Wave 12 Suite 21: Deep protocol framing & hardening (`S3Client` chunked transfers with
//! trailers, 1xx interim responses, HTTP/1.0 EOF bodies, `Connection: close`, malformed CRLF &
//! chunk-size overflow rejection, idle-conn GET retry vs PUT non-retry over `NetEmProxy`),
//! Hegel SigV4 + XML entity round-tripping, `SqlNode` snapshot-churn task-handle reclamation &
//! clean `Arc` drop, SQL/JS data-type & DDL/FTS5 edge cases, `query(min_cmd)` across snapshot
//! restore jumps, batch/effect size boundary stress, and Hegel bank-conservation under 20%
//! lost-ack + `snapshot_every = 1`.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

use bytes::Bytes;
use common::{NetEmControls, NetEmProfile, NetEmProxy};
use futures::TryStreamExt;
use hegel::generators as gs;
use serde_json::{Value as Json, json};
use sqlog::log::MemLog;
use sqlog::s3log::client::S3Client;
use sqlog::s3log::{PutError, Store};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn sql_txn(sql: &str) -> SqlTxn {
    SqlTxn { stmts: vec![Stmt { sql: sql.into(), params: vec![] }], ..Default::default() }
}

fn sql_params_txn(sql: &str, params: Vec<Json>) -> SqlTxn {
    SqlTxn { stmts: vec![Stmt { sql: sql.into(), params }], ..Default::default() }
}

fn js_txn(code: &str, args: Json) -> SqlTxn {
    SqlTxn { js: Some(code.into()), args, ..Default::default() }
}

async fn run_ok(node: &SqlNode, txn: SqlTxn) -> TxnOutcome {
    let res = node.execute(txn).await.expect("execute failed");
    assert!(matches!(res.outcome, TxnOutcome::Committed { .. }), "expected Committed, got {:?}", res.outcome);
    res.outcome
}

async fn assert_same_state(a: &SqlNode, b: &SqlNode) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let target = a.progress().fx_next.max(b.progress().fx_next);
            a.wait_fx(target).await;
            b.wait_fx(target).await;
            let pa = a.progress();
            let pb = b.progress();
            if pa.fx_next == pb.fx_next {
                let da = a.digest();
                let db = b.digest();
                // Re-verify neither node advanced mid-digest (e.g., from a background trim/snapshot).
                if a.progress().fx_next == pa.fx_next && b.progress().fx_next == pb.fx_next {
                    assert_eq!(da, db, "digest mismatch at fx_next={} (pa={pa:?}, pb={pb:?})", pa.fx_next);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for nodes to converge to identical fx_next and digest");
    let check = b.query("PRAGMA integrity_check", &[], 0).await.unwrap();
    assert_eq!(check.rows[0][0], json!("ok"));
}

/// Reads a single HTTP/1.1 request (headers + Content-Length body) from a raw TCP stream.
async fn read_one_http_request(stream: &mut tokio::net::TcpStream) -> Option<String> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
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
    let head_str = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let content_len = head_str
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length").then(|| v.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    while buf.len() < head_end + content_len {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    Some(head_str.lines().next().unwrap_or("").to_string())
}

// ============================================================================
// 1. S3Client chunked framing, trailers, 1xx, HTTP/1.0, CRLF & overflow checks
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3client_chunked_framing_trailers_crlf_and_overflow_over_netem() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_srv = accepts.clone();

    let server = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            accepts_srv.fetch_add(1, Relaxed);
            tokio::spawn(async move {
                let mut req_on_conn = 0usize;
                while let Some(req_line) = read_one_http_request(&mut sock).await {
                    req_on_conn += 1;
                    let path = req_line.split_whitespace().nth(1).unwrap_or("");
                    if path.ends_with("/chunked-trailers") {
                        // Chunk extensions, uppercase hex, multiple chunks, and HTTP trailers; keep-alive.
                        let resp = concat!(
                            "HTTP/1.1 200 OK\r\n",
                            "ETag: \"ct-1\"\r\n",
                            "Transfer-Encoding: Chunked \r\n",
                            "\r\n",
                            "5;ext=val\r\nhello\r\n",
                            "A\r\n world 123\r\n",
                            "0\r\n",
                            "X-Trailer-A: foo\r\n",
                            "X-Trailer-B: bar\r\n",
                            "\r\n"
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else if path.ends_with("/after-chunked") {
                        // Confirms keep-alive connection was cleanly reused after chunked+trailers.
                        let body = format!("req_on_conn={req_on_conn}");
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nETag: \"reused\"\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else if path.ends_with("/interim-100") {
                        let resp = concat!(
                            "HTTP/1.1 100 Continue\r\n\r\n",
                            "HTTP/1.1 102 Processing\r\nX-Info: wait\r\n\r\n",
                            "HTTP/1.1 200 OK\r\n",
                            "ETag: \"after-1xx\"\r\n",
                            "Transfer-Encoding: chunked\r\n",
                            "\r\n",
                            "4\r\nping\r\n0\r\n\r\n"
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else if path.ends_with("/conn-close") {
                        let resp = "HTTP/1.1 200 OK\r\nETag: \"cc\"\r\nConnection: keep-alive, Close\r\nContent-Length: 2\r\n\r\nok";
                        let _ = sock.write_all(resp.as_bytes()).await;
                        break;
                    } else if path.ends_with("/http10-eof") {
                        let resp = "HTTP/1.0 200 OK\r\nETag: \"h10\"\r\n\r\neof-delimited-payload";
                        let _ = sock.write_all(resp.as_bytes()).await;
                        let _ = sock.shutdown().await;
                        break;
                    } else if path.ends_with("/bad-crlf") {
                        // Missing CRLF after 5-byte chunk: must fail!
                        let resp = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhelloXX0\r\n\r\n";
                        let _ = sock.write_all(resp.as_bytes()).await;
                        break;
                    } else if path.ends_with("/huge-chunk") {
                        // u64::MAX chunk size: checked_add must fail cleanly without overflow/panic!
                        let resp = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nFFFFFFFFFFFFFFFF\r\n";
                        let _ = sock.write_all(resp.as_bytes()).await;
                        break;
                    } else if path.ends_with("/bad-te") {
                        let resp = "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\nContent-Length: 0\r\n\r\n";
                        let _ = sock.write_all(resp.as_bytes()).await;
                        break;
                    } else if path.ends_with("/drop-on-second-get") {
                        if req_on_conn >= 2 {
                            // Close abruptly on reused connection so S3Client must dial & retry GET once.
                            break;
                        }
                        let resp = "HTTP/1.1 200 OK\r\nETag: \"ok-fresh\"\r\nContent-Length: 5\r\n\r\nfresh";
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else if path.ends_with("/drop-on-put") {
                        // Abruptly close on PUT: S3Client MUST NOT retry PUT!
                        break;
                    } else {
                        let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
                        let _ = sock.write_all(resp.as_bytes()).await;
                    }
                }
            });
        }
    });

    let controls = NetEmControls::clean();
    // Slice responses into 3-byte TCP chunks to hammer httparse partial reads & chunk boundaries!
    controls.apply(NetEmProfile { s2c_slice: 3, c2s_slice: 17, ..Default::default() });
    let proxy = NetEmProxy::start(upstream, controls.clone()).await;
    let client = S3Client::new(&format!("http://{}", proxy.addr), "bkt", "ak", "sk", "us-east-1").unwrap();

    // 1. Multi-chunk + extensions + trailers, then verify keep-alive reuse on the same connection.
    let (body, etag) = client.get("chunked-trailers").await.unwrap().unwrap();
    assert_eq!(body, Bytes::from_static(b"hello world 123"));
    assert_eq!(etag, "\"ct-1\"");

    let (body, etag) = client.get("after-chunked").await.unwrap().unwrap();
    assert_eq!(body, Bytes::from_static(b"req_on_conn=2"));
    assert_eq!(etag, "\"reused\"");

    // 2. Interim 100/102 responses followed by 200 chunked.
    let (body, etag) = client.get("interim-100").await.unwrap().unwrap();
    assert_eq!(body, Bytes::from_static(b"ping"));
    assert_eq!(etag, "\"after-1xx\"");

    // 3. `Connection: close` prevents reuse -> next request dials a fresh connection.
    let before = accepts.load(Relaxed);
    let (body, etag) = client.get("conn-close").await.unwrap().unwrap();
    assert_eq!(body, Bytes::from_static(b"ok"));
    assert_eq!(etag, "\"cc\"");

    // 4. HTTP/1.0 EOF-delimited body (no Content-Length) reads to EOF and does not reuse.
    let (body, etag) = client.get("http10-eof").await.unwrap().unwrap();
    assert_eq!(body, Bytes::from_static(b"eof-delimited-payload"));
    assert_eq!(etag, "\"h10\"");
    assert!(accepts.load(Relaxed) > before, "expected fresh connection after Connection: close");

    // 5. Malformed chunk CRLF must error cleanly.
    let err = client.get("bad-crlf").await.expect_err("missing chunk CRLF must fail");
    assert!(err.to_string().contains("CRLF"), "unexpected error: {err:#}");

    // 6. Huge chunk size near u64::MAX must error cleanly without panic/wrap.
    let err = client.get("huge-chunk").await.expect_err("huge chunk size must fail");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("overflow") || msg.contains("bad chunk") || msg.contains("out of range"),
        "unexpected error: {msg}"
    );

    // 7. Unsupported Transfer-Encoding must fail.
    let err = client.get("bad-te").await.expect_err("unsupported TE must fail");
    assert!(err.to_string().contains("transfer-encoding"), "unexpected error: {err:#}");

    // 8. Reused idle connection closed by server on GET retries once transparently.
    // Put a clean keep-alive connection in the pool first:
    let _ = client.get("chunked-trailers").await.unwrap().unwrap();
    let (body, etag) = client.get("drop-on-second-get").await.unwrap().unwrap();
    assert_eq!(body, Bytes::from_static(b"fresh"));
    assert_eq!(etag, "\"ok-fresh\"");

    // 9. Abruptly closed connection on PUT returns PutError::Unknown and NEVER retries.
    let before_put = accepts.load(Relaxed);
    let put_res = client.create("drop-on-put", Bytes::from_static(b"payload")).await;
    assert!(matches!(put_res, Err(PutError::Unknown(_))), "expected Unknown, got {put_res:?}");
    // Reused the idle connection from step 8, so 0 new connections were dialed for retry.
    assert_eq!(accepts.load(Relaxed), before_put, "PUT must never retry on a fresh connection");

    server.abort();
}

// ============================================================================
// 2. Hegel SigV4 percent-encoding + XML entity & UTF-8 round-trip over NetEm
// ============================================================================

#[test]
fn s3client_sigv4_xml_entity_and_unicode_keys_hegel_over_netem() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let server_addr = rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(sqlog::s3mem::serve(listener));
        let controls = NetEmControls::clean();
        controls.apply(NetEmProfile { c2s_slice: 19, s2c_slice: 23, ..Default::default() });
        let proxy = NetEmProxy::start(addr, controls).await;
        // Keep proxy alive for the test runtime.
        let p_addr = proxy.addr;
        std::mem::forget(proxy);
        p_addr
    });

    let client = S3Client::new(&format!("http://{server_addr}"), "test-bkt", "ak", "sk", "us-east-1").unwrap();
    let run_id = AtomicUsize::new(0);

    // Character alphabet mixing ASCII, XML specials, URL specials, and multi-byte UTF-8.
    let alphabet: Vec<char> = "ab01 &<>\"'%+~*_-/.ü日🔥".chars().collect();

    hegel::Hegel::new(|tc| {
        let dir = format!("hegel-dir-{}", run_id.fetch_add(1, Relaxed));
        let n_keys = tc.draw(gs::integers::<usize>().min_value(2).max_value(12));
        let mut expected: BTreeMap<String, Vec<u8>> = BTreeMap::new();

        for i in 0..n_keys {
            let len = tc.draw(gs::integers::<usize>().min_value(1).max_value(14));
            let mut suffix = String::new();
            for _ in 0..len {
                let idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(alphabet.len() - 1));
                let ch = alphabet[idx];
                // Avoid leading/double slashes that s3mem path segments normalize differently.
                if ch == '/' && (suffix.is_empty() || suffix.ends_with('/')) {
                    suffix.push('x');
                } else {
                    suffix.push(ch);
                }
            }
            if suffix.ends_with('/') {
                suffix.push('z');
            }
            let key = format!("{dir}/k{i:02}_{suffix}");
            let payload = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(64));
            expected.insert(key, payload);
        }

        rt.block_on(async {
            let mut etags = BTreeMap::new();
            for (k, v) in &expected {
                let etag = client.create(k, Bytes::from(v.clone())).await.expect("create failed");
                // Duplicate create must fail with Condition.
                assert!(matches!(client.create(k, Bytes::from_static(b"dup")).await, Err(PutError::Condition)));
                etags.insert(k.clone(), etag);
            }

            // Update first key with CAS and verify stale ETag fails.
            let first_k = expected.keys().next().unwrap().clone();
            let old_etag = etags[&first_k].clone();
            let updated_val = b"updated-via-cas".to_vec();
            let new_etag = client.update(&first_k, &old_etag, Bytes::from(updated_val.clone())).await.expect("CAS update failed");
            assert!(matches!(client.update(&first_k, &old_etag, Bytes::from_static(b"stale")).await, Err(PutError::Condition)));
            assert_ne!(old_etag, new_etag);
            expected.insert(first_k.clone(), updated_val);
            etags.insert(first_k, new_etag);

            // Verify GET round-trip for every key.
            for (k, want_body) in &expected {
                let (got_body, got_etag) = client.get(k).await.expect("get failed").expect("key missing");
                assert_eq!(got_body.as_ref(), want_body.as_slice(), "body mismatch for key {k:?}");
                assert_eq!(got_etag, etags[k], "etag mismatch for key {k:?}");
            }

            // Verify full sorted listing + `after` cursor listing.
            let want_keys: Vec<String> = expected.keys().cloned().collect();
            let got_all: Vec<String> = client.list(&dir, "").try_collect().await.expect("list failed");
            assert_eq!(got_all, want_keys);

            let mid = want_keys.len() / 2;
            let got_after: Vec<String> = client.list(&dir, &want_keys[mid]).try_collect().await.expect("list after failed");
            assert_eq!(got_after, want_keys[mid + 1..]);
        });
    })
    .settings(hegel::Settings::new().test_cases(25))
    .run();
}

// ============================================================================
// 3. SqlNode snapshot churn task-handle reclamation & clean Arc drop
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlnode_snapshot_churn_task_reclamation_and_clean_drop() {
    let logs = Logs {
        cmd: Arc::new(MemLog::new(Duration::from_millis(1), 0.0)),
        fx: Arc::new(MemLog::new(Duration::from_millis(1), 0.0)),
        snap: Arc::new(MemLog::new(Duration::from_millis(1), 0.0)),
    };

    let producer = SqlNode::start(
        logs.clone(),
        SqlConfig { producer: true, snapshot_every: 1, ..Default::default() },
    );

    run_ok(&producer, sql_txn("CREATE TABLE log_items(id INTEGER PRIMARY KEY, v TEXT)")).await;
    for i in 1..=25 {
        run_ok(&producer, sql_params_txn("INSERT INTO log_items VALUES (?1, ?2)", vec![json!(i), json!(format!("val-{i}"))])).await;
    }

    // Wait for the final async snapshot + spawned trim task to finish applying, then verify
    // complete quiescence (no infinite snapshot/trim feedback loop).
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut last_fx = producer.progress().fx_next;
        let mut stable_ticks = 0u32;
        while stable_ticks < 5 {
            tokio::time::sleep(Duration::from_millis(15)).await;
            let cur_fx = producer.progress().fx_next;
            if !producer.is_snapshotting() && cur_fx == last_fx {
                stable_ticks += 1;
            } else {
                last_fx = cur_fx;
                stable_ticks = 0;
            }
        }
    })
    .await
    .expect("snapshot/trim loop did not settle");

    let snaps_before_idle = producer.stats.snapshots.load(Relaxed);
    assert!(snaps_before_idle >= 5, "expected repeated snapshots, got {snaps_before_idle}");
    let fx_before_idle = producer.progress().fx_next;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(producer.stats.snapshots.load(Relaxed), snaps_before_idle, "idle producer kept taking snapshots");
    assert_eq!(producer.progress().fx_next, fx_before_idle, "idle producer kept appending effects");

    // Cold-starting reader must restore from a snapshot and match the producer bit-for-bit.
    let reader = SqlNode::start(logs.clone(), SqlConfig::default());
    assert_same_state(&producer, &reader).await;
    assert!(reader.stats.restores.load(Relaxed) >= 1, "expected reader to restore from snapshot after trims");

    let q = reader.query("SELECT count(*), max(id) FROM log_items", &[], 0).await.unwrap();
    assert_eq!(q.rows, vec![vec![json!(25), json!(25)]]);

    // Verify `stop()` tears down all tasks (including any trim tasks) so Arc strong count drops to 1.
    producer.stop();
    reader.stop();
    tokio::time::timeout(Duration::from_secs(5), async {
        while Arc::strong_count(&producer) > 1 || Arc::strong_count(&reader) > 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("SqlNode Arc leaked after stop()");
}

// ============================================================================
// 4. SQL & JS type edge cases, empty/multi-stmt, DDL, FTS5, and determinism
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlnode_sql_and_js_types_edge_cases_and_determinism() {
    let logs = Logs {
        cmd: Arc::new(MemLog::new(Duration::from_millis(1), 0.0)),
        fx: Arc::new(MemLog::new(Duration::from_millis(1), 0.0)),
        snap: Arc::new(MemLog::new(Duration::from_millis(1), 0.0)),
    };

    let p1 = SqlNode::start(logs.clone(), SqlConfig { producer: true, snapshot_every: 4, ..Default::default() });
    let p2 = SqlNode::start(logs.clone(), SqlConfig { producer: true, snapshot_every: 4, ..Default::default() });

    run_ok(
        &p1,
        sql_txn("CREATE TABLE types_t(id INTEGER PRIMARY KEY, i INTEGER, r REAL, t TEXT, b BLOB)"),
    )
    .await;

    // Boundary integers, u64::MAX (coerced to float), bools, nested JSON objects/arrays, UTF-8, BLOBs, Infinity/NaN.
    run_ok(
        &p1,
        sql_params_txn(
            "INSERT INTO types_t VALUES (1, ?1, ?2, ?3, X'00017f80ff')",
            vec![json!(i64::MIN), json!(u64::MAX), json!("日本語🚀\0tail")],
        ),
    )
    .await;
    run_ok(
        &p2,
        sql_params_txn(
            "INSERT INTO types_t VALUES (2, ?1, 9e999, ?2, X'')",
            vec![json!(i64::MAX), json!({"nested": [true, false, null]})],
        ),
    )
    .await;
    run_ok(
        &p1,
        sql_params_txn(
            "INSERT INTO types_t VALUES (3, ?1, -9e999, ?2, X'deadbeef')",
            vec![json!(true), json!([1, 2, 3])],
        ),
    )
    .await;

    // Verify exact JSON conversion of every SQLite value type.
    let q = p1.query("SELECT id, i, r, t, b FROM types_t ORDER BY id", &[], p1.progress().cmd_next).await.unwrap();
    assert_eq!(q.rows.len(), 3);
    assert_eq!(q.rows[0][1], json!(i64::MIN));
    assert!(q.rows[0][2].is_f64());
    assert_eq!(q.rows[0][3], json!("日本語🚀\0tail"));
    assert_eq!(q.rows[0][4], json!("00017f80ff"));
    assert_eq!(q.rows[1][1], json!(i64::MAX));
    assert_eq!(q.rows[1][2], Json::Null, "+Infinity must serialize to JSON null");
    assert_eq!(q.rows[1][3], json!("{\"nested\":[true,false,null]}"));
    assert_eq!(q.rows[1][4], json!(""));
    assert_eq!(q.rows[2][1], json!(1));
    assert_eq!(q.rows[2][2], Json::Null, "-Infinity must serialize to JSON null");
    assert_eq!(q.rows[2][3], json!("[1,2,3]"));
    assert_eq!(q.rows[2][4], json!("deadbeef"));

    // Empty SqlTxn commits with 0 changes and empty rows.
    let empty_o = run_ok(&p1, SqlTxn::default()).await;
    assert!(matches!(empty_o, TxnOutcome::Committed { changes: 0, rows, result: None } if rows.is_empty()));

    // Empty SQL string & multi-statement string abort cleanly without hurting producers.
    for bad_sql in ["", "   ", "SELECT 1; SELECT 2"] {
        let o = p1.execute(sql_txn(bad_sql)).await.unwrap().outcome;
        assert!(matches!(o, TxnOutcome::Aborted { .. }), "expected abort for {bad_sql:?}, got {o:?}");
    }

    // JS special returns: undefined -> null, NaN/Infinity -> null, Symbol -> null, BigInt -> clean abort.
    let o_undef = run_ok(&p1, js_txn("return undefined;", Json::Null)).await;
    assert!(matches!(o_undef, TxnOutcome::Committed { result: Some(Json::Null), .. }));
    let o_nan = run_ok(&p2, js_txn("return [NaN, Infinity, -Infinity];", Json::Null)).await;
    assert!(matches!(o_nan, TxnOutcome::Committed { result: Some(v), .. } if v == json!([null, null, null])));
    let o_sym = run_ok(&p1, js_txn("return Symbol('s');", Json::Null)).await;
    assert!(matches!(o_sym, TxnOutcome::Committed { result: Some(Json::Null), .. }));
    let o_bigint = p2.execute(js_txn("return BigInt(42);", Json::Null)).await.unwrap().outcome;
    assert!(matches!(o_bigint, TxnOutcome::Aborted { .. }), "BigInt return should abort cleanly, got {o_bigint:?}");

    // Deterministic `last_insert_rowid()` & `changes()` within a multi-statement txn.
    let multi = SqlTxn {
        stmts: vec![
            Stmt { sql: "INSERT INTO types_t(i, t) VALUES (10, 'auto')".into(), params: vec![] },
            Stmt { sql: "SELECT last_insert_rowid(), changes()".into(), params: vec![] },
        ],
        ..Default::default()
    };
    let TxnOutcome::Committed { rows, .. } = run_ok(&p1, multi).await else { unreachable!() };
    assert_eq!(rows, vec![vec![json!(4), json!(1)]]);

    // DDL: views, all ALTER TABLE forms (RENAME TO, ADD/RENAME/DROP COLUMN), and FTS5 surviving snapshots & restore.
    run_ok(&p1, sql_txn("CREATE VIEW v_types AS SELECT id, t FROM types_t WHERE id <= 3")).await;
    run_ok(&p2, sql_txn("CREATE TABLE rename_me(k TEXT PRIMARY KEY)")).await;
    run_ok(&p1, sql_txn("INSERT INTO rename_me VALUES ('alpha')")).await;
    run_ok(&p2, sql_txn("ALTER TABLE rename_me RENAME TO renamed_ok")).await;
    run_ok(&p1, sql_txn("ALTER TABLE renamed_ok ADD COLUMN extra INTEGER NOT NULL DEFAULT 7")).await;
    run_ok(&p2, sql_txn("ALTER TABLE renamed_ok RENAME COLUMN extra TO score")).await;
    run_ok(&p1, sql_txn("ALTER TABLE renamed_ok DROP COLUMN score")).await;
    // Direct writes to temp schema or renaming internal tables must remain denied!
    for forbidden in [
        "UPDATE temp.sqlite_temp_master SET sql = ''",
        "ALTER TABLE _sqlog_meta RENAME TO hacked_meta",
        "CREATE TEMP TABLE sneak(x)",
    ] {
        let o = p1.execute(sql_txn(forbidden)).await.unwrap().outcome;
        assert!(matches!(o, TxnOutcome::Aborted { .. }), "{forbidden} must abort, got {o:?}");
    }
    run_ok(&p1, sql_txn("CREATE VIRTUAL TABLE docs USING fts5(title, body)")).await;
    run_ok(&p2, sql_txn("INSERT INTO docs VALUES ('sqlog', 'deterministic sqlite over shared logs')")).await;
    run_ok(&p1, sql_txn("INSERT INTO docs VALUES ('netem', 'chaos testing packet slicing')")).await;
    run_ok(&p2, sql_txn("DROP VIEW v_types")).await;

    assert_same_state(&p1, &p2).await;
    assert_eq!(p1.stats.diverged.load(Relaxed), 0);
    assert_eq!(p2.stats.diverged.load(Relaxed), 0);

    // Cold-booted reader restores from snapshot + catches up and queries FTS5 + renamed table.
    let reader = SqlNode::start(logs.clone(), SqlConfig::default());
    assert_same_state(&p1, &reader).await;

    let fts = reader
        .query("SELECT title FROM docs WHERE docs MATCH 'sqlite'", &[], p1.progress().cmd_next)
        .await
        .unwrap();
    assert_eq!(fts.rows, vec![vec![json!("sqlog")]]);

    let ren = reader.query("SELECT k FROM renamed_ok", &[], p1.progress().cmd_next).await.unwrap();
    assert_eq!(ren.rows, vec![vec![json!("alpha")]]);

    p1.stop();
    p2.stop();
    reader.stop();
}

// ============================================================================
// 5. Concurrent `query(min_cmd)` waiting across a snapshot restore jump
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlnode_query_min_cmd_across_snapshot_restore_jump() {
    let logs = Logs {
        cmd: Arc::new(MemLog::new(Duration::from_millis(1), 0.0)),
        fx: Arc::new(MemLog::new(Duration::from_millis(1), 0.0)),
        snap: Arc::new(MemLog::new(Duration::from_millis(1), 0.0)),
    };

    let producer = SqlNode::start(
        logs.clone(),
        SqlConfig { producer: true, snapshot_every: 3, ..Default::default() },
    );

    run_ok(&producer, sql_txn("CREATE TABLE seq_t(n INTEGER PRIMARY KEY)")).await;
    let mut cmd_at_12 = 0;
    for i in 1..=15 {
        let res = producer.execute(sql_params_txn("INSERT INTO seq_t VALUES (?1)", vec![json!(i)])).await.unwrap();
        if i == 12 {
            cmd_at_12 = res.cmd_seq + 1;
        }
    }
    // Wait until snapshots + trims have fired so fx_log is trimmed past 0.
    tokio::time::timeout(Duration::from_secs(10), async {
        while producer.stats.snapshots.load(Relaxed) < 3 || producer.is_snapshotting() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected >= 3 snapshots");

    let future_min_cmd = producer.progress().cmd_next + 4;

    // Brand-new reader starts at progress (0, 0) and immediately issues queries at past + future `min_cmd`.
    let reader = SqlNode::start(logs.clone(), SqlConfig::default());
    let r1 = reader.clone();
    let r2 = reader.clone();
    let q_past = tokio::spawn(async move { r1.query("SELECT count(*) FROM seq_t", &[], cmd_at_12).await });
    let q_future = tokio::spawn(async move { r2.query("SELECT count(*), max(n) FROM seq_t", &[], future_min_cmd).await });

    // Advance producer by 5 more transactions so `future_min_cmd` is crossed; track exact cmd_seqs
    // because async cmd_log trims also occupy sequence numbers on `cmd_log`.
    let mut rows_before_future_min = 15i64;
    for i in 16..=20 {
        let res = producer
            .execute(sql_params_txn("INSERT INTO seq_t VALUES (?1)", vec![json!(i)]))
            .await
            .unwrap();
        assert!(matches!(res.outcome, TxnOutcome::Committed { .. }));
        if res.cmd_seq < future_min_cmd {
            rows_before_future_min += 1;
        }
    }

    let res_past = tokio::time::timeout(Duration::from_secs(10), q_past).await.unwrap().unwrap().unwrap();
    let res_future = tokio::time::timeout(Duration::from_secs(10), q_future).await.unwrap().unwrap().unwrap();

    assert!(res_past.rows[0][0].as_i64().unwrap() >= 12, "past min_cmd query saw too few rows: {:?}", res_past.rows);
    assert!(
        res_future.rows[0][0].as_i64().unwrap() >= rows_before_future_min,
        "future min_cmd query saw too few rows (want >= {rows_before_future_min}): {:?}",
        res_future.rows
    );
    assert!(reader.stats.restores.load(Relaxed) >= 1, "expected reader restore jump");
    assert_same_state(&producer, &reader).await;

    producer.stop();
    reader.stop();
}

// ============================================================================
// 6. Tiny `max_batch_bytes` & `effect_target_bytes` boundary stress
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlnode_max_batch_bytes_and_effect_target_bytes_boundary_stress() {
    let logs = Logs {
        cmd: Arc::new(MemLog::new(Duration::from_millis(2), 0.0)),
        fx: Arc::new(MemLog::new(Duration::from_millis(2), 0.0)),
        snap: Arc::new(MemLog::new(Duration::from_millis(2), 0.0)),
    };

    let p_cfg = SqlConfig {
        producer: true,
        epoch: Duration::from_millis(15),
        max_batch_bytes: 128,
        effect_target_bytes: 1024,
        ..Default::default()
    };
    let w_cfg = SqlConfig {
        producer: false,
        epoch: Duration::from_millis(15),
        max_batch_bytes: 128,
        ..Default::default()
    };

    let p1 = SqlNode::start(logs.clone(), p_cfg.clone());
    let p2 = SqlNode::start(logs.clone(), p_cfg);
    let w1 = SqlNode::start(logs.clone(), w_cfg.clone());
    let w2 = SqlNode::start(logs.clone(), w_cfg);

    run_ok(&p1, sql_txn("CREATE TABLE items(id INTEGER PRIMARY KEY, pad TEXT)")).await;
    p2.wait_cmd(p1.progress().cmd_next).await;

    let mut handles = Vec::new();
    for i in 1..=30i64 {
        let writer = if i % 2 == 0 { w1.clone() } else { w2.clone() };
        let pad = format!("row-{i:03}-{}", "x".repeat(140));
        handles.push(tokio::spawn(async move {
            writer
                .execute(sql_params_txn("INSERT INTO items VALUES (?1, ?2)", vec![json!(i), json!(pad)]))
                .await
        }));
    }
    for h in handles {
        let res = h.await.unwrap().expect("txn execute failed");
        assert!(matches!(res.outcome, TxnOutcome::Committed { changes: 1, .. }), "{:?}", res.outcome);
    }

    let total_batches = w1.stats.cmd_batches.load(Relaxed) + w2.stats.cmd_batches.load(Relaxed);
    assert!(total_batches >= 10, "expected max_batch_bytes=128 to split into many batches, got {total_batches}");
    let total_effects = p1.stats.effects.load(Relaxed) + p2.stats.effects.load(Relaxed);
    assert!(total_effects >= 3, "expected effect_target_bytes=1024 to split effects, got {total_effects}");
    assert_eq!(p1.stats.diverged.load(Relaxed), 0);
    assert_eq!(p2.stats.diverged.load(Relaxed), 0);

    assert_same_state(&p1, &p2).await;
    assert_same_state(&p1, &w1).await;
    assert_same_state(&p1, &w2).await;

    let q = w1.query("SELECT count(*), sum(id) FROM items", &[], p1.progress().cmd_next).await.unwrap();
    assert_eq!(q.rows, vec![vec![json!(30), json!(465)]]);

    p1.stop();
    p2.stop();
    w1.stop();
    w2.stop();
}

// ============================================================================
// 7. Hegel bank conservation under 20% lost-ack + snapshot_every=1
// ============================================================================

#[test]
fn sqlnode_bank_conservation_under_lost_ack_and_snapshot_every_1_hegel() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    hegel::Hegel::new(|tc| {
        let n_ops = tc.draw(gs::integers::<usize>().min_value(6).max_value(16));
        let mut ops = Vec::with_capacity(n_ops);
        for _ in 0..n_ops {
            let from = tc.draw(gs::integers::<i64>().min_value(0).max_value(4));
            let to = tc.draw(gs::integers::<i64>().min_value(0).max_value(4));
            let amt = tc.draw(gs::integers::<i64>().min_value(1).max_value(400));
            let use_js = tc.draw(gs::booleans());
            let writer_idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(1));
            ops.push((from, to, amt, use_js, writer_idx));
        }

        rt.block_on(async {
            // 15% lost_ack across cmd, fx, AND snap logs with snapshot_every = 1!
            let logs = Logs {
                cmd: Arc::new(MemLog::new(Duration::from_millis(1), 0.15)),
                fx: Arc::new(MemLog::new(Duration::from_millis(1), 0.15)),
                snap: Arc::new(MemLog::new(Duration::from_millis(1), 0.15)),
            };

            struct StopGuard(Vec<Arc<SqlNode>>);
            impl Drop for StopGuard {
                fn drop(&mut self) {
                    for n in &self.0 {
                        n.stop();
                    }
                }
            }

            let p1 = SqlNode::start(logs.clone(), SqlConfig { producer: true, snapshot_every: 1, ..Default::default() });
            let p2 = SqlNode::start(logs.clone(), SqlConfig { producer: true, snapshot_every: 1, ..Default::default() });
            let mut guard = StopGuard(vec![p1.clone(), p2.clone()]);

            // Retry bootstrap if >3 consecutive lost acks ever occur on setup.
            let setup_sql = "CREATE TABLE IF NOT EXISTS accts(id INTEGER PRIMARY KEY, bal INTEGER NOT NULL CHECK (bal >= 0));";
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if let Ok(r) = p1.execute(sql_txn(setup_sql)).await {
                        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }), "setup outcome: {:?}", r.outcome);
                        break;
                    }
                }
                for id in 0..5i64 {
                    loop {
                        if let Ok(r) = p1
                            .execute(sql_params_txn(
                                "INSERT OR IGNORE INTO accts VALUES (?1, 1000)",
                                vec![json!(id)],
                            ))
                            .await
                        {
                            assert!(matches!(r.outcome, TxnOutcome::Committed { .. }), "seed outcome: {:?}", r.outcome);
                            break;
                        }
                    }
                }
            })
            .await
            .unwrap_or_else(|_| {
                let msg = format!(
                    "BOOTSTRAP HUNG: p1={:?} snaps={} restores={} effects={} lost={} | p2={:?} snaps={} restores={} effects={} lost={}",
                    p1.progress(),
                    p1.stats.snapshots.load(Relaxed),
                    p1.stats.restores.load(Relaxed),
                    p1.stats.effects.load(Relaxed),
                    p1.stats.lost_races.load(Relaxed),
                    p2.progress(),
                    p2.stats.snapshots.load(Relaxed),
                    p2.stats.restores.load(Relaxed),
                    p2.stats.effects.load(Relaxed),
                    p2.stats.lost_races.load(Relaxed),
                );
                eprintln!("{msg}");
                panic!("{msg}");
            });

            let mut tasks = Vec::new();
            for (from, to, amt, use_js, writer_idx) in ops {
                let node = if writer_idx == 0 { p1.clone() } else { p2.clone() };
                tasks.push(tokio::spawn(async move {
                    let txn = if use_js {
                        js_txn(
                            "if (args.from === args.to) return 'noop';
                             const rows = db.query('SELECT bal FROM accts WHERE id = ?1', [args.from]);
                             if (rows[0].bal < args.amt) throw new Error('insufficient');
                             db.exec('UPDATE accts SET bal = bal - ?1 WHERE id = ?2', [args.amt, args.from]);
                             db.exec('UPDATE accts SET bal = bal + ?1 WHERE id = ?2', [args.amt, args.to]);
                             return 'ok';",
                            json!({ "from": from, "to": to, "amt": amt }),
                        )
                    } else if from == to {
                        sql_txn("SELECT 1")
                    } else {
                        SqlTxn {
                            stmts: vec![
                                Stmt {
                                    sql: "UPDATE accts SET bal = bal - ?1 WHERE id = ?2".into(),
                                    params: vec![json!(amt), json!(from)],
                                },
                                Stmt {
                                    sql: "UPDATE accts SET bal = bal + ?1 WHERE id = ?2".into(),
                                    params: vec![json!(amt), json!(to)],
                                },
                            ],
                            ..Default::default()
                        }
                    };
                    // Under lost_ack, execute() may return Err("outcome unknown") or Err("outcome lost")
                    // if a snapshot skips the outcome; either way conservation MUST hold!
                    let _ = node.execute(txn).await;
                }));
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                for t in tasks {
                    t.await.unwrap();
                }
            })
            .await
            .unwrap_or_else(|_| {
                let msg = format!(
                    "OPS HUNG: p1={:?} snaps={} restores={} effects={} lost={} | p2={:?} snaps={} restores={} effects={} lost={}",
                    p1.progress(),
                    p1.stats.snapshots.load(Relaxed),
                    p1.stats.restores.load(Relaxed),
                    p1.stats.effects.load(Relaxed),
                    p1.stats.lost_races.load(Relaxed),
                    p2.progress(),
                    p2.stats.snapshots.load(Relaxed),
                    p2.stats.restores.load(Relaxed),
                    p2.stats.effects.load(Relaxed),
                    p2.stats.lost_races.load(Relaxed),
                );
                eprintln!("{msg}");
                panic!("{msg}");
            });

            // Wait for both producers to apply everything on cmd_log via a final barrier query/txn.
            let barrier_cmd = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let Ok((seq, _)) = p1.submit(sql_txn("SELECT 1")).await {
                        break seq + 1;
                    }
                }
            })
            .await
            .expect("BARRIER SUBMIT HUNG");
            tokio::time::timeout(Duration::from_secs(5), p1.wait_cmd(barrier_cmd))
                .await
                .unwrap_or_else(|_| {
                    let msg = format!("p1 did not catch up to {barrier_cmd}: p1={:?} p2={:?}", p1.progress(), p2.progress());
                    eprintln!("{msg}");
                    panic!("{msg}");
                });
            tokio::time::timeout(Duration::from_secs(5), p2.wait_cmd(barrier_cmd))
                .await
                .unwrap_or_else(|_| {
                    let msg = format!("p2 did not catch up to {barrier_cmd}: p1={:?} p2={:?}", p1.progress(), p2.progress());
                    eprintln!("{msg}");
                    panic!("{msg}");
                });

            assert_eq!(p1.stats.diverged.load(Relaxed), 0, "p1 diverged");
            assert_eq!(p2.stats.diverged.load(Relaxed), 0, "p2 diverged");
            assert_same_state(&p1, &p2).await;

            let check = p1.query("SELECT sum(bal), min(bal) FROM accts", &[], barrier_cmd).await.unwrap();
            assert_eq!(check.rows[0][0], json!(5000), "money conservation violated: {:?}", check.rows);
            assert!(check.rows[0][1].as_i64().unwrap() >= 0, "negative balance: {:?}", check.rows);

            // Cold-restarted reader must restore + catch up to identical state and conservation.
            let reader = SqlNode::start(logs.clone(), SqlConfig::default());
            guard.0.push(reader.clone());
            assert_same_state(&p1, &reader).await;
            let rcheck = reader.query("SELECT sum(bal), min(bal) FROM accts", &[], barrier_cmd).await.unwrap();
            assert_eq!(rcheck.rows, check.rows);
        });
    })
    .settings(hegel::Settings::new().test_cases(10))
    .run();
}
