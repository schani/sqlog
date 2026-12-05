//! Wave 18 Suite 28: SQL `query()` & HTTP `POST /query` host-filesystem sandbox defense
//! (`VACUUM INTO`, `ATTACH`, temp objects, mutating pragmas), SQL producer huge-error &
//! error-flood DoS resilience under NetEm, `ALTER TABLE` / `_sqlog_*` authorizer edge cases,
//! S3Client adversarial HTTP/XML framing (conflicting Content-Length, empty/false
//! NextContinuationToken infinite-loop defense, chunk extensions + trailers, 100 Continue,
//! XML entity round-trips), Hegel S3Client vs Objects special-character equivalence,
//! KV + SQL HTTP servers under NetEm chaos, and fresh simulator seeds (500..508).

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use common::{NetEmControls, NetEmProfile, NetEmProxy, start_mock_s2};
use futures::TryStreamExt;
use hegel::Generator;
use hegel::generators as gs;
use serde_json::{Value as Json, json};
use sqlog::log::{Log, MemLog};
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::s3log::client::S3Client;
use sqlog::s3log::{Objects, Store};
use sqlog::sim::log::Bug;
use sqlog::sim::run as sim_run;
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn sql_txn(stmts: &[(&str, Json)]) -> SqlTxn {
    SqlTxn {
        stmts: stmts
            .iter()
            .map(|(sql, params)| Stmt {
                sql: (*sql).to_string(),
                params: params.as_array().cloned().unwrap_or_default(),
            })
            .collect(),
        ..Default::default()
    }
}

fn js_txn(code: &str, args: Json) -> SqlTxn {
    SqlTxn { js: Some(code.to_string()), args, ..Default::default() }
}

async fn make_s2_logs(base: &str, prefix: &str) -> Logs {
    let v1 = format!("{base}/v1");
    Logs {
        cmd: Arc::new(S2Log::connect_base(&v1, &format!("{prefix}-cmd"), "tok", false).await.unwrap()),
        fx: Arc::new(S2Log::connect_base(&v1, &format!("{prefix}-fx"), "tok", false).await.unwrap()),
        snap: Arc::new(S2Log::connect_base(&v1, &format!("{prefix}-snap"), "tok", false).await.unwrap()),
    }
}

// ============================================================================
// 1. SQL query() & HTTP POST /query host-filesystem sandbox + authorizer audit
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_query_and_execute_sandbox_blocks_fs_escape_and_internal_pollution() {
    let mem = || -> Arc<dyn Log> { Arc::new(MemLog::new(Duration::from_millis(1), 0.0)) };
    let logs = Logs { cmd: mem(), fx: mem(), snap: mem() };
    let producer = SqlNode::start(logs.clone(), SqlConfig { producer: true, ..Default::default() });
    let reader = SqlNode::start(logs, SqlConfig::default());

    let r = producer.execute(sql_txn(&[("CREATE TABLE secret(k TEXT PRIMARY KEY, v TEXT)", json!([]))])).await.unwrap();
    assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));
    let r = producer.execute(sql_txn(&[("INSERT INTO secret VALUES ('api_key', 'topsecret')", json!([]))])).await.unwrap();
    assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));
    reader.wait_cmd(r.cmd_seq + 1).await;

    // Serve HTTP SQL API behind NetEm.
    let app = sqlog::sql::server::router(reader.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let srv_addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let ctrl = NetEmControls::clean();
    ctrl.apply(NetEmProfile { c2s_delay_ms: 2, s2c_delay_ms: 2, c2s_slice: 64, s2c_slice: 64, ..Default::default() });
    let proxy = NetEmProxy::start(srv_addr, ctrl).await;
    let base = format!("http://{}", proxy.addr);
    let http = reqwest::Client::new();

    // Legitimate read-only queries and inspection pragmas must work over HTTP POST /query.
    for (sql, params) in [
        ("SELECT k, v FROM secret WHERE k = ?1", json!(["api_key"])),
        ("WITH cte AS (SELECT count(*) AS n FROM secret) SELECT n FROM cte", json!([])),
        ("EXPLAIN QUERY PLAN SELECT * FROM secret", json!([])),
        ("PRAGMA integrity_check", json!([])),
        ("PRAGMA quick_check", json!([])),
        ("PRAGMA table_info(secret)", json!([])),
        ("PRAGMA page_count", json!([])),
    ] {
        let resp = http
            .post(format!("{base}/query"))
            .json(&json!({ "sql": sql, "params": params, "min_cmd": r.cmd_seq + 1 }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK, "legitimate query failed: {sql}");
    }

    // Host-escape & mutation vectors via BOTH SqlNode::query and HTTP POST /query MUST fail
    // and MUST NOT create any files on disk.
    let tmp_dir = std::env::temp_dir();
    let uid = rand::random::<u64>();
    let vac_path = tmp_dir.join(format!("sqlog_escape_vac_{uid}.db"));
    let att_path = tmp_dir.join(format!("sqlog_escape_att_{uid}.db"));
    let _ = std::fs::remove_file(&vac_path);
    let _ = std::fs::remove_file(&att_path);

    let vac_sql = format!("VACUUM INTO '{}'", vac_path.display());
    let att_sql = format!("ATTACH '{}' AS pwn", att_path.display());

    for bad_query in [
        vac_sql.as_str(),
        att_sql.as_str(),
        "DETACH main",
        "BEGIN",
        "SAVEPOINT s",
        "CREATE TEMP TABLE evil(x)",
        "CREATE TEMP VIEW v AS SELECT 1",
        "INSERT INTO secret VALUES ('x', 'y')",
        "UPDATE secret SET v = 'pwned'",
        "DELETE FROM secret",
        "DROP TABLE secret",
        "PRAGMA journal_mode = WAL",
        "PRAGMA writable_schema = ON",
        "SELECT load_extension('evil')",
    ] {
        assert!(reader.query(bad_query, &[], 0).await.is_err(), "reader.query allowed: {bad_query}");
        let resp = http
            .post(format!("{base}/query"))
            .json(&json!({ "sql": bad_query, "params": [] }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST, "HTTP /query allowed: {bad_query}");
    }
    assert!(!vac_path.exists(), "VACUUM INTO created host file!");
    assert!(!att_path.exists(), "ATTACH created host file!");

    // Write-path authorizer must also block VACUUM INTO, _sqlog_* views, reindex, and rename-into-_sqlog_*.
    for bad_exec in [
        vac_sql.as_str(),
        att_sql.as_str(),
        "CREATE VIEW _sqlog_evil AS SELECT 1",
        "CREATE VIEW _SQLOG_EVIL AS SELECT 1",
        "CREATE INDEX _sqlog_idx ON secret(k)",
        "CREATE TRIGGER _sqlog_trg AFTER INSERT ON secret BEGIN SELECT 1; END",
        "ALTER TABLE _sqlog_writers RENAME TO pwn",
        "ALTER TABLE _sqlog_meta RENAME TO pwn",
        "ALTER TABLE secret RENAME TO _sqlog_writers",
        "ALTER TABLE secret RENAME TO _sqlog_meta",
    ] {
        let out = producer.execute(sql_txn(&[(bad_exec, json!([]))])).await.unwrap().outcome;
        assert!(matches!(out, TxnOutcome::Aborted { .. }), "execute allowed: {bad_exec} -> {out:?}");
    }
    assert!(!vac_path.exists(), "execute VACUUM INTO created host file!");
    assert!(!att_path.exists(), "execute ATTACH created host file!");

    // Original data must remain completely intact and identical on both nodes.
    let q = reader.query("SELECT k, v FROM secret", &[], producer.progress().cmd_next).await.unwrap();
    assert_eq!(q.rows, vec![vec![json!("api_key"), json!("topsecret")]]);
    reader.wait_fx(producer.progress().fx_next).await;
    assert_eq!(producer.digest(), reader.digest());

    producer.stop();
    reader.stop();
    srv.abort();
}

// ============================================================================
// 2. SQL producer huge-error & error-flood DoS resilience under NetEm
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_producer_huge_error_and_error_flood_never_stall_under_netem() {
    let (s2_addr, _, s2_handle) = start_mock_s2().await;
    let ctrl = NetEmControls::clean();
    ctrl.apply(NetEmProfile { c2s_delay_ms: 2, s2c_delay_ms: 2, c2s_slice: 128, s2c_slice: 128, ..Default::default() });
    let proxy = NetEmProxy::start(s2_addr, ctrl).await;
    let base = format!("http://{}", proxy.addr);

    let cfg_prod = SqlConfig {
        producer: true,
        epoch: Duration::from_millis(40),
        ..Default::default()
    };
    let p1 = SqlNode::start(make_s2_logs(&base, "errdos").await, cfg_prod.clone());
    let p2 = SqlNode::start(make_s2_logs(&base, "errdos").await, cfg_prod);
    let reader = SqlNode::start(make_s2_logs(&base, "errdos").await, SqlConfig::default());

    let r = p1.execute(sql_txn(&[("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)", json!([]))])).await.unwrap();
    assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));

    // 2a) Single JS txn throwing a >1.5MB incompressible pseudo-random error string with multi-byte
    // UTF-8 right around the 1024-byte truncation boundary.
    let huge_err_js = r#"
        let s = '🦀'.repeat(260);
        let x = 123456789;
        for (let i = 0; i < 1500000; i++) {
            x = (x * 1664525 + 1013904223) >>> 0;
            s += String.fromCharCode(33 + (x % 90));
        }
        throw new Error(s);
    "#;
    let r = tokio::time::timeout(Duration::from_secs(15), p1.execute(js_txn(huge_err_js, Json::Null)))
        .await
        .expect("producer stalled on huge error")
        .unwrap();
    match &r.outcome {
        TxnOutcome::Aborted { error } => {
            assert!(error.len() <= 1027, "error not truncated: len={}", error.len());
            assert!(error.ends_with("..."), "truncated error should end with ...");
            assert!(error.starts_with("🦀"));
        }
        other => panic!("expected Aborted, got {other:?}"),
    }

    // 2b) Mixed pathological single epoch: 150 concurrent JS txns each throwing distinct
    // incompressible 1KB errors + oversized randomblob(1.5MB) + INSERT OR ROLLBACK + 2 valid txns.
    let mut futs = Vec::new();
    for i in 0..150u32 {
        let node = p1.clone();
        futs.push(tokio::spawn(async move {
            let code = format!(
                "let x = {seed}; let s = ''; for (let j = 0; j < 1000; j++) {{ x = (x * 1664525 + 1013904223) >>> 0; s += String.fromCharCode(33 + (x % 90)); }} throw new Error(s);",
                seed = 1000 + i
            );
            node.execute(js_txn(&code, Json::Null)).await
        }));
    }
    let p1_big = p1.clone();
    let f_big = tokio::spawn(async move {
        p1_big.execute(sql_txn(&[("INSERT INTO t VALUES (999, randomblob(1500000))", json!([]))])).await
    });
    let p1_good1 = p1.clone();
    let f_good1 = tokio::spawn(async move {
        p1_good1.execute(sql_txn(&[("INSERT INTO t VALUES (1, 'survived_1')", json!([]))])).await
    });
    let p1_good2 = p1.clone();
    let f_good2 = tokio::spawn(async move {
        p1_good2.execute(sql_txn(&[("INSERT INTO t VALUES (2, 'survived_2')", json!([]))])).await
    });

    for h in futs {
        let res = tokio::time::timeout(Duration::from_secs(20), h).await.unwrap().unwrap().unwrap();
        assert!(matches!(res.outcome, TxnOutcome::Aborted { .. }), "expected Aborted, got {:?}", res.outcome);
    }
    let big_res = tokio::time::timeout(Duration::from_secs(20), f_big).await.unwrap().unwrap().unwrap();
    assert!(matches!(big_res.outcome, TxnOutcome::Aborted { .. }), "oversized blob should abort: {:?}", big_res.outcome);
    assert!(matches!(f_good1.await.unwrap().unwrap().outcome, TxnOutcome::Committed { .. }));
    assert!(matches!(f_good2.await.unwrap().unwrap().outcome, TxnOutcome::Committed { .. }));

    // Subsequent transaction must still commit cleanly and all 3 nodes must converge with 0 divergence.
    let r = p2.execute(sql_txn(&[("INSERT INTO t VALUES (3, 'after_storm')", json!([]))])).await.unwrap();
    assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));
    let target = r.fx_seq + 1;
    p1.wait_fx(target).await;
    p2.wait_fx(target).await;
    reader.wait_fx(target).await;
    assert_eq!(p1.digest(), p2.digest());
    assert_eq!(p1.digest(), reader.digest());
    assert_eq!(p1.stats.diverged.load(Ordering::Relaxed), 0);
    assert_eq!(p2.stats.diverged.load(Ordering::Relaxed), 0);
    let q = reader.query("SELECT id, v FROM t ORDER BY id", &[], 0).await.unwrap();
    assert_eq!(q.rows, vec![vec![json!(1), json!("survived_1")], vec![json!(2), json!("survived_2")], vec![json!(3), json!("after_storm")]]);

    p1.stop();
    p2.stop();
    reader.stop();
    s2_handle.abort();
}

// ============================================================================
// 3. S3Client adversarial HTTP/XML framing over NetEm TCP slicing
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3client_adversarial_http_xml_framing_over_netem_slicing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let srv_addr = listener.local_addr().unwrap();
    let list_hits = Arc::new(AtomicUsize::new(0));
    let list_hits_bg = list_hits.clone();

    let srv = tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let hits = list_hits_bg.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    // Read until \r\n\r\n.
                    let head_end = loop {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    };
                    let req = String::from_utf8_lossy(&buf[..head_end]).into_owned();
                    let first_line = req.lines().next().unwrap_or("");
                    let mut cl = 0usize;
                    for line in req.lines().skip(1) {
                        if let Some((k, v)) = line.split_once(':')
                            && k.eq_ignore_ascii_case("content-length")
                        {
                            cl = v.trim().parse().unwrap_or(0);
                        }
                    }
                    while buf.len() < head_end + cl {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    buf.drain(..head_end + cl);

                    if first_line.contains("/conflicting-cl ") {
                        let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Length: 10\r\nETag: \"1\"\r\n\r\nhello";
                        let _ = sock.write_all(resp).await;
                        return;
                    } else if first_line.contains("/dup-same-cl ") {
                        let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Length: 5\r\nETag: \"dup\"\r\n\r\nhello";
                        let _ = sock.write_all(resp).await;
                    } else if first_line.contains("/chunk-ext ") {
                        let resp = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nETag: \"chk\"\r\n\r\n5;ext=1;foo=bar\r\nhello\r\n6;more=2\r\n world\r\n0;last=1\r\nX-Checksum: abc\r\n\r\n";
                        let _ = sock.write_all(resp).await;
                    } else if first_line.starts_with("PUT /sqlog/continue-put ") {
                        let _ = sock.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await;
                        let _ = sock.flush().await;
                        let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"c100\"\r\n\r\n").await;
                    } else if first_line.contains("prefix=empty-tok") {
                        hits.fetch_add(1, Ordering::SeqCst);
                        let xml = "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken></NextContinuationToken><Contents><Key>empty-tok/a</Key></Contents></ListBucketResult>";
                        let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{xml}", xml.len());
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else if first_line.contains("prefix=false-trunc") {
                        hits.fetch_add(1, Ordering::SeqCst);
                        let xml = "<ListBucketResult><IsTruncated>false</IsTruncated><NextContinuationToken>stray-token</NextContinuationToken><Contents><Key>false-trunc/b</Key></Contents></ListBucketResult>";
                        let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{xml}", xml.len());
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else if first_line.contains("prefix=entities") {
                        let xml = if first_line.contains("continuation-token=") {
                            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>entities/&#65;&#x42;&quot;&apos;</Key></Contents></ListBucketResult>"
                        } else {
                            "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>tok&amp;1</NextContinuationToken><Contents><Key>entities/a&amp;b&lt;c&gt;</Key></Contents></ListBucketResult>"
                        };
                        let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{xml}", xml.len());
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else {
                        let _ = sock.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n").await;
                    }
                    let _ = sock.flush().await;
                }
            });
        }
    });

    let ctrl = NetEmControls::clean();
    ctrl.apply(NetEmProfile { c2s_delay_ms: 1, s2c_delay_ms: 1, c2s_slice: 19, s2c_slice: 23, ..Default::default() });
    let proxy = NetEmProxy::start(srv_addr, ctrl).await;
    let client = S3Client::new(&format!("http://{}", proxy.addr), "sqlog", "ak", "sk", "us-east-1").unwrap();

    // Conflicting Content-Length must error.
    let err = client.get("conflicting-cl").await.unwrap_err();
    assert!(format!("{err:#}").contains("conflicting content-length"), "unexpected err: {err:#}");

    // Duplicate identical Content-Length must succeed.
    let (body, etag) = client.get("dup-same-cl").await.unwrap().unwrap();
    assert_eq!((body, etag), (Bytes::from_static(b"hello"), "\"dup\"".to_string()));

    // Chunked with extensions & trailers over 23-byte sliced TCP must decode cleanly and reuse conn.
    let (body, etag) = client.get("chunk-ext").await.unwrap().unwrap();
    assert_eq!((body, etag), (Bytes::from_static(b"hello world"), "\"chk\"".to_string()));

    // 100 Continue followed by 200 OK on PUT.
    let etag = client.create("continue-put", Bytes::from_static(b"payload")).await.unwrap();
    assert_eq!(etag, "\"c100\"");

    // Empty NextContinuationToken must terminate in 1 request (no infinite loop!).
    list_hits.store(0, Ordering::SeqCst);
    let keys: Vec<_> = tokio::time::timeout(Duration::from_secs(5), client.list("empty-tok", "").try_collect())
        .await
        .expect("infinite loop on empty NextContinuationToken")
        .unwrap();
    assert_eq!(keys, vec!["empty-tok/a"]);
    assert_eq!(list_hits.load(Ordering::SeqCst), 1);

    // IsTruncated=false with stray NextContinuationToken must terminate in 1 request!
    list_hits.store(0, Ordering::SeqCst);
    let keys: Vec<_> = tokio::time::timeout(Duration::from_secs(5), client.list("false-trunc", "").try_collect())
        .await
        .expect("infinite loop on IsTruncated=false with stray token")
        .unwrap();
    assert_eq!(keys, vec!["false-trunc/b"]);
    assert_eq!(list_hits.load(Ordering::SeqCst), 1);

    // XML entities & numeric char refs across paginated list.
    let keys: Vec<_> = client.list("entities", "").try_collect().await.unwrap();
    assert_eq!(keys, vec!["entities/a&b<c>", "entities/AB\"'"]);

    srv.abort();
}

// ============================================================================
// 4. Hegel property test: S3Client vs object_store special-character key equivalence
// ============================================================================

#[test]
fn hegel_s3client_vs_objects_special_char_keys_and_xml_roundtrip() {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let (addr, srv) = rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let h = tokio::spawn(sqlog::s3mem::serve(listener)).abort_handle();
        (addr, h)
    });
    let endpoint = format!("http://{addr}");
    let lean = Arc::new(S3Client::new(&endpoint, "sqlog", "ak", "sk", "us-east-1").unwrap());
    let obj = Arc::new(Objects(sqlog::s3log::s3_object_store(&endpoint, "sqlog", "ak", "sk", "us-east-1").unwrap()));
    let case_id = Arc::new(AtomicUsize::new(0));

    // Tricky XML & URL characters for S3Client round-trip against s3mem.
    let special_alpha: Vec<char> = vec!['a', 'z', '0', '9', '&', '<', '>', '\'', '"', ' ', '+', '-', '_', '.', '~', '(', ')'];
    let special_seg = gs::vecs(gs::sampled_from(special_alpha)).min_size(1).max_size(10).map(|cs| cs.into_iter().collect::<String>());
    // Characters that object_store::Path::from preserves identically without re-encoding.
    let safe_alpha: Vec<char> = vec!['a', 'b', 'z', '0', '9', '-', '_', '.'];
    let safe_seg = gs::vecs(gs::sampled_from(safe_alpha)).min_size(1).max_size(10).map(|cs| {
        let s: String = cs.into_iter().collect();
        if s == "." || s == ".." { "x".to_string() } else { s }
    });

    hegel::hegel(|tc| {
        let id = case_id.fetch_add(1, Ordering::Relaxed);
        let use_objects = tc.draw(gs::booleans());
        let dir = format!("p{id}");
        let n = tc.draw(gs::integers::<usize>().min_value(1).max_value(10));
        let mut expected = BTreeMap::new();
        for _ in 0..n {
            let seg = if use_objects { tc.draw(&safe_seg) } else { tc.draw(&special_seg) };
            let val = tc.draw(gs::binary().min_size(0).max_size(64));
            expected.insert(format!("{dir}/{seg}"), Bytes::from(val));
        }
        let after_idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(expected.len()));
        let after_key = if after_idx == 0 {
            String::new()
        } else {
            expected.keys().nth(after_idx - 1).cloned().unwrap_or_default()
        };

        rt.block_on(async {
            for (k, v) in &expected {
                let etag = lean.create(k, v.clone()).await.unwrap();
                let (got_b, got_e) = lean.get(k).await.unwrap().unwrap();
                assert_eq!((&got_b, &got_e), (v, &etag));
                if use_objects {
                    let (obj_b, obj_e) = obj.get(k).await.unwrap().unwrap();
                    assert_eq!((&obj_b, &obj_e), (v, &etag));
                }
            }
            let lean_keys: Vec<_> = lean.list(&dir, &after_key).try_collect().await.unwrap();
            let want_keys: Vec<_> = expected.keys().filter(|k| k.as_str() > after_key.as_str()).cloned().collect();
            assert_eq!(lean_keys, want_keys, "lean list mismatch for after={after_key:?}");
            if use_objects {
                let obj_keys: Vec<_> = obj.list(&dir, &after_key).try_collect().await.unwrap();
                assert_eq!(obj_keys, want_keys, "object_store list mismatch for after={after_key:?}");
            }
        });
    });

    srv.abort();
}

// ============================================================================
// 5. KV & SQL HTTP servers concurrent chaos over NetEm
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_and_sql_http_servers_concurrent_chaos_over_netem() {
    // 5a) 2-node KV HTTP cluster over NetEm.
    let (s2_addr, _, s2_handle) = start_mock_s2().await;
    let ctrl = NetEmControls::clean();
    ctrl.apply(NetEmProfile { c2s_delay_ms: 2, s2c_delay_ms: 2, c2s_slice: 96, s2c_slice: 96, ..Default::default() });
    let s2_proxy = NetEmProxy::start(s2_addr, ctrl).await;
    let s2_base = format!("http://{}/v1", s2_proxy.addr);

    let l1 = Arc::new(S2Log::connect_base(&s2_base, "kv-http", "tok", false).await.unwrap());
    let l2 = Arc::new(S2Log::connect_base(&s2_base, "kv-http", "tok", false).await.unwrap());
    let n1 = Node::start(l1, NodeConfig { append: AppendMode::Conditional, epoch: Duration::from_millis(5), ..Default::default() });
    let n2 = Node::start(l2, NodeConfig { append: AppendMode::Conditional, epoch: Duration::from_millis(5), ..Default::default() });

    let (kv1_listener, kv2_listener) = (TcpListener::bind("127.0.0.1:0").await.unwrap(), TcpListener::bind("127.0.0.1:0").await.unwrap());
    let (kv1_addr, kv2_addr) = (kv1_listener.local_addr().unwrap(), kv2_listener.local_addr().unwrap());
    let kv1_srv = tokio::spawn(async move { let _ = axum::serve(kv1_listener, sqlog::server::router(n1.clone())).await; });
    let kv2_srv = tokio::spawn(async move { let _ = axum::serve(kv2_listener, sqlog::server::router(n2.clone())).await; });

    let http = reqwest::Client::new();
    let mut writes = Vec::new();
    for i in 0..20u64 {
        let http = http.clone();
        let url = if i % 2 == 0 { format!("http://{kv1_addr}") } else { format!("http://{kv2_addr}") };
        writes.push(tokio::spawn(async move {
            let resp = http
                .post(format!("{url}/txn"))
                .json(&json!({ "op": "put", "key": format!("k/{i:02}"), "value": i as i64 }))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::OK);
            let body: Json = resp.json().await.unwrap();
            let seq = body["seq"].as_u64().unwrap();
            // Read-your-writes on the OTHER node using min_seq = seq + 1.
            let other = if i % 2 == 0 { format!("http://{kv2_addr}") } else { format!("http://{kv1_addr}") };
            let got: Json = http
                .get(format!("{other}/get/k%2F{i:02}?min_seq={}", seq + 1))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(got["value"], json!(i as i64));
            seq
        }));
    }
    let mut max_seq = 0u64;
    for h in writes {
        max_seq = max_seq.max(h.await.unwrap());
    }
    let scan: Json = http
        .get(format!("http://{kv1_addr}/scan?prefix=k/&limit=50&min_seq={}", max_seq + 1))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(scan["items"].as_array().unwrap().len(), 20);
    // Missing key returns value: null; malformed JSON returns 422.
    let miss: Json = http.get(format!("http://{kv1_addr}/get/no-such-key")).send().await.unwrap().json().await.unwrap();
    assert!(miss["value"].is_null());
    let bad = http.post(format!("http://{kv1_addr}/txn")).json(&json!({ "bogus": true })).send().await.unwrap();
    assert_eq!(bad.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);

    // Status hashes on both KV nodes must match once caught up.
    let _ = http.get(format!("http://{kv2_addr}/get/k%2F00?min_seq={}", max_seq + 1)).send().await.unwrap();
    let s1: Json = http.get(format!("http://{kv1_addr}/status")).send().await.unwrap().json().await.unwrap();
    let s2: Json = http.get(format!("http://{kv2_addr}/status")).send().await.unwrap().json().await.unwrap();
    assert_eq!(s1["state_hash"], s2["state_hash"]);
    assert_eq!(s1["keys"], json!(20));

    // 5b) SQL HTTP cluster with snapshots (snapshot_every = 4) over NetEm.
    let s2_http = format!("http://{}", s2_proxy.addr);
    let sp1 = SqlNode::start(make_s2_logs(&s2_http, "sql-http").await, SqlConfig { producer: true, snapshot_every: 4, ..Default::default() });
    let sp2 = SqlNode::start(make_s2_logs(&s2_http, "sql-http").await, SqlConfig { producer: true, snapshot_every: 4, ..Default::default() });
    let sr = SqlNode::start(make_s2_logs(&s2_http, "sql-http").await, SqlConfig::default());

    let (sl1, sl2) = (TcpListener::bind("127.0.0.1:0").await.unwrap(), TcpListener::bind("127.0.0.1:0").await.unwrap());
    let (sa1, sa2) = (sl1.local_addr().unwrap(), sl2.local_addr().unwrap());
    let ss1 = tokio::spawn(async move { let _ = axum::serve(sl1, sqlog::sql::server::router(sp1)).await; });
    let ss2 = tokio::spawn(async move { let _ = axum::serve(sl2, sqlog::sql::server::router(sr)).await; });

    let resp = http
        .post(format!("http://{sa1}/txn"))
        .json(&json!({ "stmts": [{ "sql": "CREATE TABLE items(id INTEGER PRIMARY KEY, n INTEGER)", "params": [] }] }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);

    let mut last_cmd = 0u64;
    for i in 0..12u64 {
        let body = if i % 2 == 0 {
            json!({ "stmts": [{ "sql": "INSERT INTO items VALUES (?1, ?2)", "params": [i, i * 10] }] })
        } else {
            json!({ "js": "db.exec('INSERT INTO items VALUES (?1, ?2)', args); return args[0];", "args": [i, i * 10] })
        };
        let r: Json = http.post(format!("http://{sa1}/txn")).json(&body).send().await.unwrap().json().await.unwrap();
        last_cmd = r["cmd_seq"].as_u64().unwrap();
    }
    // Reader HTTP node must serve read-your-writes via min_cmd and match producer digest.
    let q: Json = http
        .post(format!("http://{sa2}/query"))
        .json(&json!({ "sql": "SELECT count(*), sum(n) FROM items", "params": [], "min_cmd": last_cmd + 1 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q["rows"], json!([[12, 660]]));
    let st1: Json = http.get(format!("http://{sa1}/status")).send().await.unwrap().json().await.unwrap();
    let st2: Json = http.get(format!("http://{sa2}/status")).send().await.unwrap().json().await.unwrap();
    assert_eq!(st1["digest"], st2["digest"]);
    assert_eq!(st1["diverged"], json!(0));

    sp2.stop();
    kv1_srv.abort();
    kv2_srv.abort();
    ss1.abort();
    ss2.abort();
    s2_handle.abort();
}

// ============================================================================
// 6. Fresh deterministic simulator sweep (seeds 500..508)
// ============================================================================

#[test]
fn sim_wave18_fresh_seeds_500_to_508() {
    for seed in 500..508 {
        let opts = sim_run::Options { secs: 50, hostile: true, bug: Bug::None };
        let r = std::thread::spawn(move || sim_run::run_seed(seed, &opts).0).join().unwrap();
        assert!(r.failures.is_empty(), "seed {seed} failed: {:#?}", r.failures);
        assert!(r.committed > 0, "seed {seed} committed zero txns");
    }
}
