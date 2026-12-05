//! Suite 16: QuickJS sandboxing/edge-case isolation & independent AWS SigV4 signature
//! verification over NetEm with Hegel property generators.

mod common;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use aws_lc_rs::{digest, hmac};
use bytes::Bytes;
use common::{NetEmControls, NetEmProfile, NetEmProxy};
use futures::TryStreamExt;
use hegel::generators as gs;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value as Json, json};
use sqlog::log::{Log, MemLog};
use sqlog::s3log::client::S3Client;
use sqlog::s3log::{PutError, Store};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

fn mem_logs() -> Logs {
    let mk = || -> Arc<dyn Log> { Arc::new(MemLog::new(Duration::from_millis(1), 0.0)) };
    Logs { cmd: mk(), fx: mk(), snap: mk() }
}

fn sql_stmt(sql: &str) -> Stmt {
    Stmt { sql: sql.to_string(), params: Vec::new() }
}

fn js_txn(code: &str, args: Json) -> SqlTxn {
    SqlTxn { stmts: Vec::new(), js: Some(code.to_string()), args }
}

async fn setup_sql_node() -> Arc<SqlNode> {
    let node = SqlNode::start(
        mem_logs(),
        SqlConfig { producer: true, epoch: Duration::ZERO, snapshot_every: 0, ..Default::default() },
    );
    let init = SqlTxn {
        stmts: vec![
            sql_stmt("CREATE TABLE kv(k INTEGER PRIMARY KEY, v TEXT NOT NULL)"),
            sql_stmt("INSERT INTO kv VALUES (1, 'init')"),
        ],
        ..Default::default()
    };
    let res = node.execute(init).await.unwrap();
    assert!(matches!(res.outcome, TxnOutcome::Committed { .. }), "init failed: {res:?}");
    node
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn js_prototype_freeze_and_async_isolation() {
    let node = setup_sql_node().await;

    // Every prototype reachable via globals, iterators, generators, async functions,
    // async generators, typed arrays, and db must reject mutation in strict mode.
    let mutation_attempts = [
        "globalThis.leak = 1",
        "Object.prototype.leak = 1",
        "Array.prototype.leak = 1",
        "Function.prototype.leak = 1",
        "Promise.prototype.leak = 1",
        "Date.prototype.leak = 1",
        "RegExp.prototype.leak = 1",
        "Map.prototype.leak = 1",
        "Set.prototype.leak = 1",
        "Error.prototype.leak = 1",
        "TypeError.prototype.leak = 1",
        "ArrayBuffer.prototype.leak = 1",
        "DataView.prototype.leak = 1",
        "Uint8Array.prototype.leak = 1",
        "Object.getPrototypeOf(Uint8Array.prototype).leak = 1",
        "Object.getPrototypeOf(Uint8Array).leak = 1",
        "Object.getPrototypeOf([].values()).leak = 1",
        "Object.getPrototypeOf(new Map().entries()).leak = 1",
        "Object.getPrototypeOf(new Set().values()).leak = 1",
        "Object.getPrototypeOf(''[Symbol.iterator]()).leak = 1",
        "Object.getPrototypeOf(/x/g[Symbol.matchAll]('')).leak = 1",
        "Object.getPrototypeOf(function* () {}).leak = 1",
        "Object.getPrototypeOf(Object.getPrototypeOf((function* () {})())).leak = 1",
        "Object.getPrototypeOf(Object.getPrototypeOf(Object.getPrototypeOf((function* () {})()))).leak = 1",
        // AsyncFunction, AsyncGeneratorFunction, AsyncGeneratorPrototype, AsyncIteratorPrototype:
        "Object.getPrototypeOf(async function () {}).leak = 1",
        "Object.getPrototypeOf(async () => {}).constructor.leak = 1",
        "Object.getPrototypeOf(async function* () {}).leak = 1",
        "Object.getPrototypeOf(Object.getPrototypeOf((async function* () {})())).leak = 1",
        "Object.getPrototypeOf(Object.getPrototypeOf(Object.getPrototypeOf((async function* () {})()))).leak = 1",
        "db.leak = 1",
        "db.query = () => []",
        "db.exec = () => 0",
    ];

    for code in mutation_attempts {
        let out = node.execute(js_txn(code, Json::Null)).await.unwrap();
        assert!(
            matches!(out.outcome, TxnOutcome::Aborted { .. }),
            "expected prototype mutation `{code}` to abort, got {out:?}"
        );
    }

    // Verify a follow-up transaction observes zero leaked properties anywhere.
    let probe = r#"
        const afnProto = Object.getPrototypeOf(async function () {});
        const agenProto = Object.getPrototypeOf(async function* () {});
        const agenSharedProto = Object.getPrototypeOf(Object.getPrototypeOf((async function* () {})()));
        const asyncIterProto = Object.getPrototypeOf(agenSharedProto);
        return {
            global: typeof globalThis.leak,
            obj: ({}).leak ?? null,
            afn: afnProto.leak ?? null,
            afnCtor: afnProto.constructor.leak ?? null,
            agen: agenProto.leak ?? null,
            agenShared: agenSharedProto.leak ?? null,
            asyncIter: asyncIterProto.leak ?? null,
            rows: db.query("SELECT k, v FROM kv"),
        };
    "#;
    let out = node.execute(js_txn(probe, Json::Null)).await.unwrap();
    match out.outcome {
        TxnOutcome::Committed { result, .. } => {
            assert_eq!(
                result,
                Some(json!({
                    "global": "undefined",
                    "obj": null,
                    "afn": null,
                    "afnCtor": null,
                    "agen": null,
                    "agenShared": null,
                    "asyncIter": null,
                    "rows": [{ "k": 1, "v": "init" }],
                }))
            );
        }
        other => panic!("expected clean probe commit, got {other:?}"),
    }

    node.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn js_return_types_errors_and_microtask_rollback() {
    let node = setup_sql_node().await;

    // 1. Tricky serializable return values: undefined -> null, NaN/Infinity -> null, omitted params.
    let out = node
        .execute(js_txn(
            "db.exec('INSERT INTO kv VALUES (2, \"a\")'); return undefined;",
            Json::Null,
        ))
        .await
        .unwrap();
    assert!(
        matches!(out.outcome, TxnOutcome::Committed { result: Some(Json::Null), .. }),
        "expected Committed with null result, got {out:?}"
    );

    let out = node
        .execute(js_txn(
            "return [NaN, Infinity, -Infinity, db.query('SELECT count(*) AS n FROM kv')[0].n];",
            Json::Null,
        ))
        .await
        .unwrap();
    match out.outcome {
        TxnOutcome::Committed { result, .. } => {
            assert_eq!(result, Some(json!([null, null, null, 2])));
        }
        other => panic!("expected commit, got {other:?}"),
    }

    // 2. Non-JSON-serializable return values, non-Error throws, bad db args, syntax errors must abort & roll back.
    for (label, code) in [
        ("circular", "db.exec('INSERT INTO kv VALUES (99, \"bad\")'); const o = {}; o.self = o; return o;"),
        ("non_error_null", "db.exec('INSERT INTO kv VALUES (99, \"bad\")'); throw null;"),
        ("non_error_num", "db.exec('INSERT INTO kv VALUES (99, \"bad\")'); throw 42;"),
        ("non_error_str", "db.exec('INSERT INTO kv VALUES (99, \"bad\")'); throw 'boom';"),
        ("non_error_obj", "db.exec('INSERT INTO kv VALUES (99, \"bad\")'); throw { code: 7 };"),
        ("non_error_undef", "db.exec('INSERT INTO kv VALUES (99, \"bad\")'); throw undefined;"),
        ("bad_params_num", "db.exec('INSERT INTO kv VALUES (99, \"bad\")'); db.query('SELECT 1', 123);"),
        ("bad_params_obj", "db.exec('INSERT INTO kv VALUES (99, \"bad\")'); db.query('SELECT 1', { a: 1 });"),
        ("bad_params_fn", "db.exec('INSERT INTO kv VALUES (99, \"bad\")'); db.query('SELECT 1', () => {});"),
        ("bad_sql_type", "db.exec('INSERT INTO kv VALUES (99, \"bad\")'); db.query(123);"),
        ("missing_sql", "db.exec('INSERT INTO kv VALUES (99, \"bad\")'); db.query();"),
        ("syntax_error", "const = ;"),
    ] {
        let out = node.execute(js_txn(code, Json::Null)).await.unwrap();
        assert!(matches!(out.outcome, TxnOutcome::Aborted { .. }), "{label} should abort, got {out:?}");
    }

    // 3. Sync throw AFTER scheduling a microtask that mutates SQLite: microtask drains,
    // and the whole transaction rolls back cleanly.
    let out = node
        .execute(js_txn(
            "Promise.resolve().then(() => db.exec('INSERT INTO kv VALUES (100, \"micro\")')); throw new Error('sync_fail');",
            Json::Null,
        ))
        .await
        .unwrap();
    assert!(matches!(out.outcome, TxnOutcome::Aborted { .. }), "expected abort, got {out:?}");

    // 4. Sync throw AFTER scheduling a microtask that triggers SQLite ROLLBACK (FrameLost):
    // must abort cleanly without leaving the SQLite connection wedged.
    let out = node
        .execute(js_txn(
            "Promise.resolve().then(() => { try { db.exec('INSERT OR ROLLBACK INTO kv VALUES (1, \"dup\")'); } catch (_) {} }); throw new Error('sync_after_micro_rollback');",
            Json::Null,
        ))
        .await
        .unwrap();
    assert!(matches!(out.outcome, TxnOutcome::Aborted { .. }), "expected abort, got {out:?}");

    // 5. Async IIFE that commits vs async IIFE that rejects (unhandled rejection aborts & rolls back).
    let out = node
        .execute(js_txn(
            "(async () => { await Promise.resolve(); db.exec('INSERT INTO kv VALUES (3, \"async_ok\")'); })(); return 'ok';",
            Json::Null,
        ))
        .await
        .unwrap();
    assert!(matches!(out.outcome, TxnOutcome::Committed { .. }), "expected async IIFE commit, got {out:?}");

    let out = node
        .execute(js_txn(
            "(async () => { await Promise.resolve(); db.exec('INSERT INTO kv VALUES (101, \"async_bad\")'); throw new Error('async_boom'); })(); return 'ok';",
            Json::Null,
        ))
        .await
        .unwrap();
    assert!(matches!(out.outcome, TxnOutcome::Aborted { .. }), "expected async IIFE rejection abort, got {out:?}");

    // 6. Verify ONLY rows 1, 2, 3 exist (none of the aborted rows 99, 100, 101 leaked).
    let qr = node.query("SELECT k, v FROM kv ORDER BY k", &[], 0).await.unwrap();
    assert_eq!(qr.rows, vec![vec![json!(1), json!("init")], vec![json!(2), json!("a")], vec![json!(3), json!("async_ok")]]);

    node.stop();
}

/// Independent AWS SigV4 verification logic (reimplemented from the AWS SigV4 spec,
/// completely separate from `sqlog::s3log::client`).
fn verify_sigv4(
    method: &str,
    raw_uri: &str,
    headers: &hyper::HeaderMap,
    body: &[u8],
    expected_access_key: &str,
    secret_key: &str,
    expected_region: &str,
) -> Result<(), String> {
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| "missing Authorization header".to_string())?;
    let rest = auth
        .strip_prefix("AWS4-HMAC-SHA256 ")
        .ok_or_else(|| format!("bad auth scheme: {auth}"))?;

    let mut credential = None;
    let mut signed_headers = None;
    let mut provided_sig = None;
    for part in rest.split(',') {
        let part = part.trim();
        if let Some(v) = part.strip_prefix("Credential=") {
            credential = Some(v);
        } else if let Some(v) = part.strip_prefix("SignedHeaders=") {
            signed_headers = Some(v);
        } else if let Some(v) = part.strip_prefix("Signature=") {
            provided_sig = Some(v);
        }
    }
    let credential = credential.ok_or("missing Credential")?;
    let signed_headers = signed_headers.ok_or("missing SignedHeaders")?;
    let provided_sig = provided_sig.ok_or("missing Signature")?;

    let cred_parts: Vec<&str> = credential.split('/').collect();
    if cred_parts.len() != 5 {
        return Err(format!("bad credential format: {credential}"));
    }
    let (ak, date_stamp, region, service, term) =
        (cred_parts[0], cred_parts[1], cred_parts[2], cred_parts[3], cred_parts[4]);
    if ak != expected_access_key || region != expected_region || service != "s3" || term != "aws4_request" {
        return Err(format!("unexpected credential scope: {credential}"));
    }

    let amz_date = headers
        .get("x-amz-date")
        .and_then(|v| v.to_str().ok())
        .ok_or("missing x-amz-date")?;
    if !amz_date.starts_with(date_stamp) || amz_date.len() != 16 {
        return Err(format!("x-amz-date {amz_date} does not match {date_stamp}"));
    }

    let payload_hash = hex_lower(digest::digest(&digest::SHA256, body).as_ref());
    let hdr_payload_hash = headers
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())
        .ok_or("missing x-amz-content-sha256")?;
    if hdr_payload_hash != payload_hash {
        return Err(format!("payload hash mismatch: header={hdr_payload_hash} actual={payload_hash}"));
    }

    let (raw_path, raw_query) = raw_uri.split_once('?').unwrap_or((raw_uri, ""));

    // Canonical query parameters must already be sorted by parameter name.
    let mut query_pairs: Vec<(&str, &str)> = if raw_query.is_empty() {
        Vec::new()
    } else {
        raw_query
            .split('&')
            .map(|p| p.split_once('=').unwrap_or((p, "")))
            .collect()
    };
    let mut sorted_pairs = query_pairs.clone();
    sorted_pairs.sort();
    if query_pairs != sorted_pairs {
        return Err(format!("query parameters not in canonical sorted order: {raw_query}"));
    }
    query_pairs.sort();
    let canonical_query = query_pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");

    let mut canonical_headers = String::new();
    for name in signed_headers.split(';') {
        let val = headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| format!("signed header {name} missing"))?;
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(val.trim());
        canonical_headers.push('\n');
    }

    let canonical_req =
        format!("{method}\n{raw_path}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let canonical_hash = hex_lower(digest::digest(&digest::SHA256, canonical_req.as_bytes()).as_ref());
    let scope = format!("{date_stamp}/{region}/s3/aws4_request");
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{canonical_hash}");

    let hmac_sha256 = |key: &[u8], msg: &[u8]| -> Vec<u8> {
        hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), msg).as_ref().to_vec()
    };
    let k_date = hmac_sha256(format!("AWS4{secret_key}").as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let expected_sig = hex_lower(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    if provided_sig != expected_sig {
        return Err(format!(
            "SigV4 mismatch for {method} {raw_uri}\nexpected: {expected_sig}\nprovided: {provided_sig}\ncanonical:\n{canonical_req}"
        ));
    }
    Ok(())
}

fn hex_lower(bytes: &[u8]) -> String {
    const H: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(H[(b >> 4) as usize] as char);
        out.push(H[(b & 0xf) as usize] as char);
    }
    out
}

fn percent_decode(s: &str) -> Result<String, String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16).ok_or("bad hex")?;
            let lo = (bytes[i + 2] as char).to_digit(16).ok_or("bad hex")?;
            out.push(((hi << 4) | lo) as u8);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|e| e.to_string())
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(c),
        }
    }
    out
}

struct VerifierState {
    access_key: String,
    secret_key: String,
    region: String,
    objects: Mutex<BTreeMap<String, (Bytes, String)>>,
    verified_requests: AtomicU64,
    next_etag: AtomicU64,
    /// Page size for ListObjectsV2 to force multi-page continuation tokens with special chars.
    page_size: usize,
}

async fn start_sigv4_verifier_server(
    state: Arc<VerifierState>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let state = state.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let state = state.clone();
                    async move { handle_sigv4_req(state, req).await }
                });
                let _ = http1::Builder::new().keep_alive(true).serve_connection(io, svc).await;
            });
        }
    });
    (addr, handle)
}

async fn handle_sigv4_req(
    state: Arc<VerifierState>,
    req: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let method = req.method().as_str().to_string();
    let raw_uri = req.uri().to_string();
    let headers = req.headers().clone();
    let body = req.into_body().collect().await.unwrap().to_bytes();

    if let Err(err) = verify_sigv4(
        &method,
        &raw_uri,
        &headers,
        &body,
        &state.access_key,
        &state.secret_key,
        &state.region,
    ) {
        return Ok(Response::builder()
            .status(StatusCode::FORBIDDEN)
            .body(Full::new(Bytes::from(err)))
            .unwrap());
    }
    state.verified_requests.fetch_add(1, Ordering::Relaxed);

    let (raw_path, raw_query) = raw_uri.split_once('?').unwrap_or((&raw_uri, ""));
    let path_without_slash = raw_path.strip_prefix('/').unwrap_or(raw_path);
    let (_bucket, key_enc) = path_without_slash.split_once('/').unwrap_or((path_without_slash, ""));
    let key = percent_decode(key_enc).unwrap();

    let mut qmap: BTreeMap<String, String> = BTreeMap::new();
    if !raw_query.is_empty() {
        for pair in raw_query.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                qmap.insert(percent_decode(k).unwrap(), percent_decode(v).unwrap());
            }
        }
    }

    match method.as_str() {
        "GET" if qmap.get("list-type").map(String::as_str) == Some("2") => {
            let prefix = qmap.get("prefix").map(String::as_str).unwrap_or("");
            let start_after = qmap.get("start-after").map(String::as_str).unwrap_or("");
            let cursor = qmap
                .get("continuation-token")
                .and_then(|t| t.strip_prefix("tok+/<&>=%"))
                .unwrap_or(start_after);

            let objs = state.objects.lock().await;
            let matched: Vec<String> = objs
                .keys()
                .filter(|k| k.starts_with(prefix) && k.as_str() > cursor)
                .cloned()
                .collect();
            let page: Vec<String> = matched.iter().take(state.page_size).cloned().collect();
            let next_token = if matched.len() > state.page_size {
                page.last().map(|last| format!("tok+/<&>=%{last}"))
            } else {
                None
            };
            let mut xml = String::from("<ListBucketResult>");
            for k in &page {
                xml.push_str("<Contents><Key>");
                xml.push_str(&xml_escape(k));
                xml.push_str("</Key></Contents>");
            }
            if let Some(tok) = next_token {
                xml.push_str("<NextContinuationToken>");
                xml.push_str(&xml_escape(&tok));
                xml.push_str("</NextContinuationToken>");
            }
            xml.push_str("</ListBucketResult>");
            Ok(Response::builder()
                .status(StatusCode::OK)
                .body(Full::new(Bytes::from(xml)))
                .unwrap())
        }
        "GET" => {
            let objs = state.objects.lock().await;
            match objs.get(&key) {
                Some((data, etag)) => Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header("etag", etag.as_str())
                    .body(Full::new(data.clone()))
                    .unwrap()),
                None => Ok(Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(Full::new(Bytes::new()))
                    .unwrap()),
            }
        }
        "PUT" => {
            let mut objs = state.objects.lock().await;
            if headers.get("if-none-match").is_some_and(|v| v == "*") && objs.contains_key(&key) {
                return Ok(Response::builder()
                    .status(StatusCode::PRECONDITION_FAILED)
                    .body(Full::new(Bytes::new()))
                    .unwrap());
            }
            if let Some(expected_etag) = headers.get("if-match").and_then(|v| v.to_str().ok()) {
                match objs.get(&key) {
                    Some((_, cur)) if cur == expected_etag => {}
                    Some(_) => {
                        return Ok(Response::builder()
                            .status(StatusCode::PRECONDITION_FAILED)
                            .body(Full::new(Bytes::new()))
                            .unwrap());
                    }
                    None => {
                        return Ok(Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Full::new(Bytes::new()))
                            .unwrap());
                    }
                }
            }
            let etag = format!("\"e-{}\"", state.next_etag.fetch_add(1, Ordering::Relaxed));
            objs.insert(key, (body, etag.clone()));
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header("etag", etag.as_str())
                .body(Full::new(Bytes::new()))
                .unwrap())
        }
        _ => Ok(Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .body(Full::new(Bytes::new()))
            .unwrap()),
    }
}

#[test]
fn hegel_sigv4_verifier_over_netem() {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();

    hegel::Hegel::new(|tc| {
        let bucket = tc.draw(gs::sampled_from(vec![
            "plain-bucket".to_string(),
            "my.bucket_1~test".to_string(),
            "bucket space+pct%".to_string(),
        ]));
        let region = tc.draw(gs::sampled_from(vec![
            "us-east-1".to_string(),
            "eu-central-1".to_string(),
            "ap-northeast-1".to_string(),
        ]));
        let key_suffixes = tc.draw(
            gs::vecs(gs::sampled_from(vec![
                "a b+c".to_string(),
                "üñîçødé/file".to_string(),
                "xml&<>'\"".to_string(),
                "pct%20*~._-".to_string(),
                "nested/dir/obj=1".to_string(),
                "plain-key".to_string(),
            ]))
            .min_size(3)
            .max_size(6),
        );
        let payload_len = tc.draw(gs::integers::<usize>().min_value(0).max_value(4096));
        let slice_bytes = tc.draw(gs::sampled_from(vec![0usize, 13, 64]));

        rt.block_on(async {
            let state = Arc::new(VerifierState {
                access_key: "AKIA_TEST_KEY".to_string(),
                secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCY/SECRET+KEY".to_string(),
                region: region.clone(),
                objects: Mutex::new(BTreeMap::new()),
                verified_requests: AtomicU64::new(0),
                next_etag: AtomicU64::new(1),
                page_size: 2,
            });
            let (srv_addr, srv_handle) = start_sigv4_verifier_server(state.clone()).await;
            let controls = NetEmControls::clean();
            let delay_ms = if slice_bytes == 0 { 1 } else { 0 };
            controls.apply(NetEmProfile {
                c2s_delay_ms: delay_ms,
                s2c_delay_ms: delay_ms,
                c2s_slice: slice_bytes,
                s2c_slice: slice_bytes,
                ..Default::default()
            });
            let proxy = NetEmProxy::start(srv_addr, controls).await;

            let client = S3Client::new(
                &proxy.http_endpoint(),
                &bucket,
                &state.access_key,
                &state.secret_key,
                &region,
            )
            .unwrap();

            let mut expected_keys = BTreeMap::new();
            for (idx, suffix) in key_suffixes.iter().enumerate() {
                let key = format!("dir/{idx:02}-{suffix}");
                let body = Bytes::from(vec![(idx as u8).wrapping_mul(37); payload_len]);
                let etag = client.create(&key, body.clone()).await.unwrap();

                let dup = client.create(&key, body.clone()).await;
                assert!(matches!(dup, Err(PutError::Condition)));

                let body2 = Bytes::from(format!("updated-{idx}-{}", body.len()));
                let etag2 = client.update(&key, &etag, body2.clone()).await.unwrap();
                let stale = client.update(&key, &etag, body.clone()).await;
                assert!(matches!(stale, Err(PutError::Condition)));

                let (got, got_etag) = client.get(&key).await.unwrap().expect("object must exist");
                assert_eq!(got, body2);
                assert_eq!(got_etag, etag2);

                expected_keys.insert(key, body2);
            }

            assert!(client.get("dir/missing key &%").await.unwrap().is_none());
            assert!(matches!(
                client.update("dir/missing key &%", "\"e-0\"", Bytes::from_static(b"x")).await,
                Err(PutError::Condition)
            ));

            let all_listed: Vec<String> = client.list("dir", "").try_collect().await.unwrap();
            let expected_all: Vec<String> = expected_keys.keys().cloned().collect();
            assert_eq!(all_listed, expected_all);

            let pivot = expected_all.first().unwrap();
            let after_listed: Vec<String> = client.list("dir", pivot).try_collect().await.unwrap();
            assert_eq!(after_listed, expected_all[1..]);

            assert!(state.verified_requests.load(Ordering::Relaxed) >= (key_suffixes.len() as u64) * 5 + 4);

            proxy.shutdown();
            srv_handle.abort();
        });
    })
    .settings(hegel::Settings::new().test_cases(25))
    .run();
}

#[test]
fn s3_client_endpoint_url_validation_matrix() {
    for valid in [
        "http://127.0.0.1:9000",
        "http://127.0.0.1:9000/",
        "http://localhost",
        "http://[::1]",
        "http://[::1]:9000",
        "https://s3.us-east-1.amazonaws.com",
        "https://s3.us-east-1.amazonaws.com:443/",
        "https://[::1]",
        "https://[::1]:8443",
    ] {
        assert!(
            S3Client::new(valid, "bucket", "ak", "sk", "us-east-1").is_ok(),
            "expected valid endpoint `{valid}` to succeed"
        );
    }

    for invalid in [
        "",
        "localhost:9000",
        "ftp://127.0.0.1:9000",
        "http://",
        "https://",
        "http://127.0.0.1:9000/extra",
        "https://example.com/a/b",
    ] {
        assert!(
            S3Client::new(invalid, "bucket", "ak", "sk", "us-east-1").is_err(),
            "expected invalid endpoint `{invalid}` to be rejected"
        );
    }
}
