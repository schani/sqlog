mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use bytes::Bytes;
use futures::stream::BoxStream;
use hegel::generators as gs;
use rand::SeedableRng;
use rand::rngs::StdRng;
use serde_json::{Value as Json, json};
use tokio::net::TcpListener;
use tokio::task::AbortHandle;

use sqlog::log::{AppendError, Log};
use sqlog::node::{Node as KvNode, NodeConfig as KvConfig};
use sqlog::s2::S2Log;
use sqlog::s3log::bench::{BenchConfig, run as run_s3log_bench};
use sqlog::s3log::{
    Client as S3ClientKind, Config as S3Config, Outcome as S3Outcome, PutError, Replica, S3Log,
    StateMachine, Store, Submit,
};
use sqlog::sim::log::{Bug, Faults, Net, SimLog, Stream as SimStream};
use sqlog::sql::model::{
    Effect as SqlEffect, FxRecord, Manifest, PageDelta, SnapChunk, SqlTxn, Stmt, TxnOutcome,
    decode, delta, digest, encode, undelta,
};
use sqlog::sql::node::{Logs as SqlLogs, SqlConfig, SqlNode};
use sqlog::sql::vfs::{PAGE_SIZE, Page};
use sqlog::state::{Proc, Value};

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

struct KvNodesGuard(Vec<Arc<KvNode>>);

impl Drop for KvNodesGuard {
    fn drop(&mut self) {
        for n in &self.0 {
            n.stop();
        }
    }
}

async fn serve_router(app: axum::Router) -> (std::net::SocketAddr, AbortHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    })
    .abort_handle();
    (addr, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_http_server_empty_db_min_cmd_errors_and_stop_over_netem() {
    let (s2_addr, s2_state, s2_handle) = start_mock_s2().await;
    let s2_proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    s2_proxy.controls.apply(NetEmProfile {
        c2s_delay_ms: 4,
        s2c_delay_ms: 4,
        c2s_slice: 256,
        s2c_slice: 256,
        ..Default::default()
    });

    let base = format!("{}/v1", s2_proxy.http_endpoint());
    let make_logs = || {
        let base = base.clone();
        async move {
            let cmd = Arc::new(S2Log::connect_base(&base, "http-sql-cmd", "tok", false).await.unwrap());
            let fx = Arc::new(S2Log::connect_base(&base, "http-sql-fx", "tok", false).await.unwrap());
            let snap = Arc::new(S2Log::connect_base(&base, "http-sql-snap", "tok", false).await.unwrap());
            (cmd, fx, snap)
        }
    };

    let (c1, f1, s1) = make_logs().await;
    let (c2, f2, s2) = make_logs().await;
    let prod = SqlNode::start(
        SqlLogs { cmd: c1, fx: f1, snap: s1 },
        SqlConfig {
            producer: true,
            epoch: Duration::from_millis(2),
            snapshot_every: 0,
            ..Default::default()
        },
    );
    let reader = SqlNode::start(
        SqlLogs { cmd: c2, fx: f2, snap: s2 },
        SqlConfig {
            producer: false,
            epoch: Duration::from_millis(2),
            snapshot_every: 0,
            ..Default::default()
        },
    );
    let _nodes_guard = SqlNodesGuard(vec![prod.clone(), reader.clone()]);

    let (prod_addr, prod_srv) = serve_router(sqlog::sql::server::router(prod.clone())).await;
    let (read_addr, read_srv) = serve_router(sqlog::sql::server::router(reader.clone())).await;
    let _servers = AbortGuard(vec![s2_handle, prod_srv, read_srv]);

    let prod_http_proxy = NetEmProxy::start(prod_addr, NetEmControls::clean()).await;
    let read_http_proxy = NetEmProxy::start(read_addr, NetEmControls::clean()).await;
    read_http_proxy.controls.apply(NetEmProfile {
        c2s_delay_ms: 5,
        s2c_delay_ms: 5,
        c2s_slice: 128,
        s2c_slice: 128,
        ..Default::default()
    });

    let client = reqwest::Client::builder().timeout(Duration::from_secs(15)).build().unwrap();
    let prod_url = prod_http_proxy.http_endpoint();
    let read_url = read_http_proxy.http_endpoint();

    // 1. Query on completely empty DB (0 pages) succeeds via HTTP.
    let r = client
        .post(format!("{read_url}/query"))
        .json(&json!({ "sql": "SELECT ?1 + ?2", "params": [19, 23] }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::OK);
    let body: Json = r.json().await.unwrap();
    assert_eq!(body["rows"], json!([[42]]));
    assert_eq!(body["columns"].as_array().unwrap().len(), 1);

    // 2. Status endpoint fields on producer vs reader.
    let st_prod: Json = client.get(format!("{prod_url}/status")).send().await.unwrap().json().await.unwrap();
    let st_read: Json = client.get(format!("{read_url}/status")).send().await.unwrap().json().await.unwrap();
    assert_eq!(st_prod["producer"], json!(true));
    assert_eq!(st_read["producer"], json!(false));
    assert_eq!(st_prod["node"].as_str().unwrap().len(), 16);
    assert_eq!(st_prod["digest"].as_str().unwrap().len(), 16);
    assert_eq!(st_prod["diverged"], json!(0));
    assert_eq!(st_read["diverged"], json!(0));

    // 3. Write transaction via producer HTTP API.
    let r = client
        .post(format!("{prod_url}/txn"))
        .json(&json!({
            "stmts": [
                { "sql": "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)" },
                { "sql": "INSERT INTO items VALUES (?1, ?2)", "params": [1, "alpha"] },
                { "sql": "INSERT INTO items VALUES (?1, ?2)", "params": [2, "beta"] }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::OK);
    let txn_res: Json = r.json().await.unwrap();
    let cmd_seq = txn_res["cmd_seq"].as_u64().unwrap();
    assert!(txn_res["outcome"]["committed"].is_object());

    // 4. Read-your-writes on reader HTTP server using `min_cmd = cmd_seq + 1`.
    let r = client
        .post(format!("{read_url}/query"))
        .json(&json!({
            "sql": "SELECT id, name FROM items ORDER BY id",
            "min_cmd": cmd_seq + 1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::OK);
    let q_res: Json = r.json().await.unwrap();
    assert_eq!(q_res["rows"], json!([[1, "alpha"], [2, "beta"]]));

    // 5. Read-only /query rejects writes and multi-statements with 400 Bad Request.
    for bad_sql in [
        "INSERT INTO items VALUES (99, 'bad')",
        "SELECT 1; SELECT 2",
    ] {
        let r = client
            .post(format!("{read_url}/query"))
            .json(&json!({ "sql": bad_sql }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), reqwest::StatusCode::BAD_REQUEST, "expected 400 for {bad_sql}");
        let err: Json = r.json().await.unwrap();
        assert!(err["error"].as_str().is_some_and(|s| !s.is_empty()));
    }

    // 6. Transaction with constraint violation returns 200 OK with `aborted` outcome.
    let r = client
        .post(format!("{prod_url}/txn"))
        .json(&json!({
            "stmts": [
                { "sql": "INSERT INTO items VALUES (1, 'duplicate')" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::OK);
    let aborted_res: Json = r.json().await.unwrap();
    assert!(aborted_res["outcome"]["aborted"]["error"].as_str().is_some());

    // 7. Quiesce and check matching digests via /status.
    wait_sql_quiesced(
        &[prod.clone(), reader.clone()],
        &s2_state,
        "http-sql-cmd",
        "http-sql-fx",
        "http-sql-snap",
        Duration::from_secs(10),
    )
    .await;
    let st_prod2: Json = client.get(format!("{prod_url}/status")).send().await.unwrap().json().await.unwrap();
    let st_read2: Json = client.get(format!("{read_url}/status")).send().await.unwrap().json().await.unwrap();
    assert_eq!(st_prod2["digest"], st_read2["digest"]);
    assert!(st_prod2["effects_published"].as_u64().unwrap() >= 1);

    // 8. After stopping producer, POST /txn returns 400 Bad Request.
    prod.stop();
    let r = client
        .post(format!("{prod_url}/txn"))
        .json(&json!({ "stmts": [{ "sql": "SELECT 1" }] }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::BAD_REQUEST);
    let err: Json = r.json().await.unwrap();
    assert!(err["error"].as_str().unwrap().contains("stopped"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_http_server_min_seq_scan_limits_unicode_and_stop_over_netem() {
    let (s2_addr, _s2_state, s2_handle) = start_mock_s2().await;
    let s2_proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    s2_proxy.controls.apply(NetEmProfile {
        c2s_delay_ms: 3,
        s2c_delay_ms: 3,
        c2s_slice: 256,
        s2c_slice: 256,
        ..Default::default()
    });

    let base = format!("{}/v1", s2_proxy.http_endpoint());
    let log1 = Arc::new(S2Log::connect_base(&base, "http-kv-log", "tok", false).await.unwrap());
    let log2 = Arc::new(S2Log::connect_base(&base, "http-kv-log", "tok", false).await.unwrap());

    let cfg = KvConfig {
        epoch: Duration::from_millis(2),
        ..Default::default()
    };
    let n1 = KvNode::start(log1, cfg.clone());
    let n2 = KvNode::start(log2, cfg);
    let _nodes_guard = KvNodesGuard(vec![n1.clone(), n2.clone()]);

    let (addr1, srv1) = serve_router(sqlog::server::router(n1.clone())).await;
    let (addr2, srv2) = serve_router(sqlog::server::router(n2.clone())).await;
    let _servers = AbortGuard(vec![s2_handle, srv1, srv2]);

    let proxy1 = NetEmProxy::start(addr1, NetEmControls::clean()).await;
    let proxy2 = NetEmProxy::start(addr2, NetEmControls::clean()).await;
    let client = reqwest::Client::builder().timeout(Duration::from_secs(15)).build().unwrap();
    let url1 = proxy1.http_endpoint();
    let url2 = proxy2.http_endpoint();

    // 1. Put, Incr, Transfer (committed + aborted), Delete via node 1 HTTP API.
    let r = client
        .post(format!("{url1}/txn"))
        .json(&Proc::Put { key: "acct_a".into(), value: Value::Int(100) })
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::OK);
    let r1: Json = r.json().await.unwrap();
    assert_eq!(r1["outcome"], json!("committed"));

    let r2: Json = client
        .post(format!("{url1}/txn"))
        .json(&Proc::Transfer { from: "acct_a".into(), to: "acct_b".into(), amount: 40 })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r2["outcome"], json!("committed"));

    let r3: Json = client
        .post(format!("{url1}/txn"))
        .json(&Proc::Transfer { from: "acct_a".into(), to: "acct_b".into(), amount: 999 })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(r3["outcome"]["aborted"].as_str().is_some());

    // Unicode / special-char key round-trip through URL percent encoding.
    let unicode_key = "café-item+1";
    let r4: Json = client
        .post(format!("{url1}/txn"))
        .json(&Proc::Put { key: unicode_key.into(), value: Value::Text("espresso".into()) })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let seq4 = r4["seq"].as_u64().unwrap();

    // 2. Read-your-writes on node 2 with min_seq = seq4 + 1 (wait_applied covers records < min_seq).
    let get_b: Json = client
        .get(format!("{url2}/get/acct_b?min_seq={}", seq4 + 1))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(get_b["value"], json!(40));
    assert!(get_b["seq"].as_u64().unwrap() > seq4);

    let get_u: Json = client
        .get(format!("{url2}/get/caf%C3%A9-item%2B1?min_seq={}", seq4 + 1))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(get_u["key"], json!(unicode_key));
    assert_eq!(get_u["value"], json!("espresso"));

    // 3. Insert 120 keys under prefix `p/` concurrently to test default scan limit (100), limit=0, limit=150.
    let mut last_seq = seq4;
    let mut futs = Vec::new();
    for i in 0..120 {
        let c = client.clone();
        let u = url1.clone();
        futs.push(tokio::spawn(async move {
            let res: Json = c
                .post(format!("{u}/txn"))
                .json(&Proc::Put { key: format!("p/{i:03}"), value: Value::Int(i) })
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            res["seq"].as_u64().unwrap()
        }));
    }
    for f in futs {
        last_seq = last_seq.max(f.await.unwrap());
    }

    // Default limit = 100.
    let scan_default: Json = client
        .get(format!("{url2}/scan?prefix=p/&min_seq={}", last_seq + 1))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let items_default = scan_default["items"].as_array().unwrap();
    assert_eq!(items_default.len(), 100);
    assert_eq!(items_default[0][0], json!("p/000"));
    assert_eq!(items_default[99][0], json!("p/099"));

    // Explicit limit = 0.
    let scan_zero: Json = client
        .get(format!("{url2}/scan?prefix=p/&limit=0&min_seq={}", last_seq + 1))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(scan_zero["items"].as_array().unwrap().len(), 0);

    // Explicit limit = 150 returns all 120 keys.
    let scan_all: Json = client
        .get(format!("{url2}/scan?prefix=p/&limit=150&min_seq={}", last_seq + 1))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let items_all = scan_all["items"].as_array().unwrap();
    assert_eq!(items_all.len(), 120);
    assert_eq!(items_all[119][0], json!("p/119"));

    // 4. Status parity across nodes once caught up.
    let _ = n1.get("p/119", last_seq + 1).await;
    let _ = n2.get("p/119", last_seq + 1).await;
    let st1: Json = client.get(format!("{url1}/status")).send().await.unwrap().json().await.unwrap();
    let st2: Json = client.get(format!("{url2}/status")).send().await.unwrap().json().await.unwrap();
    assert_eq!(st1["state_hash"], st2["state_hash"]);
    assert_eq!(st1["keys"], st2["keys"]);
    assert_eq!(st1["txns_applied"], st2["txns_applied"]);
    assert_eq!(st1["next_seq"], st2["next_seq"]);

    // 5. After stop(), KV HTTP POST /txn returns 503 Service Unavailable.
    n1.stop();
    let r = client
        .post(format!("{url1}/txn"))
        .json(&Proc::Delete { key: "acct_a".into() })
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    let err: Json = r.json().await.unwrap();
    assert!(err["error"].as_str().unwrap().contains("stopped"));
}

#[derive(Default)]
struct CustomS2Behavior {
    create_status: Mutex<axum::http::StatusCode>,
    patch_status: Mutex<axum::http::StatusCode>,
    append_resp: Mutex<Option<(axum::http::StatusCode, String)>>,
    read_resp: Mutex<Option<(axum::http::StatusCode, String)>>,
    last_append_body: Mutex<Option<Json>>,
    patch_count: AtomicUsize,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s2log_protocol_edge_cases_and_error_paths_over_netem() {
    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    let beh = Arc::new(CustomS2Behavior {
        create_status: Mutex::new(StatusCode::CONFLICT),
        patch_status: Mutex::new(StatusCode::FORBIDDEN),
        ..Default::default()
    });

    let app = axum::Router::new()
        .route(
            "/v1/streams",
            axum::routing::post(|State(b): State<Arc<CustomS2Behavior>>| async move {
                let st = *b.create_status.lock().unwrap();
                (st, "create-resp")
            }),
        )
        .route(
            "/v1/streams/{stream}",
            axum::routing::patch(|State(b): State<Arc<CustomS2Behavior>>| async move {
                b.patch_count.fetch_add(1, Ordering::Relaxed);
                let st = *b.patch_status.lock().unwrap();
                (st, "patch-resp")
            }),
        )
        .route(
            "/v1/streams/{stream}/records",
            axum::routing::post(
                |State(b): State<Arc<CustomS2Behavior>>, axum::Json(body): axum::Json<Json>| async move {
                    *b.last_append_body.lock().unwrap() = Some(body);
                    let (st, resp) = b.append_resp.lock().unwrap().clone().unwrap_or((
                        StatusCode::OK,
                        json!({ "start": { "seq_num": 7 } }).to_string(),
                    ));
                    (st, [("content-type", "application/json")], resp).into_response()
                },
            )
            .get(|State(b): State<Arc<CustomS2Behavior>>| async move {
                let (st, resp) = b.read_resp.lock().unwrap().clone().unwrap_or((
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "{}".to_string(),
                ));
                (st, [("content-type", "application/json")], resp).into_response()
            }),
        )
        .with_state(beh.clone());

    let (srv_addr, srv_handle) = serve_router(app).await;
    let _guard = AbortGuard(vec![srv_handle]);
    let proxy = NetEmProxy::start(srv_addr, NetEmControls::clean()).await;
    proxy.controls.apply(NetEmProfile {
        c2s_delay_ms: 2,
        s2c_delay_ms: 2,
        c2s_slice: 64,
        s2c_slice: 64,
        ..Default::default()
    });
    let base = format!("{}/v1", proxy.http_endpoint());

    // 1. connect_base succeeds on 409 Conflict + 403 Forbidden on PATCH retain_forever.
    let log = S2Log::connect_base(&base, "edge-stream", "secret-tok", true).await.unwrap();
    assert_eq!(beh.patch_count.load(Ordering::Relaxed), 1);

    // 2. connect_base fails when POST /streams returns 500.
    *beh.create_status.lock().unwrap() = StatusCode::INTERNAL_SERVER_ERROR;
    let err = S2Log::connect_base(&base, "edge-stream", "secret-tok", false).await.err().unwrap();
    assert!(format!("{err:#}").contains("500"));

    // 3. append: 412 with valid seq_num_mismatch -> AppendError::Mismatch { tail }.
    *beh.append_resp.lock().unwrap() = Some((
        StatusCode::PRECONDITION_FAILED,
        json!({ "seq_num_mismatch": 42 }).to_string(),
    ));
    match log.append(Some(10), Bytes::from_static(b"hi")).await {
        Err(AppendError::Mismatch { tail: 42 }) => {}
        other => panic!("expected Mismatch(42), got {other:?}"),
    }

    // 4. append: 412 with missing seq_num_mismatch -> AppendError::Other.
    *beh.append_resp.lock().unwrap() = Some((StatusCode::PRECONDITION_FAILED, "{}".to_string()));
    assert!(matches!(
        log.append(Some(10), Bytes::from_static(b"hi")).await,
        Err(AppendError::Other(_))
    ));

    // 5. append: 412 with non-JSON HTML body -> AppendError::Other.
    *beh.append_resp.lock().unwrap() =
        Some((StatusCode::PRECONDITION_FAILED, "<html>bad gateway</html>".to_string()));
    assert!(matches!(
        log.append(Some(10), Bytes::from_static(b"hi")).await,
        Err(AppendError::Other(_))
    ));

    // 6. append: 503 -> AppendError::Other.
    *beh.append_resp.lock().unwrap() =
        Some((StatusCode::SERVICE_UNAVAILABLE, "overloaded".to_string()));
    assert!(matches!(
        log.append(None, Bytes::from_static(b"hi")).await,
        Err(AppendError::Other(_))
    ));

    // 7. read: 416 Range Not Satisfiable -> Ok(vec![]).
    *beh.read_resp.lock().unwrap() = Some((StatusCode::RANGE_NOT_SATISFIABLE, "{}".to_string()));
    assert!(log.read(0, Duration::ZERO).await.unwrap().is_empty());

    // 8. read: command record classification (only single empty-name header is command=true).
    *beh.read_resp.lock().unwrap() = Some((
        StatusCode::OK,
        json!({
            "records": [
                { "seq_num": 0, "body": B64.encode(b"cmd"), "headers": [["", B64.encode("trim")]] },
                { "seq_num": 1, "body": B64.encode(b"hdr"), "headers": [["k", B64.encode("v")]] },
                { "seq_num": 2, "body": B64.encode(b"two"), "headers": [["", "a"], ["", "b"]] },
                { "seq_num": 3, "body": B64.encode(b"plain") }
            ]
        })
        .to_string(),
    ));
    let recs = log.read(0, Duration::ZERO).await.unwrap();
    assert_eq!(recs.len(), 4);
    assert!(recs[0].command && recs[0].body.as_ref() == b"cmd");
    assert!(!recs[1].command && recs[1].body.as_ref() == b"hdr");
    assert!(!recs[2].command && recs[2].body.as_ref() == b"two");
    assert!(!recs[3].command && recs[3].body.as_ref() == b"plain");

    // 9. read: invalid base64 body -> Err.
    *beh.read_resp.lock().unwrap() = Some((
        StatusCode::OK,
        json!({ "records": [{ "seq_num": 0, "body": "!!!not-base64!!!" }] }).to_string(),
    ));
    assert!(log.read(0, Duration::ZERO).await.is_err());

    // 10. trim sends exact wire format and surfaces 500 errors.
    *beh.append_resp.lock().unwrap() =
        Some((StatusCode::OK, json!({ "start": { "seq_num": 5 } }).to_string()));
    log.trim(99).await.unwrap();
    let sent = beh.last_append_body.lock().unwrap().clone().unwrap();
    assert_eq!(sent["records"][0]["headers"], json!([["", B64.encode("trim")]]));
    assert_eq!(sent["records"][0]["body"], json!(B64.encode(99u64.to_be_bytes())));

    *beh.append_resp.lock().unwrap() =
        Some((StatusCode::INTERNAL_SERVER_ERROR, "disk full".to_string()));
    assert!(log.trim(100).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simlog_faults_max_record_size_outage_partition_trim_and_bugs() {
    let clean_faults = Faults {
        max_latency_ms: 2,
        spike: 0.0,
        drop: 0.0,
        lost_ack: 0.0,
        ghost: 0.0,
        read_error: 0.0,
        short_read: 0.0,
        empty_read: 0.0,
    };

    // 1. Oversized record (> 1_000_000 bytes) is dropped; valid record succeeds.
    let net = Net::new(StdRng::seed_from_u64(1), clean_faults.clone(), Bug::None);
    let stream = Arc::new(SimStream::default());
    let n1 = SimLog { stream: stream.clone(), net: net.clone(), node: 1 };
    let n2 = SimLog { stream: stream.clone(), net: net.clone(), node: 2 };

    let oversized = Bytes::from(vec![0xAB; 1_000_001]);
    assert!(matches!(n1.append(Some(0), oversized).await, Err(AppendError::Other(_))));
    assert_eq!(stream.len(), 0);
    assert_eq!(n1.append(Some(0), Bytes::from_static(b"ok0")).await.unwrap(), 0);
    assert_eq!(n2.append(Some(1), Bytes::from_static(b"ok1")).await.unwrap(), 1);

    // 2. Per-node partition isolates only node 1; node 2 keeps appending & reading.
    net.partition(1, true);
    assert_eq!(n2.append(Some(2), Bytes::from_static(b"ok2")).await.unwrap(), 2);
    let recs = n2.read(0, Duration::from_millis(50)).await.unwrap();
    assert_eq!(recs.len(), 3);
    assert!(matches!(n1.append(None, Bytes::from_static(b"blocked")).await, Err(AppendError::Other(_))));
    net.partition(1, false);
    assert_eq!(n1.append(Some(3), Bytes::from_static(b"healed")).await.unwrap(), 3);

    // 3. Nested outage refcounting: two outage(true) calls require two outage(false) calls.
    net.outage(true);
    net.outage(true);
    net.outage(false);
    assert!(matches!(n2.append(None, Bytes::from_static(b"still-out")).await, Err(AppendError::Other(_))));
    net.outage(false);
    assert_eq!(n2.append(Some(4), Bytes::from_static(b"back")).await.unwrap(), 4);

    // 4. Trim never trims past its own record and never moves backwards.
    // Stream currently has 5 records (0..5). Trim record itself lands at seq 5, so target=100 clamps to 6.
    n1.trim(100).await.unwrap();
    // Wait up to 3s for SimLog's randomized 0..2000ms trim delay to fire.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while stream.start() == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(stream.start(), 6, "trim must clamp to tail+1");
    // A lower trim(1) must never move start backwards.
    n1.trim(1).await.unwrap();
    tokio::time::sleep(Duration::from_millis(2100)).await;
    assert_eq!(stream.start(), 6, "trim point must be monotonic");

    // 5. Bug::IgnoreExpected lets mismatched expected seq land.
    let net_ign = Net::new(StdRng::seed_from_u64(2), clean_faults.clone(), Bug::IgnoreExpected);
    let st_ign = Arc::new(SimStream::default());
    let log_ign = SimLog { stream: st_ign.clone(), net: net_ign, node: 1 };
    assert_eq!(log_ign.append(Some(999), Bytes::from_static(b"ignored")).await.unwrap(), 0);
    assert_eq!(st_ign.len(), 1);

    // 6. Bug::ForgetAcked returns Ok without landing when enabled.
    let net_fgt = Net::new(StdRng::seed_from_u64(42), clean_faults, Bug::ForgetAcked);
    net_fgt.set_enabled(true);
    let st_fgt = Arc::new(SimStream::default());
    let log_fgt = SimLog { stream: st_fgt.clone(), net: net_fgt, node: 1 };
    let mut forgot = false;
    for _ in 0..2000 {
        let before = st_fgt.len();
        let seq = log_fgt.append(None, Bytes::from_static(b"x")).await.unwrap();
        if st_fgt.len() == before {
            assert_eq!(seq, before);
            forgot = true;
            break;
        }
    }
    assert!(forgot, "Bug::ForgetAcked should drop at least one acked record within 2000 appends");
}

struct CountingStore {
    inner: Arc<dyn Store>,
    ops: Arc<AtomicU64>,
}

#[async_trait]
impl Store for CountingStore {
    async fn get(&self, key: &str) -> anyhow::Result<Option<(Bytes, String)>> {
        self.ops.fetch_add(1, Ordering::Relaxed);
        self.inner.get(key).await
    }

    async fn create(&self, key: &str, body: Bytes) -> Result<String, PutError> {
        self.ops.fetch_add(1, Ordering::Relaxed);
        self.inner.create(key, body).await
    }

    async fn update(&self, key: &str, etag: &str, body: Bytes) -> Result<String, PutError> {
        self.ops.fetch_add(1, Ordering::Relaxed);
        self.inner.update(key, etag, body).await
    }

    fn list<'a>(&'a self, dir: &str, after: &str) -> BoxStream<'a, anyhow::Result<String>> {
        self.ops.fetch_add(1, Ordering::Relaxed);
        self.inner.list(dir, after)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3log_bench_early_error_aborts_background_tasks_and_modes() {
    // 1. Config validation errors return Err cleanly without spawning tasks.
    let base_log = S3Log::new(
        sqlog::s3log::memory(),
        "val",
        S3Config { lag: Duration::from_millis(50), poll: Duration::from_millis(5), max_batch: 20 },
    );
    let valid = || BenchConfig {
        clients: 2,
        producers: 1,
        readers: 1,
        duration: Duration::from_millis(100),
        kill_producer_after: None,
        slow_frac: 0.0,
        output: None,
        no_wait: false,
        every_writer_produces: false,
        writers_produce: None,
    };
    assert!(run_s3log_bench(base_log.clone(), BenchConfig { clients: 0, ..valid() }).await.is_err());
    assert!(run_s3log_bench(base_log.clone(), BenchConfig { duration: Duration::ZERO, ..valid() }).await.is_err());
    assert!(run_s3log_bench(base_log.clone(), BenchConfig { slow_frac: 1.5, ..valid() }).await.is_err());
    assert!(
        run_s3log_bench(
            base_log.clone(),
            BenchConfig {
                writers_produce: Some(Duration::from_millis(20)..=Duration::from_millis(10)),
                ..valid()
            },
        )
        .await
        .is_err()
    );
    assert!(
        run_s3log_bench(
            base_log.clone(),
            BenchConfig { producers: 1, kill_producer_after: Some(Duration::from_millis(10)), ..valid() },
        )
        .await
        .is_err()
    );

    // 2. Early error on writing JSON report MUST abort all producer/reader/killer tasks (AbortOnDrop).
    let ops = Arc::new(AtomicU64::new(0));
    let counting_store: Arc<dyn Store> =
        Arc::new(CountingStore { inner: sqlog::s3log::memory(), ops: ops.clone() });
    let err_log = S3Log::new(
        counting_store,
        "early-err",
        S3Config { lag: Duration::from_millis(40), poll: Duration::from_millis(5), max_batch: 20 },
    );
    let bad_path = std::env::temp_dir()
        .join(format!("sqlog_nonexistent_dir_{}", rand::random::<u64>()))
        .join("report.json");
    let res = run_s3log_bench(
        err_log,
        BenchConfig {
            clients: 3,
            producers: 2,
            readers: 2,
            duration: Duration::from_millis(200),
            kill_producer_after: Some(Duration::from_secs(60)),
            slow_frac: 0.1,
            output: Some(bad_path),
            no_wait: false,
            every_writer_produces: false,
            writers_produce: None,
        },
    )
    .await;
    assert!(res.is_err(), "writing report to nonexistent dir should return Err");

    // Allow any already-in-flight abort to settle, then verify zero store activity afterwards.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let ops_a = ops.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let ops_b = ops.load(Ordering::Relaxed);
    assert_eq!(
        ops_a, ops_b,
        "background producer/reader tasks leaked after early error return ({ops_a} -> {ops_b})"
    );

    // 3. Run with kill_producer_after + JSON output report + verify report fields.
    let report_path = std::env::temp_dir().join(format!("sqlog_s3_report_{}.json", rand::random::<u64>()));
    let log_kill = S3Log::new(
        sqlog::s3log::memory(),
        "kill-mode",
        S3Config { lag: Duration::from_millis(60), poll: Duration::from_millis(5), max_batch: 30 },
    );
    let ok = run_s3log_bench(
        log_kill,
        BenchConfig {
            clients: 6,
            producers: 2,
            readers: 1,
            duration: Duration::from_millis(400),
            kill_producer_after: Some(Duration::from_millis(120)),
            slow_frac: 0.1,
            output: Some(report_path.clone()),
            no_wait: false,
            every_writer_produces: false,
            writers_produce: None,
        },
    )
    .await
    .unwrap();
    assert!(ok, "kill_producer_after bench should pass");
    let report: Json = serde_json::from_str(&std::fs::read_to_string(&report_path).unwrap()).unwrap();
    let _ = std::fs::remove_file(&report_path);
    assert_eq!(report["pass"], json!(true));
    assert!(report["commands"].as_u64().unwrap() > 0);
    assert!(report["acked"].as_u64().unwrap() > 0);
    assert!(!report["effect_sizes"].as_array().unwrap().is_empty());

    // 4. Run with every_writer_produces + no_wait = true.
    let log_ewp = S3Log::new(
        sqlog::s3log::memory(),
        "ewp-nowait",
        S3Config { lag: Duration::from_millis(50), poll: Duration::from_millis(5), max_batch: 30 },
    );
    let ok = run_s3log_bench(
        log_ewp,
        BenchConfig {
            clients: 4,
            producers: 0,
            readers: 0,
            duration: Duration::from_millis(300),
            kill_producer_after: None,
            slow_frac: 0.05,
            output: None,
            no_wait: true,
            every_writer_produces: true,
            writers_produce: None,
        },
    )
    .await
    .unwrap();
    assert!(ok, "every_writer_produces + no_wait bench should pass");
}

#[hegel::test(test_cases = 40)]
fn hegel_sql_model_delta_undelta_encode_decode_digest(tc: hegel::TestCase) {
    let base_fill: u8 = tc.draw(gs::integers::<u8>());
    let base_vec = vec![base_fill; PAGE_SIZE];
    let base: Page = base_vec.clone().into();

    // Choose whether to mutate sparsely (< half) or densely (>= half) of the page.
    let dense: bool = tc.draw(gs::booleans());
    let mut modified = base_vec.clone();
    let n_changes = if dense {
        tc.draw(gs::integers::<usize>().min_value(PAGE_SIZE / 2).max_value(PAGE_SIZE))
    } else {
        tc.draw(gs::integers::<usize>().min_value(0).max_value(PAGE_SIZE / 2 - 1))
    };
    let xor_mask: u8 = tc.draw(gs::integers::<u8>().min_value(1));
    for b in modified.iter_mut().take(n_changes) {
        *b ^= xor_mask;
    }
    let page: Page = modified.clone().into();
    let pgno: u32 = tc.draw(gs::integers::<u32>().min_value(1).max_value(10_000));

    // delta with base: XOR iff changed bytes < PAGE_SIZE / 2.
    let d = delta(pgno, &page, Some(&base));
    assert_eq!(d.xor, !dense);
    assert_eq!(d.pgno, pgno);
    let restored = undelta(&d, Some(&base)).unwrap();
    assert_eq!(&*restored, &*page);

    // If XOR delta, undelta without base must error.
    if d.xor {
        assert!(undelta(&d, None).is_err());
    }

    // delta without base is always full page and round-trips cleanly.
    let d_full = delta(pgno, &page, None);
    assert!(!d_full.xor);
    assert_eq!(&*undelta(&d_full, None).unwrap(), &*page);

    // Wrong-length PageDelta is rejected.
    let bad_len = PageDelta { pgno, xor: false, data: vec![0; PAGE_SIZE - 1] };
    assert!(undelta(&bad_len, Some(&base)).is_err());

    // Digest sensitivity: changing any byte or db_pages changes digest.
    let db_pages: u32 = tc.draw(gs::integers::<u32>().min_value(1).max_value(1000));
    let d1 = digest(&[(pgno, page.clone())], db_pages);
    let d2 = digest(&[(pgno, page.clone())], db_pages.wrapping_add(1));
    assert_ne!(d1, d2);
    let flip_idx: usize = tc.draw(gs::integers::<usize>().min_value(0).max_value(PAGE_SIZE - 1));
    let mut flipped = modified;
    flipped[flip_idx] ^= 0x01;
    let d3 = digest(&[(pgno, Page::from(flipped))], db_pages);
    assert_ne!(d1, d3);

    // FxRecord::Effect, FxRecord::Snapshot, SnapChunk, SqlTxn encode/decode round-trip.
    let effect = FxRecord::Effect(SqlEffect {
        producer: 7,
        base: 3,
        cmd_from: 10,
        cmd_to: 12,
        db_pages,
        pages: vec![d],
        outcomes: vec![],
        digest: d1,
    });
    let encoded = encode(&effect);
    match decode::<FxRecord>(&encoded).unwrap() {
        FxRecord::Effect(e) => {
            assert_eq!(e.digest, d1);
            assert_eq!(e.db_pages, db_pages);
            assert_eq!(e.pages.len(), 1);
            assert_eq!(&*undelta(&e.pages[0], Some(&base)).unwrap(), &*page);
        }
        FxRecord::Snapshot(_) => panic!("expected Effect"),
    }

    let snap = FxRecord::Snapshot(Manifest {
        writer: 9,
        version: 4,
        cmd_next: 12,
        db_pages,
        digest: d1,
        chunks: vec![0, 1],
    });
    match decode::<FxRecord>(&encode(&snap)).unwrap() {
        FxRecord::Snapshot(m) => {
            assert_eq!(m.digest, d1);
            assert_eq!(m.chunks, vec![0, 1]);
        }
        FxRecord::Effect(_) => panic!("expected Snapshot"),
    }

    let chunk = SnapChunk { version: 4, first_pgno: 1, data: base_vec };
    let dec_chunk: SnapChunk = decode(&encode(&chunk)).unwrap();
    assert_eq!(dec_chunk.version, 4);
    assert_eq!(dec_chunk.data.len(), PAGE_SIZE);

    let txn = SqlTxn {
        stmts: vec![Stmt { sql: "SELECT ?1".into(), params: vec![json!(pgno)] }],
        js: None,
        args: Json::Null,
    };
    let dec_txn: SqlTxn = decode(&encode(&txn)).unwrap();
    assert_eq!(dec_txn.stmts.len(), 1);

    let outcome = TxnOutcome::Committed { changes: 1, rows: vec![vec![json!(null)]], result: Some(Json::Null) };
    assert_eq!(decode::<TxnOutcome>(&encode(&outcome)).unwrap(), outcome);

    // Corrupt zstd bytes fail decode cleanly.
    assert!(decode::<FxRecord>(b"not valid zstd").is_err());
}

#[derive(Clone, Default, PartialEq, Debug)]
struct KvCounter(BTreeMap<String, i64>);

impl StateMachine for KvCounter {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        let s = std::str::from_utf8(body).unwrap_or("");
        if let Some((k, v)) = s.split_once('=')
            && let Ok(delta) = v.parse::<i64>()
        {
            let e = self.0.entry(k.to_string()).or_default();
            *e += delta;
            return e.to_string().into_bytes();
        }
        b"noop".to_vec()
    }
}

#[hegel::test(test_cases = 12)]
fn hegel_s3log_multi_producer_and_passive_driver_over_netem(tc: hegel::TestCase) {
    let lag_ms: u64 = tc.draw(gs::integers::<u64>().min_value(35).max_value(90));
    let max_batch: usize = tc.draw(gs::integers::<usize>().min_value(2).max_value(12));
    let delay_ms: u64 = tc.draw(gs::integers::<u64>().min_value(0).max_value(5));
    let slice: usize = tc.draw(gs::sampled_from(vec![0usize, 128, 512]));
    let use_lean: bool = tc.draw(gs::booleans());

    let n_cmds: usize = tc.draw(gs::integers::<usize>().min_value(4).max_value(14));
    let mut cmds = Vec::with_capacity(n_cmds);
    for _ in 0..n_cmds {
        let key_idx: u8 = tc.draw(gs::integers::<u8>().min_value(0).max_value(3));
        let add: i64 = tc.draw(gs::integers::<i64>().min_value(-5).max_value(10));
        let slow: bool = tc.draw(gs::booleans());
        let use_driver: bool = tc.draw(gs::booleans());
        cmds.push((format!("k{key_idx}={add}"), slow, use_driver));
    }

    let rt = local_rt();
    rt.block_on(async move {
        let (s3_addr, s3_handle) = start_s3mem().await;
        let proxy = NetEmProxy::start(s3_addr, NetEmControls::clean()).await;
        proxy.controls.apply(NetEmProfile {
            c2s_delay_ms: delay_ms,
            s2c_delay_ms: delay_ms,
            c2s_slice: slice,
            s2c_slice: slice,
            ..Default::default()
        });

        let kind = if use_lean { S3ClientKind::Lean } else { S3ClientKind::ObjectStore };
        let store = sqlog::s3log::s3_with(
            kind,
            &proxy.http_endpoint(),
            "test-bucket",
            "ak",
            "sk",
            "us-east-1",
        )
        .unwrap();
        let prefix = format!("hegel-s3-{:016x}", rand::random::<u64>());
        let log = S3Log::new(
            store,
            &prefix,
            S3Config {
                lag: Duration::from_millis(lag_ms),
                poll: Duration::from_millis(5),
                max_batch,
            },
        );

        let (p0, h0) = Replica::start(log.clone(), KvCounter::default(), true);
        let (p1, h1) = Replica::start(log.clone(), KvCounter::default(), true);
        let (rd, hr) = Replica::start(log.clone(), KvCounter::default(), false);
        let drv = Replica::passive(log.clone(), KvCounter::default());
        let _guard = AbortGuard(vec![s3_handle, h0, h1, hr]);

        let wait = Duration::from_secs(10);
        let mut observed = Vec::new();
        let mut futs = Vec::new();
        for (payload, slow, use_driver) in cmds {
            let log_c = log.clone();
            let rd_c = rd.clone();
            let drv_c = drv.clone();
            let pause = if slow {
                Duration::from_millis(lag_ms + 30)
            } else {
                Duration::ZERO
            };
            futs.push(tokio::spawn(async move {
                let sub = log_c.submit(payload.into_bytes(), pause).await;
                let name = match &sub {
                    Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
                };
                let out = if use_driver {
                    tokio::time::timeout(
                        wait,
                        drv_c.drive(&name, Duration::from_millis(5)..=Duration::from_millis(15)),
                    )
                    .await
                    .expect("drive timed out")
                    .expect("drive error")
                } else {
                    tokio::time::timeout(wait, rd_c.wait_outcome(&name))
                        .await
                        .expect("wait_outcome timed out")
                        .expect("wait_outcome error")
                };
                (sub, name, out)
            }));
        }
        for f in futs {
            observed.push(f.await.unwrap());
        }

        // Drain with a final acked sentinel so every earlier command is decided.
        let fin = loop {
            if let Submit::Acked(n) = log.submit(b"k0=0".to_vec(), Duration::ZERO).await {
                break n;
            }
        };
        let fin_out = tokio::time::timeout(wait, rd.wait_outcome(&fin)).await.unwrap().unwrap();
        assert!(matches!(fin_out, S3Outcome::Ran(_)));

        // Ground truth from effects log.
        let effects = log.effects().await.unwrap();
        let mut ran = BTreeMap::new();
        let mut replay = KvCounter::default();
        for fx in &effects {
            for t in &fx.txns {
                let res = replay.execute(&t.body);
                assert_eq!(res, t.result, "replay mismatch for {}", t.name);
                assert!(ran.insert(t.name.clone(), t.result.clone()).is_none(), "duplicate {}", t.name);
            }
        }

        // Verify every submitted command matches effects log and a caught-up passive replica's `wait_outcome` (exercises `find()`).
        let late_reader = Replica::passive(log.clone(), KvCounter::default());
        late_reader.catch_up().await.unwrap();
        for (sub, name, out) in &observed {
            if let Submit::Acked(_) = sub {
                assert!(ran.contains_key(name), "acked command {name} was not effected");
            }
            let truth = ran
                .get(name)
                .map_or(S3Outcome::Dead, |r| S3Outcome::Ran(r.clone()));
            assert_eq!(out, &truth, "client outcome disagreed with effects for {name}");
            let found = tokio::time::timeout(wait, late_reader.wait_outcome(name))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(found, truth, "late_reader.wait_outcome disagreed for {name}");
        }

        // Catch up all replicas and assert identical state and zero divergence.
        drv.catch_up().await.unwrap();
        for r in [&p0, &p1, &rd, &drv, &late_reader] {
            let deadline = tokio::time::Instant::now() + wait;
            while r.progress().0 <= effects.len() as u64 && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(r.state(), replay, "replica state diverged from replay");
            assert_eq!(r.stats.diverged.load(Ordering::Relaxed), 0);
        }
    });
}
