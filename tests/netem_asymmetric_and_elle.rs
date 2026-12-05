mod common;

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{patch, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use futures::TryStreamExt;
use hegel::TestCase;
use hegel::generators as gs;
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonVal, json};
use sqlog::bench_distributed::{self, Identity, Worker};
use sqlog::log::Log;
use sqlog::node::{AppendMode, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::s3log::client::S3Client;
use sqlog::s3log::{Config, Outcome, Replica, S3Log, StateMachine, Store, Submit, s3_lean};
use sqlog::sim::checker::{Mop, Op, Order, Status, check, parse_list};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep, timeout, timeout_at};

use common::{NetEmControls, NetEmProfile, NetEmProxy, rt, start_s3mem};

// =========================================================================
// 1. Adversarial raw HTTP/1.1 & XML edge cases for S3Client over NetEm
// =========================================================================

async fn spawn_raw_scripted_http(responses: Vec<Vec<u8>>) -> (SocketAddr, Arc<AtomicUsize>, AbortHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let idx = Arc::new(AtomicUsize::new(0));
    let idx_clone = idx.clone();
    let responses = Arc::new(responses);
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else { break };
            let _ = sock.set_nodelay(true);
            let idx = idx_clone.clone();
            let responses = responses.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                loop {
                    let mut req = Vec::new();
                    let ok = loop {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => break false,
                            Ok(n) => {
                                req.extend_from_slice(&buf[..n]);
                                if req.windows(4).any(|w| w == b"\r\n\r\n") {
                                    break true;
                                }
                            }
                        }
                    };
                    if !ok {
                        break;
                    }
                    let i = idx.fetch_add(1, Relaxed);
                    let Some(resp) = responses.get(i) else { break };
                    if sock.write_all(resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    })
    .abort_handle();
    (addr, idx, handle)
}

#[hegel::test(test_cases = 30)]
fn s3client_adversarial_http11_and_xml_over_netem(tc: TestCase) {
    let slice = tc.draw(gs::sampled_from(vec![0usize, 1, 3, 7, 19]));
    let scenario = tc.draw(gs::integers::<u8>().min_value(0).max_value(5));
    let payload_len = tc.draw(gs::integers::<usize>().min_value(0).max_value(64));
    let payload: Vec<u8> = (0..payload_len).map(|i| b'a' + (i % 26) as u8).collect();

    rt().block_on(async {
        match scenario {
            // 0: 100 Continue + 102 Processing before 200 OK chunked with extensions & trailers,
            // followed by a keep-alive reused request on the same connection!
            0 => {
                let mut r1 = b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 102 Processing\r\n\r\nHTTP/1.1 200 OK\r\nTransfer-Encoding: CHUNKED \r\nETag: \"e1\"\r\n\r\n".to_vec();
                if !payload.is_empty() {
                    r1.extend_from_slice(format!("{:X};ext=val;foo=\"bar\"\r\n", payload.len()).as_bytes());
                    r1.extend_from_slice(&payload);
                    r1.extend_from_slice(b"\r\n");
                }
                r1.extend_from_slice(b"0;last=1\r\nX-Trailer-One: abc\r\nX-Trailer-Two: def\r\n\r\n");
                let r2 = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: \"e2\"\r\n\r\npong".to_vec();

                let (addr, _served, srv) = spawn_raw_scripted_http(vec![r1, r2]).await;
                let controls = NetEmControls::clean();
                controls.apply(NetEmProfile { s2c_slice: slice, ..Default::default() });
                let proxy = NetEmProxy::start(addr, controls).await;
                let c = S3Client::new(&proxy.http_endpoint(), "b", "ak", "sk", "us-east-1").unwrap();

                let (b1, e1) = c.get("k1").await.expect("1xx + chunked + ext + trailers failed").unwrap();
                assert_eq!(b1.as_ref(), payload.as_slice());
                assert_eq!(e1, "\"e1\"");

                let (b2, e2) = c.get("k2").await.expect("keep-alive reuse after chunked trailers failed").unwrap();
                assert_eq!(b2.as_ref(), b"pong");
                assert_eq!(e2, "\"e2\"");
                assert_eq!(proxy.controls.stats.accepted.load(Relaxed), 1, "expected connection reuse");

                proxy.shutdown();
                srv.abort();
            }
            // 1: Extra trailing bytes past Content-Length must NOT poison the keep-alive pool!
            1 => {
                let r1 = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nETag: \"e1\"\r\n\r\nhelloGARBAGE_EXTRA".to_vec();
                let r2 = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nETag: \"e2\"\r\n\r\nworld".to_vec();
                let (addr, _served, srv) = spawn_raw_scripted_http(vec![r1, r2]).await;
                let controls = NetEmControls::clean();
                controls.apply(NetEmProfile { s2c_slice: slice, ..Default::default() });
                let proxy = NetEmProxy::start(addr, controls).await;
                let c = S3Client::new(&proxy.http_endpoint(), "b", "ak", "sk", "us-east-1").unwrap();

                let (b1, _) = c.get("k1").await.unwrap().unwrap();
                assert_eq!(b1.as_ref(), b"hello");
                let (b2, _) = c.get("k2").await.unwrap().unwrap();
                assert_eq!(b2.as_ref(), b"world");
                assert_eq!(proxy.controls.stats.accepted.load(Relaxed), 2, "connection with extra bytes must not be reused");

                proxy.shutdown();
                srv.abort();
            }
            // 2: Conflicting duplicate Content-Length headers must be REJECTED (RFC 9112 smuggling defense)!
            2 => {
                let r1 = b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nContent-Length: 5\r\nETag: \"e1\"\r\n\r\nhello".to_vec();
                let (addr, _served, srv) = spawn_raw_scripted_http(vec![r1]).await;
                let controls = NetEmControls::clean();
                controls.apply(NetEmProfile { s2c_slice: slice, ..Default::default() });
                let proxy = NetEmProxy::start(addr, controls).await;
                let c = S3Client::new(&proxy.http_endpoint(), "b", "ak", "sk", "us-east-1").unwrap();

                assert!(c.get("k1").await.is_err(), "conflicting Content-Length headers must be rejected!");
                proxy.shutdown();
                srv.abort();
            }
            // 3: Mismatched closing XML tag `<Key>foo</Wrong>` must be rejected by parse_list!
            3 => {
                let xml = r#"<?xml version="1.0"?><ListBucketResult><Contents><Key>dir/a</Wrong></Contents></ListBucketResult>"#;
                let r1 = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{xml}", xml.len()).into_bytes();
                let (addr, _served, srv) = spawn_raw_scripted_http(vec![r1]).await;
                let controls = NetEmControls::clean();
                controls.apply(NetEmProfile { s2c_slice: slice, ..Default::default() });
                let proxy = NetEmProxy::start(addr, controls).await;
                let c = S3Client::new(&proxy.http_endpoint(), "b", "ak", "sk", "us-east-1").unwrap();

                let res: anyhow::Result<Vec<String>> = c.list("dir", "").try_collect().await;
                assert!(res.is_err(), "mismatched </Wrong> tag in ListObjectsV2 XML must be rejected: {res:?}");
                proxy.shutdown();
                srv.abort();
            }
            // 4: Valid XML with numeric hex/dec entities & escaped `<Key>` inside key name!
            4 => {
                let xml = r#"<?xml version="1.0"?><ListBucketResult><Contents><Key>dir/&lt;Key&gt;&amp;&#x1F600;&#65;</Key></Contents></ListBucketResult>"#;
                let r1 = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{xml}", xml.len()).into_bytes();
                let (addr, _served, srv) = spawn_raw_scripted_http(vec![r1]).await;
                let controls = NetEmControls::clean();
                controls.apply(NetEmProfile { s2c_slice: slice, ..Default::default() });
                let proxy = NetEmProxy::start(addr, controls).await;
                let c = S3Client::new(&proxy.http_endpoint(), "b", "ak", "sk", "us-east-1").unwrap();

                let keys: Vec<String> = c.list("dir", "").try_collect().await.unwrap();
                assert_eq!(keys, vec!["dir/<Key>&😀A".to_string()]);
                proxy.shutdown();
                srv.abort();
            }
            // 5: 204 No Content and 304 Not Modified on conditional create -> clean Condition error, reusable conn!
            _ => {
                let r1 = b"HTTP/1.1 304 Not Modified\r\n\r\n".to_vec();
                let r2 = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nETag: \"ok\"\r\n\r\nhi".to_vec();
                let (addr, _served, srv) = spawn_raw_scripted_http(vec![r1, r2]).await;
                let controls = NetEmControls::clean();
                controls.apply(NetEmProfile { s2c_slice: slice, ..Default::default() });
                let proxy = NetEmProxy::start(addr, controls).await;
                let c = S3Client::new(&proxy.http_endpoint(), "b", "ak", "sk", "us-east-1").unwrap();

                assert!(matches!(c.create("k1", "x".into()).await, Err(sqlog::s3log::PutError::Condition)));
                let (b2, e2) = c.get("k2").await.unwrap().unwrap();
                assert_eq!((b2.as_ref(), e2.as_str()), (&b"hi"[..], "\"ok\""));
                proxy.shutdown();
                srv.abort();
            }
        }
    });
}

// =========================================================================
// 2. S3Log with ASYMMETRIC per-node NetEm proxies + late PUTs + multi-batch find()
// =========================================================================

#[derive(Clone, Default, Debug, PartialEq, Eq)]
struct Ledger(BTreeMap<String, i64>);

#[derive(Serialize, Deserialize)]
struct Delta {
    key: String,
    add: i64,
}

impl StateMachine for Ledger {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        let d: Delta = serde_json::from_slice(body).unwrap();
        let v = self.0.entry(d.key).or_default();
        *v += d.add;
        v.to_le_bytes().to_vec()
    }
}

#[hegel::test(test_cases = 10)]
fn s3log_asymmetric_per_node_netem_and_late_puts(tc: TestCase) {
    let lag_ms = tc.draw(gs::integers::<u64>().min_value(15).max_value(40));
    let max_batch = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
    let p0_delay = tc.draw(gs::integers::<u64>().min_value(0).max_value(12));
    let p0_partition = tc.draw(gs::booleans());
    let w0_s2c_term = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(0.25));
    let w1_slice = tc.draw(gs::sampled_from(vec![0usize, 16, 64]));
    let n_ops = tc.draw(gs::integers::<usize>().min_value(6).max_value(14));

    let mut ops_spec = Vec::with_capacity(n_ops);
    for i in 0..n_ops {
        let writer_idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(1));
        let key = format!("k{}", tc.draw(gs::integers::<u8>().min_value(0).max_value(3)));
        let add = tc.draw(gs::integers::<i64>().min_value(-10).max_value(20));
        // Deliberately inject late PUTs (`pause > lag`) on some ops to force Submit::Unknown & Outcome::Dead!
        let pause_ms = if tc.draw(gs::integers::<u8>().min_value(0).max_value(4)) == 0 {
            lag_ms + tc.draw(gs::integers::<u64>().min_value(5).max_value(35))
        } else {
            0
        };
        ops_spec.push((i, writer_idx, key, add, pause_ms));
    }

    tc.note(&format!(
        "lag={lag_ms}ms max_batch={max_batch} p0_delay={p0_delay}ms p0_part={p0_partition} w0_term={w0_s2c_term:.2} w1_slice={w1_slice} ops={n_ops}"
    ));

    rt().block_on(async {
        let (upstream, server_task) = start_s3mem().await;

        // 5 INDEPENDENT NetEmProxies — true asymmetric network topology!
        let p0_ctrl = NetEmControls::clean();
        let p1_ctrl = NetEmControls::clean();
        let w0_ctrl = NetEmControls::clean();
        let w1_ctrl = NetEmControls::clean();
        let r_ctrl = NetEmControls::clean();

        p0_ctrl.apply(NetEmProfile { c2s_delay_ms: p0_delay, s2c_delay_ms: p0_delay, ..Default::default() });
        w0_ctrl.apply(NetEmProfile { s2c_terminate: w0_s2c_term, ..Default::default() });
        w1_ctrl.apply(NetEmProfile { c2s_slice: w1_slice, s2c_slice: w1_slice, ..Default::default() });
        r_ctrl.apply(NetEmProfile { s2c_slice: w1_slice, ..Default::default() });

        let p0_proxy = NetEmProxy::start(upstream, p0_ctrl.clone()).await;
        let p1_proxy = NetEmProxy::start(upstream, p1_ctrl.clone()).await;
        let w0_proxy = NetEmProxy::start(upstream, w0_ctrl.clone()).await;
        let w1_proxy = NetEmProxy::start(upstream, w1_ctrl.clone()).await;
        let r_proxy = NetEmProxy::start(upstream, r_ctrl.clone()).await;

        let cfg = Config {
            lag: Duration::from_millis(lag_ms),
            poll: Duration::from_millis(8),
            max_batch,
        };
        let mk = |ep: String| S3Log::new(s3_lean(&ep, "sqlog", "ak", "sk", "us-east-1").unwrap(), "asym", cfg.clone());
        let p0_log = mk(p0_proxy.http_endpoint());
        let p1_log = mk(p1_proxy.http_endpoint());
        let w0_log = mk(w0_proxy.http_endpoint());
        let w1_log = mk(w1_proxy.http_endpoint());
        let r_log = mk(r_proxy.http_endpoint());
        let direct_log = mk(format!("http://{upstream}"));

        let (p0, h_p0) = Replica::start(p0_log, Ledger::default(), true);
        let (p1, h_p1) = Replica::start(p1_log, Ledger::default(), true);
        let (reader, h_r) = Replica::start(r_log, Ledger::default(), false);

        // Asymmetric partition: cut Producer 0 off from S3 while Producer 1 keeps making progress!
        let part_task = {
            let p0_ctrl = p0_ctrl.clone();
            tokio::spawn(async move {
                if p0_partition {
                    sleep(Duration::from_millis(15)).await;
                    p0_ctrl.partition();
                    sleep(Duration::from_millis(60)).await;
                    p0_ctrl.heal();
                }
            })
        };

        let mut handles = Vec::new();
        for (_i, writer_idx, key, add, pause_ms) in ops_spec {
            let log = if writer_idx == 0 { w0_log.clone() } else { w1_log.clone() };
            let reader = reader.clone();
            handles.push(tokio::spawn(async move {
                let body = serde_json::to_vec(&Delta { key, add }).unwrap();
                let submit = log.submit(body, Duration::from_millis(pause_ms)).await;
                let name = match &submit {
                    Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
                };
                // Wait briefly for outcome on reader (may stay undecided until sentinel if Dead & last).
                let observed = timeout(Duration::from_millis(400), reader.wait_outcome(&name))
                    .await
                    .ok()
                    .and_then(Result::ok);
                (submit, name, observed)
            }));
        }

        let _ = part_task.await;
        let mut records = Vec::new();
        for h in handles {
            records.push(h.await.unwrap());
        }

        // Heal all proxies and submit a final sentinel command so every earlier command
        // (including any late/dropped Unknown ones) becomes strictly decided!
        for c in [&p0_ctrl, &p1_ctrl, &w0_ctrl, &w1_ctrl, &r_ctrl] {
            c.heal();
        }
        let sentinel = loop {
            match direct_log.submit(serde_json::to_vec(&Delta { key: "_sentinel".into(), add: 1 }).unwrap(), Duration::ZERO).await {
                Submit::Acked(n) => break n,
                Submit::Unknown(_) => sleep(Duration::from_millis(5)).await,
            }
        };
        let sentinel_out = timeout(Duration::from_secs(10), reader.wait_outcome(&sentinel))
            .await
            .expect("sentinel timed out")
            .expect("sentinel wait_outcome err");
        assert!(matches!(sentinel_out, Outcome::Ran(_)), "acked sentinel must have Ran!");

        // Catch up all replicas and replay effects from scratch to check ALL TLA+ invariants!
        let effects = direct_log.effects().await.unwrap();
        assert!(!effects.is_empty());

        let mut ref_ledger = Ledger::default();
        let mut prev_last = String::new();
        let mut executed: HashMap<String, Vec<u8>> = HashMap::new();
        for (idx, fx) in effects.iter().enumerate() {
            assert!(!fx.txns.is_empty(), "empty effect {}", idx + 1);
            assert!(fx.txns.len() <= max_batch, "effect {} exceeded max_batch={max_batch}", idx + 1);
            assert_eq!(fx.last, fx.txns.last().unwrap().name);
            for t in &fx.txns {
                assert!(t.name > prev_last, "non-monotonic txn order at fx {}", idx + 1);
                let want = ref_ledger.execute(&t.body);
                assert_eq!(t.result, want, "corrupted effect result for {}", t.name);
                assert!(executed.insert(t.name.clone(), t.result.clone()).is_none(), "duplicate txn {}", t.name);
                prev_last = t.name.clone();
            }
        }

        // Verify every submitted operation's contract (Acked MUST have Ran, observed matches canonical,
        // and late `wait_outcome` via backward `find()` across effects returns exact canonical outcome!).
        for (submit, name, observed) in &records {
            let canonical = match executed.get(name) {
                Some(r) => Outcome::Ran(r.clone()),
                None => Outcome::Dead,
            };
            if matches!(submit, Submit::Acked(_)) {
                assert!(matches!(canonical, Outcome::Ran(_)), "Submit::Acked({name}) was NEVER executed!");
            }
            if let Some(obs) = observed {
                assert_eq!(obs, &canonical, "observed outcome for {name} disagreed with canonical log");
            }
            // Also test backward `find()` through `wait_outcome` now that sentinel passed `name`!
            let resolved = timeout(Duration::from_secs(3), reader.wait_outcome(name))
                .await
                .expect("post-sentinel wait_outcome timed out")
                .expect("post-sentinel wait_outcome failed");
            assert_eq!(resolved, canonical, "post-sentinel backward find() disagreed for {name}");
        }

        // All replicas (including previously partitioned Producer 0) must converge to ref_ledger!
        let target_next = effects.len() as u64 + 1;
        for (idx, r) in [&p0, &p1, &reader].into_iter().enumerate() {
            let deadline = Instant::now() + Duration::from_secs(5);
            while r.progress().0 < target_next {
                assert!(Instant::now() < deadline, "replica {idx} failed to catch up to {target_next}");
                sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(r.stats.diverged.load(Relaxed), 0, "replica {idx} diverged");
            assert_eq!(r.state(), ref_ledger, "replica {idx} state diverged from reference replay");
        }

        for h in [h_p0, h_p1, h_r] {
            h.abort();
        }
        for p in [p0_proxy, p1_proxy, w0_proxy, w1_proxy, r_proxy] {
            p.shutdown();
        }
        server_task.abort();
    });
}

// =========================================================================
// 3. Mock S2 REST server + Asymmetric Per-Node NetEm + Elle Strict Serializability on SqlNode
// =========================================================================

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

async fn s2_create_stream(State(st): State<Arc<MockS2State>>, Json(req): Json<CreateStreamReq>) -> StatusCode {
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
        return (StatusCode::PRECONDITION_FAILED, Json(json!({ "seq_num_mismatch": tail })));
    }
    let start = tail;
    for rec in req.records {
        let seq = s.records.len() as u64;
        if let [(k, v)] = rec.headers.as_slice()
            && k.is_empty()
            && B64.decode(v).ok().as_deref() == Some(b"trim")
            && let Ok(bytes) = B64.decode(&rec.body)
            && bytes.len() == 8
        {
            let target = u64::from_be_bytes(bytes.try_into().unwrap());
            s.trim_point = s.trim_point.max(target.min(seq + 1));
        }
        s.records.push(MockRecord { seq_num: seq, body: rec.body, headers: rec.headers });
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
    let wait_dur = Duration::from_secs(q.wait).min(Duration::from_millis(200));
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
                .map(|r| json!({ "seq_num": r.seq_num, "body": r.body, "headers": r.headers }))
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

#[hegel::test(test_cases = 8)]
fn sql_asymmetric_netem_elle_strict_serializability(tc: TestCase) {
    let n_keys = tc.draw(gs::integers::<u64>().min_value(2).max_value(4));
    let n_ops = tc.draw(gs::integers::<usize>().min_value(8).max_value(16));
    let snapshot_every = tc.draw(gs::sampled_from(vec![0u64, 3, 5]));
    let p0_partition = tc.draw(gs::booleans());
    let w_term = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(0.08));
    let r_delay = tc.draw(gs::integers::<u64>().min_value(0).max_value(8));
    let slice = tc.draw(gs::sampled_from(vec![0usize, 64, 256]));

    // Pre-generate client workload (mix of SQL list-append txns, JS list-append txns,
    // aborting txns, and Strict/Session/Stale queries!).
    #[derive(Clone)]
    enum Action {
        Txn { client: u64, use_js: bool, abort: bool, ops: Vec<(bool, u64)> }, // (is_append, key)
        Query { client: u64, order: Order, keys: Vec<u64> },
    }
    let mut actions = Vec::with_capacity(n_ops);
    for _ in 0..n_ops {
        let client = tc.draw(gs::integers::<u64>().min_value(0).max_value(2));
        if tc.draw(gs::integers::<u8>().min_value(0).max_value(2)) > 0 {
            let use_js = tc.draw(gs::booleans());
            let abort = tc.draw(gs::integers::<u8>().min_value(0).max_value(5)) == 0;
            let m = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
            let mut mops = Vec::with_capacity(m);
            for _ in 0..m {
                let is_append = tc.draw(gs::booleans());
                let key = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
                mops.push((is_append, key));
            }
            // Ensure at least one append in write txns.
            if !mops.iter().any(|(a, _)| *a) {
                mops[0].0 = true;
            }
            actions.push(Action::Txn { client, use_js, abort, ops: mops });
        } else {
            let order = tc.draw(gs::sampled_from(vec![Order::Strict, Order::Session, Order::Stale]));
            let m = tc.draw(gs::integers::<usize>().min_value(1).max_value(2));
            let mut keys = Vec::with_capacity(m);
            for _ in 0..m {
                keys.push(tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1)));
            }
            actions.push(Action::Query { client, order, keys });
        }
    }

    tc.note(&format!(
        "keys={n_keys} ops={n_ops} snap={snapshot_every} p0_part={p0_partition} w_term={w_term:.2} r_delay={r_delay}ms slice={slice}"
    ));

    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_task) = start_mock_s2().await;

        // 4 independent per-node NetEm proxies!
        let p0_ctrl = NetEmControls::clean();
        let p1_ctrl = NetEmControls::clean();
        let w_ctrl = NetEmControls::clean();
        let r_ctrl = NetEmControls::clean();

        let p0_proxy = NetEmProxy::start(s2_addr, p0_ctrl.clone()).await;
        let p1_proxy = NetEmProxy::start(s2_addr, p1_ctrl.clone()).await;
        let w_proxy = NetEmProxy::start(s2_addr, w_ctrl.clone()).await;
        let r_proxy = NetEmProxy::start(s2_addr, r_ctrl.clone()).await;

        let connect = |ep: String| async move {
            let base = format!("{ep}/v1");
            Logs {
                cmd: Arc::new(S2Log::connect_base(&base, "elle-cmd", "tok", true).await.unwrap()),
                fx: Arc::new(S2Log::connect_base(&base, "elle-fx", "tok", true).await.unwrap()),
                snap: Arc::new(S2Log::connect_base(&base, "elle-snap", "tok", true).await.unwrap()),
            }
        };

        let p0 = SqlNode::start(
            connect(p0_proxy.http_endpoint()).await,
            SqlConfig { producer: true, epoch: Duration::from_millis(2), snapshot_every, id: Some(1), ..Default::default() },
        );
        let p1 = SqlNode::start(
            connect(p1_proxy.http_endpoint()).await,
            SqlConfig { producer: true, epoch: Duration::from_millis(2), snapshot_every, id: Some(2), ..Default::default() },
        );
        let writer = SqlNode::start(
            connect(w_proxy.http_endpoint()).await,
            SqlConfig { producer: false, epoch: Duration::from_millis(2), id: Some(3), ..Default::default() },
        );
        let reader = SqlNode::start(
            connect(r_proxy.http_endpoint()).await,
            SqlConfig { producer: false, id: Some(4), ..Default::default() },
        );

        // Initialize Elle list table.
        let init = writer
            .execute(SqlTxn {
                stmts: vec![Stmt {
                    sql: "CREATE TABLE lists(k INTEGER PRIMARY KEY, v TEXT NOT NULL)".into(),
                    params: vec![],
                }],
                ..Default::default()
            })
            .await
            .expect("init elle schema");
        assert!(matches!(init.outcome, TxnOutcome::Committed { .. }));
        for n in [&p0, &p1, &writer, &reader] {
            n.wait_cmd(init.cmd_seq + 1).await;
        }

        // Now turn on asymmetric netem impairments!
        w_ctrl.apply(NetEmProfile { c2s_slice: slice, s2c_slice: slice, s2c_terminate: if slice > 0 { 0.004 } else { w_term }, ..Default::default() });
        r_ctrl.apply(NetEmProfile { c2s_delay_ms: r_delay, s2c_delay_ms: r_delay, s2c_slice: slice, ..Default::default() });
        p1_ctrl.apply(NetEmProfile { c2s_slice: slice, s2c_slice: slice, ..Default::default() });

        let part_task = {
            let p0_ctrl = p0_ctrl.clone();
            tokio::spawn(async move {
                if p0_partition {
                    sleep(Duration::from_millis(15)).await;
                    p0_ctrl.partition();
                    sleep(Duration::from_millis(55)).await;
                    p0_ctrl.heal();
                }
            })
        };

        let clock = Arc::new(AtomicU64::new(1));
        let next_val = Arc::new(AtomicU64::new(1));
        let global_ack_cmd = Arc::new(AtomicU64::new(init.cmd_seq + 1));
        let client_ack_cmd: Arc<Mutex<HashMap<u64, u64>>> = Arc::new(Mutex::new(HashMap::new()));
        let history: Arc<Mutex<Vec<Op>>> = Arc::new(Mutex::new(Vec::new()));

        let mut handles = Vec::new();
        for (idx, action) in actions.into_iter().enumerate() {
            let submitter = if idx % 2 == 0 { writer.clone() } else { p1.clone() };
            let submitter_id = submitter.id;
            let reader = reader.clone();
            let clock = clock.clone();
            let next_val = next_val.clone();
            let global_ack_cmd = global_ack_cmd.clone();
            let client_ack_cmd = client_ack_cmd.clone();
            let history = history.clone();

            handles.push(tokio::spawn(async move {
                match action {
                    Action::Txn { client, use_js, abort, ops } => {
                        let mut planned = Vec::new();
                        for (is_append, key) in ops {
                            if is_append {
                                let val = next_val.fetch_add(1, Relaxed);
                                planned.push((true, key, val));
                            } else {
                                planned.push((false, key, 0));
                            }
                        }

                        // Build SQL or JS transaction that returns the read list for each Read mop!
                        let txn = if use_js {
                            let ops_json: Vec<JsonVal> = planned
                                .iter()
                                .map(|(a, k, v)| json!({"a": a, "k": k, "v": v}))
                                .collect();
                            let code = r#"
                                const reads = [];
                                for (const op of args.ops) {
                                    if (op.a) {
                                        db.exec(
                                            "INSERT INTO lists VALUES (?1, CAST(?2 AS TEXT)) ON CONFLICT(k) DO UPDATE SET v = v || ',' || CAST(?2 AS TEXT)",
                                            [op.k, op.v]
                                        );
                                    } else {
                                        const r = db.query("SELECT v FROM lists WHERE k = ?1", [op.k]);
                                        reads.push(r.length ? r[0].v : "");
                                    }
                                }
                                if (args.abort) throw "intentional abort";
                                return reads;
                            "#;
                            SqlTxn {
                                js: Some(code.into()),
                                args: json!({ "ops": ops_json, "abort": abort }),
                                ..Default::default()
                            }
                        } else {
                            // For pure SQL: build statements and one final SELECT returning all reads in order.
                            // To observe intermediate reads accurately inside SQL, use JS when mixing multiple reads,
                            // or single-read SQL + appends.
                            let mut stmts = Vec::new();
                            let mut read_keys = Vec::new();
                            for &(is_append, key, val) in &planned {
                                if is_append {
                                    stmts.push(Stmt {
                                        sql: "INSERT INTO lists VALUES (?1, CAST(?2 AS TEXT)) ON CONFLICT(k) DO UPDATE SET v = v || ',' || CAST(?2 AS TEXT)".into(),
                                        params: vec![json!(key as i64), json!(val as i64)],
                                    });
                                } else {
                                    read_keys.push(key);
                                }
                            }
                            if abort {
                                stmts.push(Stmt { sql: "INSERT INTO lists VALUES (NULL, NULL)".into(), params: vec![] });
                            } else if let Some(&rk) = read_keys.last() {
                                stmts.push(Stmt {
                                    sql: "SELECT COALESCE((SELECT v FROM lists WHERE k = ?1), '')".into(),
                                    params: vec![json!(rk as i64)],
                                });
                            }
                            SqlTxn { stmts, ..Default::default() }
                        };

                        let invoke = clock.fetch_add(1, Relaxed);
                        let res = timeout(Duration::from_secs(3), submitter.execute(txn)).await;
                        let complete = clock.fetch_add(1, Relaxed);

                        match res {
                            Ok(Ok(r)) => match r.outcome {
                                TxnOutcome::Committed { rows, result, .. } => {
                                    let seq = r.cmd_seq + 1;
                                    global_ack_cmd.fetch_max(seq, Relaxed);
                                    {
                                        let mut cm = client_ack_cmd.lock().unwrap();
                                        let e = cm.entry(client).or_insert(0);
                                        *e = (*e).max(seq);
                                    }
                                    let mut mops = Vec::new();
                                    if use_js {
                                        let reads = result.unwrap().as_array().unwrap().clone();
                                        let mut ri = 0;
                                        for (is_append, key, val) in planned {
                                            if is_append {
                                                mops.push(Mop::Append { key, val });
                                            } else {
                                                let s = reads[ri].as_str().unwrap_or("");
                                                ri += 1;
                                                mops.push(Mop::Read { key, list: Some(parse_list(s)) });
                                            }
                                        }
                                    } else {
                                        // Only the final read was returned as SQL rows; record appends + final read.
                                        let mut last_read_key = None;
                                        for (is_append, key, val) in planned {
                                            if is_append {
                                                mops.push(Mop::Append { key, val });
                                            } else {
                                                last_read_key = Some(key);
                                            }
                                        }
                                        if let Some(rk) = last_read_key {
                                            let s = rows.first().and_then(|r| r.first()).and_then(|v| v.as_str()).unwrap_or("");
                                            mops.push(Mop::Read { key: rk, list: Some(parse_list(s)) });
                                        }
                                    }
                                    history.lock().unwrap().push(Op {
                                        client,
                                        node: submitter_id,
                                        txn: true,
                                        order: Order::Strict,
                                        invoke,
                                        complete,
                                        status: Status::Ok,
                                        mops,
                                    });
                                }
                                TxnOutcome::Aborted { .. } => {
                                    let mops = planned
                                        .into_iter()
                                        .map(|(a, k, v)| if a { Mop::Append { key: k, val: v } } else { Mop::Read { key: k, list: None } })
                                        .collect();
                                    history.lock().unwrap().push(Op {
                                        client,
                                        node: submitter_id,
                                        txn: true,
                                        order: Order::Strict,
                                        invoke,
                                        complete,
                                        status: Status::Aborted,
                                        mops,
                                    });
                                }
                            },
                            _ => {
                                let mops = planned
                                    .into_iter()
                                    .map(|(a, k, v)| if a { Mop::Append { key: k, val: v } } else { Mop::Read { key: k, list: None } })
                                    .collect();
                                history.lock().unwrap().push(Op {
                                    client,
                                    node: submitter_id,
                                    txn: true,
                                    order: Order::Strict,
                                    invoke,
                                    complete,
                                    status: Status::Unknown,
                                    mops,
                                });
                            }
                        }
                    }
                    Action::Query { client, order, keys } => {
                        let min_cmd = match order {
                            Order::Strict => global_ack_cmd.load(Relaxed),
                            Order::Session => *client_ack_cmd.lock().unwrap().get(&client).unwrap_or(&0),
                            Order::Stale => 0,
                        };
                        let invoke = clock.fetch_add(1, Relaxed);
                        let mut mops = Vec::new();
                        // Read all keys in a single snapshot query!
                        let sql = format!(
                            "SELECT k, v FROM lists WHERE k IN ({})",
                            keys.iter().map(|k| k.to_string()).collect::<Vec<_>>().join(",")
                        );
                        let res = timeout(Duration::from_secs(3), reader.query(&sql, &[], min_cmd)).await;
                        let complete = clock.fetch_add(1, Relaxed);
                        if let Ok(Ok(qr)) = res {
                            let mut by_k: HashMap<u64, String> = HashMap::new();
                            for row in qr.rows {
                                let k = row[0].as_u64().unwrap();
                                let v = row[1].as_str().unwrap_or("").to_string();
                                by_k.insert(k, v);
                            }
                            for k in keys {
                                let list = by_k.get(&k).map(|s| parse_list(s)).unwrap_or_default();
                                mops.push(Mop::Read { key: k, list: Some(list) });
                            }
                            history.lock().unwrap().push(Op {
                                client,
                                node: reader.id,
                                txn: false,
                                order,
                                invoke,
                                complete,
                                status: Status::Ok,
                                mops,
                            });
                        }
                    }
                }
            }));
        }

        let _ = part_task.await;
        for h in handles {
            let _ = h.await;
        }

        // Heal all asymmetric links!
        for c in [&p0_ctrl, &p1_ctrl, &w_ctrl, &r_ctrl] {
            c.heal();
        }

        // Barrier commit + final strict read of ALL keys so Elle sees every committed/unknown write!
        let barrier = writer
            .execute(SqlTxn {
                stmts: vec![Stmt { sql: "SELECT 1".into(), params: vec![] }],
                ..Default::default()
            })
            .await
            .expect("elle final barrier");
        assert!(matches!(barrier.outcome, TxnOutcome::Committed { .. }));

        // Late-joining reader after potential snapshots/trimming!
        let late_reader = SqlNode::start(
            connect(format!("http://{s2_addr}")).await,
            SqlConfig { producer: false, id: Some(99), ..Default::default() },
        );

        let all = [p0.clone(), p1.clone(), writer.clone(), reader.clone(), late_reader.clone()];
        let target_fx = barrier.fx_seq + 1;
        for (i, n) in all.iter().enumerate() {
            timeout(Duration::from_secs(10), async {
                n.wait_cmd(barrier.cmd_seq + 1).await;
                n.wait_fx(target_fx).await;
            })
            .await
            .unwrap_or_else(|_| panic!("elle node {i} stalled at {:?}", n.progress()));
        }
        let max_fx = all.iter().map(|n| n.progress().fx_next).max().unwrap();
        for n in &all {
            timeout(Duration::from_secs(5), n.wait_fx(max_fx)).await.expect("final fx sync");
        }

        // Final strict read of all keys on `late_reader`!
        let invoke = clock.fetch_add(1, Relaxed);
        let qr = late_reader.query("SELECT k, v FROM lists", &[], barrier.cmd_seq + 1).await.unwrap();
        let complete = clock.fetch_add(1, Relaxed);
        let mut by_k: HashMap<u64, String> = HashMap::new();
        for row in qr.rows {
            by_k.insert(row[0].as_u64().unwrap(), row[1].as_str().unwrap_or("").to_string());
        }
        let final_mops = (0..n_keys)
            .map(|k| Mop::Read { key: k, list: Some(by_k.get(&k).map(|s| parse_list(s)).unwrap_or_default()) })
            .collect();
        history.lock().unwrap().push(Op {
            client: 99,
            node: late_reader.id,
            txn: false,
            order: Order::Strict,
            invoke,
            complete,
            status: Status::Ok,
            mops: final_mops,
        });

        // RUN ELLE STRICT SERIALIZABILITY CHECKER!
        let ops = history.lock().unwrap().clone();
        let anomalies = check(&ops);
        assert!(anomalies.is_empty(), "ELLE STRICT SERIALIZABILITY ANOMALIES: {anomalies:#?}");

        // Verify byte-identical digests, zero divergence, and SQLite integrity_check on EVERY node!
        let want_digest = late_reader.digest();
        for (i, n) in all.iter().enumerate() {
            assert_eq!(n.stats.diverged.load(Relaxed), 0, "node {i} diverged");
            assert_eq!(n.digest(), want_digest, "node {i} digest mismatch");
            let ic = n.query("PRAGMA integrity_check", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(ic.rows, vec![vec![json!("ok")]], "integrity_check failed on node {i}");
        }

        for n in all {
            n.stop();
        }
        for p in [p0_proxy, p1_proxy, w_proxy, r_proxy] {
            p.shutdown();
        }
        s2_task.abort();
    });
    rt.shutdown_timeout(Duration::from_millis(50));
}

// =========================================================================
// 4. Distributed Benchmark Coordinator + Workers over NetEm (Control + Data)
// =========================================================================

#[hegel::test(test_cases = 4)]
fn bench_distributed_control_and_data_planes_under_netem(tc: TestCase) {
    let conditional = tc.draw(gs::booleans());
    let slice = tc.draw(gs::sampled_from(vec![0usize, 32, 128]));
    let delay_ms = if slice == 0 {
        tc.draw(gs::integers::<u64>().min_value(0).max_value(5))
    } else {
        0
    };
    let partition_worker = tc.draw(gs::booleans());
    let accounts = tc.draw(gs::integers::<usize>().min_value(4).max_value(10));

    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_task) = start_mock_s2().await;
        let data_ctrl = NetEmControls::clean();
        let data_proxy = NetEmProxy::start(s2_addr, data_ctrl.clone()).await;
        let s2_base = format!("{}/v1", data_proxy.http_endpoint());

        let append = if conditional { AppendMode::Conditional } else { AppendMode::Unconditional };
        let node_cfg = NodeConfig { epoch: Duration::from_millis(2), append, ..Default::default() };
        let identity = Identity::new("test-basin".into(), "bench-stream".into(), &node_cfg);

        // Start 2 Worker HTTP servers behind their own control-plane NetEmProxies.
        let mut worker_tasks = Vec::new();
        let mut ctrl_proxies = Vec::new();
        let mut ctrl_handles = Vec::new();
        let mut worker_urls = Vec::new();

        for _ in 0..2 {
            let log: Arc<dyn Log> = Arc::new(S2Log::connect_base(&s2_base, "bench-stream", "tok", false).await.unwrap());
            let worker = Worker::new(log, node_cfg.clone(), identity.clone()).await.unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            worker_tasks.push(tokio::spawn(async move {
                let _ = axum::serve(listener, bench_distributed::router(worker)).await;
            }).abort_handle());

            let ctrl = NetEmControls::clean();
            let proxy = NetEmProxy::start(addr, ctrl.clone()).await;
            worker_urls.push(proxy.http_endpoint());
            ctrl_handles.push(ctrl);
            ctrl_proxies.push(proxy);
        }

        // Apply netem to BOTH data plane (S2) and control plane (coordinator <-> workers)!
        data_ctrl.apply(NetEmProfile { c2s_delay_ms: delay_ms, s2c_delay_ms: delay_ms, c2s_slice: slice, s2c_slice: slice, ..Default::default() });
        for c in &ctrl_handles {
            c.apply(NetEmProfile { c2s_delay_ms: delay_ms, s2c_delay_ms: delay_ms, c2s_slice: slice, s2c_slice: slice, ..Default::default() });
        }
        if partition_worker {
            ctrl_handles[1].partition();
        }

        let res = bench_distributed::run(bench_distributed::Config {
            workers: worker_urls,
            clients: 4,
            accounts,
            duration: Duration::from_millis(120),
        })
        .await;

        if partition_worker {
            assert!(res.is_err(), "bench_distributed must fail cleanly when a worker control link is partitioned");
        } else {
            let report = res.expect("bench_distributed should succeed under delay/slicing netem");
            assert!(report.pass, "distributed benchmark report.pass was false: {report:?}");
            assert_eq!(report.writers.len(), 2);
            assert_eq!(report.snapshots.len(), 2);
            assert_eq!(report.snapshots[0].hash, report.snapshots[1].hash, "distributed workers disagreed on state hash");
            for snap in &report.snapshots {
                assert!(snap.accounts_valid, "distributed benchmark violated account invariants");
                assert_eq!(snap.total, accounts as i64 * 1000);
            }
            assert!(report.aggregate.timed.count + report.aggregate.drained.count > 0);
        }

        for p in ctrl_proxies {
            p.shutdown();
        }
        data_proxy.shutdown();
        for h in worker_tasks {
            h.abort();
        }
        s2_task.abort();
    });
    rt.shutdown_timeout(Duration::from_millis(50));
}
