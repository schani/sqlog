//! Wave 4 Suite 9: Deep `s3log` post-commit unknown-PUT fault injection, `s3log::bench::run`
//! across all 3 execution modes, `S3Client` HTTP/1.1 protocol & error-code matrix (Hegel +
//! NetEm), `s3mem` HTTP/query validation, and `bench_distributed` + KV/SQL HTTP server routers
//! under `tokio-netem`.

mod common;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::{NetEmControls, NetEmProfile, NetEmProxy, local_rt, rt, start_mock_s2, start_s3mem};
use futures::TryStreamExt;
use hegel::generators as gs;
use serde_json::{Value as JsonVal, json};
use sqlog::bench_distributed::{self, Identity, Worker};
use sqlog::log::{Log, MemLog};
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::s3log::bench::{BenchConfig, Counters};
use sqlog::s3log::client::S3Client;
use sqlog::s3log::{Config as S3Config, Outcome, PutError, Replica, S3Log, StateMachine, Store, Submit};
use sqlog::sql::model::{SqlTxn, Stmt};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::state::{Proc, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::AbortHandle;

// =========================================================================
// Helpers for HTTP/1.1 fault-injecting proxy & scripted mock server
// =========================================================================

struct DropRules {
    drop_cmd_left: AtomicUsize,
    drop_fx_left: AtomicUsize,
    drop_wm_left: AtomicUsize,
    dropped_cmd: AtomicU64,
    dropped_fx: AtomicU64,
    dropped_wm: AtomicU64,
}

impl DropRules {
    fn new(cmd: usize, fx: usize, wm: usize) -> Arc<Self> {
        Arc::new(Self {
            drop_cmd_left: AtomicUsize::new(cmd),
            drop_fx_left: AtomicUsize::new(fx),
            drop_wm_left: AtomicUsize::new(wm),
            dropped_cmd: AtomicU64::new(0),
            dropped_fx: AtomicU64::new(0),
            dropped_wm: AtomicU64::new(0),
        })
    }

    fn take_drop(counter: &AtomicUsize, recorded: &AtomicU64) -> bool {
        let mut cur = counter.load(Ordering::SeqCst);
        while cur > 0 {
            match counter.compare_exchange(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => {
                    recorded.fetch_add(1, Ordering::SeqCst);
                    return true;
                }
                Err(actual) => cur = actual,
            }
        }
        false
    }

    fn should_drop(&self, method: &str, path: &str, status: u16) -> bool {
        if method != "PUT" || !(200..300).contains(&status) {
            return false;
        }
        if path.contains("/cmd/") {
            Self::take_drop(&self.drop_cmd_left, &self.dropped_cmd)
        } else if path.contains("/fx/") {
            Self::take_drop(&self.drop_fx_left, &self.dropped_fx)
        } else if path.ends_with("/watermark") {
            Self::take_drop(&self.drop_wm_left, &self.dropped_wm)
        } else {
            false
        }
    }
}

/// Reads a single HTTP/1.1 message (request or response) with `Content-Length` framing from
/// `stream`, preserving any unread bytes in `buf`. Returns `Ok(None)` on clean EOF before the
/// start of a message.
async fn read_http_message(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
) -> std::io::Result<Option<(Vec<u8>, String, usize)>> {
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let mut tmp = [0u8; 4096];
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "truncated headers"));
        }
        buf.extend_from_slice(&tmp[..n]);
    };

    let head_str = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let first_line = head_str.lines().next().unwrap_or("").to_string();
    let mut content_len = 0usize;
    for line in head_str.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':')
            && k.trim().eq_ignore_ascii_case("content-length")
            && let Ok(n) = v.trim().parse::<usize>()
        {
            content_len = n;
        }
    }

    let total = header_end + content_len;
    while buf.len() < total {
        let mut tmp = [0u8; 4096];
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "truncated body"));
        }
        buf.extend_from_slice(&tmp[..n]);
    }

    let msg: Vec<u8> = buf.drain(..total).collect();
    Ok(Some((msg, first_line, header_end)))
}

/// Starts an HTTP/1.1 proxy that forwards each request to `upstream` (`s3mem`), waits for
/// `upstream` to commit and return its full response, and then selectively drops the response
/// (closing the client TCP socket) according to `rules`.
async fn start_post_commit_drop_proxy(upstream: SocketAddr, rules: Arc<DropRules>) -> (SocketAddr, AbortHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else { break };
            let _ = client.set_nodelay(true);
            let rules = rules.clone();
            tokio::spawn(async move {
                let Ok(mut up) = TcpStream::connect(upstream).await else { return };
                let _ = up.set_nodelay(true);
                let mut cbuf = Vec::with_capacity(4096);
                let mut ubuf = Vec::with_capacity(4096);
                loop {
                    let Ok(Some((req_bytes, req_line, _))) = read_http_message(&mut client, &mut cbuf).await else {
                        break;
                    };
                    let mut parts = req_line.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("");
                    if up.write_all(&req_bytes).await.is_err() {
                        break;
                    }
                    let Ok(Some((resp_bytes, resp_line, _))) = read_http_message(&mut up, &mut ubuf).await else {
                        break;
                    };
                    let status: u16 = resp_line
                        .split_whitespace()
                        .nth(1)
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    if rules.should_drop(method, path, status) {
                        // Upstream has ALREADY committed the PUT; drop the response without replying!
                        drop(client);
                        break;
                    }
                    if client.write_all(&resp_bytes).await.is_err() {
                        break;
                    }
                }
            });
        }
    })
    .abort_handle();
    (addr, task)
}

#[derive(Clone, Default, PartialEq, Debug)]
struct KVSum(BTreeMap<String, i64>);

impl StateMachine for KVSum {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        let s = std::str::from_utf8(body).unwrap();
        let (k, delta) = s.split_once('=').unwrap();
        let v = self.0.entry(k.to_string()).or_default();
        *v += delta.parse::<i64>().unwrap();
        format!("{k}:{v}").into_bytes()
    }
}

// =========================================================================
// 1. S3Log post-commit unknown PUTs (cmd/*, fx/*, watermark) under NetEm
// =========================================================================

#[test]
fn s3log_unknown_put_after_server_commit_and_recovery_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s3_addr, s3_task) = start_s3mem().await;
        // Drop responses AFTER s3mem commits: 4 cmd PUTs, 2 fx PUTs, 2 watermark PUTs!
        let rules = DropRules::new(4, 2, 2);
        let (fault_addr, fault_task) = start_post_commit_drop_proxy(s3_addr, rules.clone()).await;

        let netem_ctrl = NetEmControls::clean();
        netem_ctrl.apply(NetEmProfile {
            c2s_delay_ms: 2,
            s2c_delay_ms: 2,
            c2s_slice: 256,
            s2c_slice: 256,
            ..Default::default()
        });
        let proxy = NetEmProxy::start(fault_addr, netem_ctrl).await;

        let store = sqlog::s3log::s3_lean(&proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let log = S3Log::new(
            store,
            "unknown-put",
            S3Config { lag: Duration::from_millis(120), poll: Duration::from_millis(15), max_batch: 6 },
        );

        let (p0, h0) = Replica::start(log.clone(), KVSum::default(), true);
        let (p1, h1) = Replica::start(log.clone(), KVSum::default(), true);
        let (reader, hr) = Replica::start(log.clone(), KVSum::default(), false);

        // Submit 20 commands; the first 4 cmd PUTs have their 200 OK dropped AFTER commit,
        // returning `Submit::Unknown(name)` even though they are durably in s3mem.
        let mut submitted = Vec::new();
        for i in 0..20usize {
            let key = format!("k{}", i % 4);
            let delta = (i as i64) + 1;
            let body = format!("{key}={delta}").into_bytes();
            let sub = log.submit(body, Duration::ZERO).await;
            submitted.push((i, sub));
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        let unknown_count = submitted.iter().filter(|(_, s)| matches!(s, Submit::Unknown(_))).count();
        assert!(unknown_count >= 4, "expected >=4 Submit::Unknown from post-commit drops, got {unknown_count}");

        // Wait for every command outcome on the reader. Because every dropped cmd PUT actually
        // committed to s3mem well before the watermark caught up, ALL 20 must resolve as Ran!
        let mut outcomes = BTreeMap::new();
        for (_, sub) in &submitted {
            let name = match sub {
                Submit::Acked(n) | Submit::Unknown(n) => n,
            };
            let out = tokio::time::timeout(Duration::from_secs(15), reader.wait_outcome(name))
                .await
                .expect("wait_outcome timed out")
                .expect("wait_outcome err");
            assert!(
                matches!(out, Outcome::Ran(_)),
                "post-commit command {name} ({sub:?}) should have run, got {out:?}"
            );
            outcomes.insert(name.clone(), out);
        }

        // Wait for producers and reader to reach the same effect index.
        let effects = log.effects().await.unwrap();
        assert!(!effects.is_empty());
        let target_next = effects.len() as u64 + 1;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        for r in [&p0, &p1, &reader] {
            while r.progress().0 < target_next && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            assert_eq!(r.progress().0, target_next, "replica lagged behind effects");
        }

        // Verify our fault injections actually fired on cmd, fx, and watermark!
        assert_eq!(rules.dropped_cmd.load(Ordering::SeqCst), 4, "expected 4 dropped cmd PUT responses");
        assert_eq!(rules.dropped_fx.load(Ordering::SeqCst), 2, "expected 2 dropped fx PUT responses");
        assert_eq!(rules.dropped_wm.load(Ordering::SeqCst), 2, "expected 2 dropped watermark PUT responses");

        // At least one producer must have observed `Created::Same` after its fx PUT response was dropped!
        let total_same = p0.stats.same.load(Ordering::Relaxed) + p1.stats.same.load(Ordering::Relaxed);
        assert!(total_same >= 1, "expected stats.same >= 1 after post-commit fx PUT drops, got {total_same}");

        // Replay effects from scratch and verify exact convergence + outcome agreement.
        let mut replay = KVSum::default();
        let mut seen_names = std::collections::BTreeSet::new();
        for fx in &effects {
            for t in &fx.txns {
                assert!(seen_names.insert(t.name.clone()), "duplicate txn {}", t.name);
                let got = replay.execute(&t.body);
                assert_eq!(got, t.result, "effect result mismatch for {}", t.name);
                if let Some(Outcome::Ran(client_res)) = outcomes.get(&t.name) {
                    assert_eq!(client_res, &t.result);
                }
            }
        }
        assert_eq!(seen_names.len(), 20);
        let expected_sum: i64 = (1..=20).sum();
        assert_eq!(replay.0.values().sum::<i64>(), expected_sum);
        for r in [&p0, &p1, &reader] {
            assert_eq!(r.stats.diverged.load(Ordering::Relaxed), 0);
            assert_eq!(r.state(), replay);
        }

        h0.abort();
        h1.abort();
        hr.abort();
        proxy.shutdown();
        fault_task.abort();
        s3_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 2. s3log::bench::run across all 3 modes over s3_lean + NetEm + s3mem
// =========================================================================

#[test]
fn s3log_bench_runner_all_three_modes_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s3_addr, s3_task) = start_s3mem().await;
        let ctrl = NetEmControls::clean();
        ctrl.apply(NetEmProfile {
            c2s_delay_ms: 2,
            s2c_delay_ms: 2,
            c2s_slice: 512,
            s2c_slice: 512,
            ..Default::default()
        });
        let proxy = NetEmProxy::start(s3_addr, ctrl).await;
        let store = sqlog::s3log::s3_lean(&proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let base_cfg = S3Config { lag: Duration::from_millis(120), poll: Duration::from_millis(15), max_batch: 32 };

        // Mode A: Dedicated producers + producer kill mid-run + slow_frac + JSON report output.
        let report_path = std::env::temp_dir().join(format!("sqlog-s3bench-{}.json", rand::random::<u64>()));
        let log_a = S3Log::new(store.clone(), "bench-mode-a", base_cfg.clone());
        let ok_a = sqlog::s3log::bench::run(
            log_a,
            BenchConfig {
                clients: 10,
                producers: 3,
                readers: 2,
                duration: Duration::from_millis(1200),
                kill_producer_after: Some(Duration::from_millis(450)),
                slow_frac: 0.15,
                output: Some(report_path.clone()),
                no_wait: false,
                every_writer_produces: false,
                writers_produce: None,
            },
        )
        .await
        .expect("bench mode A errored");
        assert!(ok_a, "bench mode A audit failed");
        let report_json: JsonVal = serde_json::from_str(&std::fs::read_to_string(&report_path).unwrap()).unwrap();
        let _ = std::fs::remove_file(&report_path);
        assert_eq!(report_json["pass"], json!(true));
        assert!(report_json["commands"].as_u64().unwrap_or(0) > 0);

        // Mode B: every_writer_produces = true (every client is a producer & reader).
        let log_b = S3Log::new(store.clone(), "bench-mode-b", base_cfg.clone());
        let ok_b = sqlog::s3log::bench::run(
            log_b,
            BenchConfig {
                clients: 6,
                producers: 0,
                readers: 0,
                duration: Duration::from_millis(1000),
                kill_producer_after: None,
                slow_frac: 0.15,
                output: None,
                no_wait: false,
                every_writer_produces: true,
                writers_produce: None,
            },
        )
        .await
        .expect("bench mode B errored");
        assert!(ok_b, "bench mode B audit failed");

        // Mode C: writers_produce (passive replicas driving only on stall).
        let log_c = S3Log::new(store.clone(), "bench-mode-c", base_cfg);
        let ok_c = sqlog::s3log::bench::run(
            log_c,
            BenchConfig {
                clients: 8,
                producers: 0,
                readers: 0,
                duration: Duration::from_millis(1000),
                kill_producer_after: None,
                slow_frac: 0.15,
                output: None,
                no_wait: false,
                every_writer_produces: false,
                writers_produce: Some(Duration::from_millis(15)..=Duration::from_millis(40)),
            },
        )
        .await
        .expect("bench mode C errored");
        assert!(ok_c, "bench mode C audit failed");

        // Touch Counters type to ensure it's exercised cleanly.
        let mut ctr = Counters::default();
        assert_eq!(ctr.execute(br#"{"key":"x","add":7}"#), b"7");
        assert_eq!(ctr.execute(b"not-json"), b"bad command");

        proxy.shutdown();
        s3_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 3. S3Client HTTP/1.1 protocol & error-code matrix (Hegel + NetEm)
// =========================================================================

struct ScriptedResp {
    response: Vec<u8>,
    close_after: bool,
}

async fn start_scripted_http_server(
    handler: impl Fn(&str, &str) -> ScriptedResp + Send + Sync + 'static,
) -> (SocketAddr, Arc<AtomicUsize>, AbortHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(handler);

    let acc_clone = accepts.clone();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else { break };
            let _ = stream.set_nodelay(true);
            acc_clone.fetch_add(1, Ordering::SeqCst);
            let h = handler.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                loop {
                    let Ok(Some((_, req_line, _))) = read_http_message(&mut stream, &mut buf).await else {
                        break;
                    };
                    let mut parts = req_line.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let target = parts.next().unwrap_or("");
                    let step = h(method, target);
                    if stream.write_all(&step.response).await.is_err() {
                        break;
                    }
                    let _ = stream.flush().await;
                    if step.close_after {
                        let _ = stream.shutdown().await;
                        break;
                    }
                }
            });
        }
    })
    .abort_handle();
    (addr, accepts, handle)
}

#[hegel::test(test_cases = 20)]
fn s3client_error_codes_and_http_protocol_matrix_over_netem(tc: hegel::TestCase) {
    let s2c_slice = tc.draw(gs::integers::<usize>().min_value(1).max_value(64));
    let c2s_slice = tc.draw(gs::integers::<usize>().min_value(16).max_value(128));
    // Only add per-slice delay when slices aren't 1-byte so 20 Hegel runs stay fast.
    let s2c_delay_ms = if s2c_slice >= 16 { tc.draw(gs::integers::<u64>().min_value(0).max_value(2)) } else { 0 };

    // Constructor validation checks.
    assert!(S3Client::new("ftp://127.0.0.1:9000", "b", "ak", "sk", "us-east-1").is_err());
    assert!(S3Client::new("http://", "b", "ak", "sk", "us-east-1").is_err());
    assert!(S3Client::new("http://127.0.0.1:9000/extra/path", "b", "ak", "sk", "us-east-1").is_err());

    let page1_xml = concat!(
        "<?xml version=\"1.0\"?>",
        "<ListBucketResult>",
        "<NextContinuationToken>tok&amp;1</NextContinuationToken>",
        "<Contents><Key>dir/a&amp;b&lt;c&gt;&quot;d&apos;e</Key></Contents>",
        "<Contents><Key>dir/&#252;-&#xFC;</Key></Contents>",
        "</ListBucketResult>"
    );
    let page2_xml = "<ListBucketResult><Contents><Key>dir/z</Key></Contents></ListBucketResult>";

    let handler = move |method: &str, target: &str| -> ScriptedResp {
        match (method, target) {
            // 1. PUT Create -> 409 Conflict => PutError::Condition
            ("PUT", "/bkt/k1") => ScriptedResp {
                response: b"HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\n\r\n".to_vec(),
                close_after: false,
            },
            // 2. PUT Create -> 304 Not Modified => PutError::Condition
            ("PUT", "/bkt/k2") => ScriptedResp {
                response: b"HTTP/1.1 304 Not Modified\r\n\r\n".to_vec(),
                close_after: false,
            },
            // 3. PUT Match -> 404 Not Found => PutError::Condition
            ("PUT", "/bkt/k3") => ScriptedResp {
                response: b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nNoSuchKey".to_vec(),
                close_after: false,
            },
            // 4. PUT Create -> 200 OK WITHOUT ETag => PutError::Unknown
            ("PUT", "/bkt/k4") => ScriptedResp {
                response: b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec(),
                close_after: false,
            },
            // 5. PUT Create -> 503 SlowDown => PutError::Unknown
            ("PUT", "/bkt/k5") => ScriptedResp {
                response: b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 8\r\n\r\nSlowDown".to_vec(),
                close_after: false,
            },
            // 6. GET -> 500 Internal Server Error => Err
            ("GET", "/bkt/k6") => ScriptedResp {
                response: b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\n\r\nboom".to_vec(),
                close_after: false,
            },
            // 7. GET -> 204 No Content with ETag => Ok(Some(empty, etag))
            ("GET", "/bkt/k7") => ScriptedResp {
                response: b"HTTP/1.1 204 No Content\r\nETag: \"e204\"\r\n\r\n".to_vec(),
                close_after: false,
            },
            // 8. GET -> 100 Continue + 200 OK chunked with trailers!
            ("GET", "/bkt/k8") => ScriptedResp {
                response: concat!(
                    "HTTP/1.1 100 Continue\r\n\r\n",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nETag: \"echunk\"\r\n\r\n",
                    "5\r\nhello\r\n",
                    "6\r\n world\r\n",
                    "0\r\nX-Trailer: ignored\r\n\r\n"
                )
                .as_bytes()
                .to_vec(),
                close_after: false,
            },
            // 9. GET -> Connection: close (must NOT be pooled for reuse)
            ("GET", "/bkt/k9") => ScriptedResp {
                response: b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: keep-alive, close\r\nETag: \"ec\"\r\n\r\nbye".to_vec(),
                close_after: true,
            },
            // 10. GET -> HTTP/1.0 EOF-delimited body (must dial a fresh socket and read until EOF)
            ("GET", "/bkt/k10") => ScriptedResp {
                response: b"HTTP/1.0 200 OK\r\nETag: \"e10\"\r\n\r\neof-body-data".to_vec(),
                close_after: true,
            },
            // 11. GET -> 200 OK with Content-Length: 4 PLUS trailing unsolicited bytes (must NOT reuse!)
            ("GET", "/bkt/k11") => ScriptedResp {
                response: b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nETag: \"etrail\"\r\n\r\ngoodJUNK".to_vec(),
                close_after: false,
            },
            // 12..14. LIST (idempotent by query params)
            ("GET", t) if t.starts_with("/bkt?") && t.contains("prefix=err%2F") => ScriptedResp {
                response: b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 8\r\n\r\nSlowDown".to_vec(),
                close_after: false,
            },
            ("GET", t) if t.starts_with("/bkt?") && t.contains("continuation-token=tok%261") => ScriptedResp {
                response: format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{page2_xml}",
                    page2_xml.len()
                )
                .into_bytes(),
                close_after: false,
            },
            ("GET", t) if t.starts_with("/bkt?") && t.contains("prefix=dir%2F") => ScriptedResp {
                response: format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{page1_xml}",
                    page1_xml.len()
                )
                .into_bytes(),
                close_after: false,
            },
            (m, t) => panic!("unexpected scripted request: {m} {t}"),
        }
    };

    rt().block_on(async {
        let (srv_addr, accepts, srv_task) = start_scripted_http_server(handler).await;
        let ctrl = NetEmControls::clean();
        ctrl.apply(NetEmProfile { c2s_slice, s2c_slice, s2c_delay_ms, ..Default::default() });
        let proxy = NetEmProxy::start(srv_addr, ctrl).await;

        let client = S3Client::new(&proxy.http_endpoint(), "bkt", "ak", "sk", "us-east-1").unwrap();

        // 1..3: Condition errors
        assert!(matches!(client.create("k1", Bytes::from_static(b"a")).await, Err(PutError::Condition)));
        assert!(matches!(client.create("k2", Bytes::from_static(b"a")).await, Err(PutError::Condition)));
        assert!(matches!(client.update("k3", "\"old\"", Bytes::from_static(b"a")).await, Err(PutError::Condition)));

        // 4..5: Unknown PUT errors
        match client.create("k4", Bytes::from_static(b"a")).await {
            Err(PutError::Unknown(e)) => assert!(e.to_string().contains("no ETag"), "got {e}"),
            other => panic!("expected Unknown(no ETag), got {other:?}"),
        }
        match client.create("k5", Bytes::from_static(b"a")).await {
            Err(PutError::Unknown(e)) => assert!(e.to_string().contains("503"), "got {e}"),
            other => panic!("expected Unknown(503), got {other:?}"),
        }

        // 6: GET 500
        assert!(client.get("k6").await.unwrap_err().to_string().contains("500"));

        // 7: GET 204
        assert_eq!(client.get("k7").await.unwrap(), Some((Bytes::new(), "\"e204\"".into())));

        // 8: GET 100 Continue + chunked + trailers
        assert_eq!(client.get("k8").await.unwrap(), Some((Bytes::from_static(b"hello world"), "\"echunk\"".into())));

        // Steps 1..8 should all have reused the SAME single keep-alive connection!
        assert_eq!(accepts.load(Ordering::SeqCst), 1, "steps 1..8 should reuse 1 keep-alive socket");

        // 9: Connection: close -> must NOT be returned to idle pool.
        assert_eq!(client.get("k9").await.unwrap(), Some((Bytes::from_static(b"bye"), "\"ec\"".into())));

        // 10: HTTP/1.0 EOF-delimited -> must dial connection #2.
        assert_eq!(client.get("k10").await.unwrap(), Some((Bytes::from_static(b"eof-body-data"), "\"e10\"".into())));
        assert_eq!(accepts.load(Ordering::SeqCst), 2, "Connection: close must force fresh dial");

        // 11: Trailing unsolicited bytes after Content-Length -> dials #3; polluted socket must
        // NOT corrupt the subsequent LIST (whether discarded immediately, rejected by open(), or
        // retried on a fresh socket after parse error!).
        assert_eq!(client.get("k11").await.unwrap(), Some((Bytes::from_static(b"good"), "\"etrail\"".into())));
        assert_eq!(accepts.load(Ordering::SeqCst), 3);

        // 12 & 13: Multi-page LIST with XML entities -> must dial #4 and reuse #4 for page 2!
        let keys: Vec<String> = client.list("dir", "").try_collect().await.unwrap();
        assert_eq!(keys, vec!["dir/a&b<c>\"d'e", "dir/ü-ü", "dir/z"]);
        assert_eq!(accepts.load(Ordering::SeqCst), 4, "polluted socket must not be reused, page 2 should reuse #4");

        // 14: LIST 503 error
        let list_err: Result<Vec<String>, _> = client.list("err", "").try_collect().await;
        assert!(list_err.unwrap_err().to_string().contains("503"));

        proxy.shutdown();
        srv_task.abort();
    });
}

// =========================================================================
// 4. s3mem HTTP protocol & ListObjectsV2 query validation under NetEm
// =========================================================================

#[test]
fn s3mem_http_protocol_and_query_validation_over_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s3_addr, s3_task) = start_s3mem().await;
        let ctrl = NetEmControls::clean();
        ctrl.apply(NetEmProfile { c2s_slice: 64, s2c_slice: 64, ..Default::default() });
        let proxy = NetEmProxy::start(s3_addr, ctrl).await;
        let base = proxy.http_endpoint();
        let http = reqwest::Client::new();

        // Bucket PUT no-op -> 200 OK.
        let r = http.put(format!("{base}/bkt")).send().await.unwrap();
        assert_eq!(r.status(), 200);

        // Unsupported methods on bucket and object -> 501 NotImplemented.
        assert_eq!(http.delete(format!("{base}/bkt")).send().await.unwrap().status(), 501);
        assert_eq!(http.post(format!("{base}/bkt/k")).send().await.unwrap().status(), 501);
        assert_eq!(http.delete(format!("{base}/bkt/k")).send().await.unwrap().status(), 501);

        // If-None-Match != "*" -> 501.
        let r = http.put(format!("{base}/bkt/k")).header("If-None-Match", "\"1\"").body("v").send().await.unwrap();
        assert_eq!(r.status(), 501);

        // If-Match on missing key -> 404 NoSuchKey.
        let r = http.put(format!("{base}/bkt/missing")).header("If-Match", "\"1\"").body("v").send().await.unwrap();
        assert_eq!(r.status(), 404);
        assert!(r.text().await.unwrap().contains("NoSuchKey"));

        // Unconditional PUT -> 200 + ETag; wrong If-Match -> 412; right If-Match -> 200 + new ETag;
        // unconditional overwrite -> 200 + newer ETag; GET returns Last-Modified + ETag + body.
        let r1 = http.put(format!("{base}/bkt/obj")).body("v1").send().await.unwrap();
        assert_eq!(r1.status(), 200);
        let etag1 = r1.headers().get("etag").unwrap().to_str().unwrap().to_string();

        let r_bad = http.put(format!("{base}/bkt/obj")).header("If-Match", "\"wrong\"").body("v2").send().await.unwrap();
        assert_eq!(r_bad.status(), 412);

        let r2 = http.put(format!("{base}/bkt/obj")).header("If-Match", &etag1).body("v2").send().await.unwrap();
        assert_eq!(r2.status(), 200);
        let etag2 = r2.headers().get("etag").unwrap().to_str().unwrap().to_string();
        assert_ne!(etag1, etag2);

        let r3 = http.put(format!("{base}/bkt/obj")).body("v3").send().await.unwrap();
        assert_eq!(r3.status(), 200);
        let etag3 = r3.headers().get("etag").unwrap().to_str().unwrap().to_string();
        assert_ne!(etag2, etag3);

        let rg = http.get(format!("{base}/bkt/obj")).send().await.unwrap();
        assert_eq!(rg.status(), 200);
        assert_eq!(rg.headers().get("etag").unwrap().to_str().unwrap(), etag3);
        assert!(rg.headers().get("last-modified").is_some());
        assert_eq!(rg.text().await.unwrap(), "v3");

        // ListObjectsV2 validation errors: missing list-type=2, list-type=1, unknown param, bad max-keys.
        assert_eq!(http.get(format!("{base}/bkt")).send().await.unwrap().status(), 501);
        assert_eq!(http.get(format!("{base}/bkt?list-type=1")).send().await.unwrap().status(), 501);
        assert_eq!(http.get(format!("{base}/bkt?list-type=2&delimiter=/")).send().await.unwrap().status(), 501);
        assert_eq!(http.get(format!("{base}/bkt?list-type=2&max-keys=abc")).send().await.unwrap().status(), 400);

        // Raw TCP requests for invalid UTF-8 `%FF` in path (400 InvalidURI) and query (400 InvalidArgument).
        for (raw_req, want_code, want_body) in [
            ("GET /bkt/%FF HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", "400", "InvalidURI"),
            ("GET /bkt?list-type=2&prefix=%FF HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n", "400", "InvalidArgument"),
        ] {
            let mut tcp = TcpStream::connect(proxy.addr).await.unwrap();
            tcp.write_all(raw_req.as_bytes()).await.unwrap();
            let mut resp = Vec::new();
            tcp.read_to_end(&mut resp).await.unwrap();
            let resp_s = String::from_utf8_lossy(&resp);
            assert!(resp_s.starts_with(&format!("HTTP/1.1 {want_code}")), "unexpected response: {resp_s}");
            assert!(resp_s.contains(want_body), "missing {want_body} in {resp_s}");
        }

        // Seed keys for ListObjectsV2 boundary checks:
        // exact prefix key ("p/"), keys under "p/", key with literal "+" in path, and key with space.
        for k in ["p", "p/a", "p/b", "p/c", "p/a+b", "p/a%20b"] {
            assert_eq!(http.put(format!("{base}/bkt/{k}")).body("x").send().await.unwrap().status(), 200);
        }

        // max-keys=0 -> KeyCount=0, IsTruncated=false.
        let z = http.get(format!("{base}/bkt?list-type=2&prefix=p/&max-keys=0")).send().await.unwrap().text().await.unwrap();
        assert!(z.contains("<KeyCount>0</KeyCount>") && z.contains("<IsTruncated>false</IsTruncated>"), "got {z}");

        // start-after < prefix: must STILL include all keys starting with `prefix`!
        let lt = http
            .get(format!("{base}/bkt?list-type=2&prefix=p&start-after=a"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(lt.contains("<Key>p</Key>"), "start-after < prefix dropped exact prefix key: {lt}");

        // start-after == prefix: must EXCLUDE exact key "p" and include "p/a" etc.
        let eq = http
            .get(format!("{base}/bkt?list-type=2&prefix=p&start-after=p"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!eq.contains("<Key>p</Key>") && eq.contains("<Key>p/a</Key>"), "start-after == prefix wrong: {eq}");

        // continuation-token > start-after: max(start-after, continuation-token) wins.
        let ct = http
            .get(format!("{base}/bkt?list-type=2&prefix=p/&start-after=p/a&continuation-token=p/b"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!ct.contains("<Key>p/b</Key>") && ct.contains("<Key>p/c</Key>"), "continuation-token wrong: {ct}");

        // `+` in query decodes to space (matching "p/a b", NOT "p/a+b")!
        let plus_q = http
            .get(format!("{base}/bkt?list-type=2&prefix=p/a+b"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(plus_q.contains("<Key>p/a b</Key>") && !plus_q.contains("<Key>p/a+b</Key>"), "query + decode wrong: {plus_q}");

        proxy.shutdown();
        s3_task.abort();
    });
}

// =========================================================================
// 5. bench_distributed fault injection + KV & SQL HTTP server routers under NetEm
// =========================================================================

#[test]
fn bench_distributed_fault_injection_and_http_servers_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        // --- Part A: bench_distributed HTTP control error paths & mid-flight worker partition ---
        let mem_log = Arc::new(MemLog::new(Duration::from_millis(2), 0.0));
        let cfg = NodeConfig { append: AppendMode::Conditional, epoch: Duration::from_millis(5), ..Default::default() };
        let id = Identity::new("b".into(), "s".into(), &cfg);

        let w0 = Worker::new(mem_log.clone(), cfg.clone(), id.clone()).await.unwrap();
        let w1 = Worker::new(mem_log.clone(), cfg.clone(), id.clone()).await.unwrap();

        let l0 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a0 = l0.local_addr().unwrap();
        let s0 = tokio::spawn(async move { axum::serve(l0, bench_distributed::router(w0)).await.unwrap() }).abort_handle();

        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a1 = l1.local_addr().unwrap();
        let s1 = tokio::spawn(async move { axum::serve(l1, bench_distributed::router(w1)).await.unwrap() }).abort_handle();

        let p0 = NetEmProxy::start(a0, NetEmControls::clean()).await;
        let p1 = NetEmProxy::start(a1, NetEmControls::clean()).await;
        p0.controls.apply(NetEmProfile { c2s_slice: 128, s2c_slice: 128, ..Default::default() });
        p1.controls.apply(NetEmProfile { c2s_slice: 128, s2c_slice: 128, ..Default::default() });

        let http = reqwest::Client::new();
        let info0: bench_distributed::Info = http.get(format!("{}/info", p0.http_endpoint())).send().await.unwrap().json().await.unwrap();
        assert_eq!(info0.phase, "Fresh");

        // Phase & validation rejections over HTTP (must return 409 Conflict without consuming Fresh state).
        let bad_seed = http
            .post(format!("{}/seed", p0.http_endpoint()))
            .json(&json!({ "run_id": 1 }))
            .send()
            .await
            .unwrap();
        assert_eq!(bad_seed.status(), 409);

        let bad_prep = http
            .post(format!("{}/prepare", p0.http_endpoint()))
            .json(&json!({
                "run_id": 1,
                "node_id": info0.node_id,
                "identity": { "basin": "wrong", "stream": "s", "append": "conditional", "epoch_ms": 5 },
                "seed_node": info0.node_id,
                "accounts": 4
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(bad_prep.status(), 409);

        let bad_accts = http
            .post(format!("{}/prepare", p0.http_endpoint()))
            .json(&json!({
                "run_id": 1,
                "node_id": info0.node_id,
                "identity": id,
                "seed_node": info0.node_id,
                "accounts": 0
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(bad_accts.status(), 409);

        // Partition worker 1 right as `bench_distributed::run` coordinates: must fail cleanly (no hang)!
        let p1_ctrl = p1.controls.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            p1_ctrl.partition();
        });
        let run_res = tokio::time::timeout(
            Duration::from_secs(10),
            bench_distributed::run(bench_distributed::Config {
                workers: vec![p0.http_endpoint(), p1.http_endpoint()],
                clients: 4,
                accounts: 8,
                duration: Duration::from_millis(200),
            }),
        )
        .await
        .expect("bench_distributed::run hung after worker partition");
        assert!(run_res.is_err(), "expected bench_distributed::run to fail when worker 1 partitions");

        p0.shutdown();
        p1.shutdown();
        s0.abort();
        s1.abort();

        // --- Part B: KV HTTP router (`sqlog::server::router`) under NetEm ---
        let kv_log = Arc::new(MemLog::new(Duration::from_millis(1), 0.0));
        let kv_node = Node::start(kv_log, NodeConfig { epoch: Duration::from_millis(5), ..Default::default() });
        let kv_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let kv_a = kv_l.local_addr().unwrap();
        let kv_srv = tokio::spawn(async move { axum::serve(kv_l, sqlog::server::router(kv_node)).await.unwrap() }).abort_handle();
        let kv_proxy = NetEmProxy::start(kv_a, NetEmControls::clean()).await;
        kv_proxy.controls.apply(NetEmProfile { c2s_slice: 64, s2c_slice: 64, ..Default::default() });
        let kv_base = kv_proxy.http_endpoint();

        // Bad JSON -> 4xx.
        let bad_kv = http
            .post(format!("{kv_base}/txn"))
            .header("content-type", "application/json")
            .body("{not-json")
            .send()
            .await
            .unwrap();
        assert!(bad_kv.status().is_client_error(), "expected 4xx, got {}", bad_kv.status());

        // Put two accounts, transfer between them, GET with min_seq, SCAN with prefix/limit, STATUS.
        let r1: JsonVal = http
            .post(format!("{kv_base}/txn"))
            .json(&Proc::Put { key: "acct/a".into(), value: Value::Int(100) })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(r1["outcome"], json!("committed"));

        let r2: JsonVal = http
            .post(format!("{kv_base}/txn"))
            .json(&Proc::Put { key: "acct/b".into(), value: Value::Int(50) })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(r2["outcome"], json!("committed"));

        let r3: JsonVal = http
            .post(format!("{kv_base}/txn"))
            .json(&Proc::Transfer { from: "acct/a".into(), to: "acct/b".into(), amount: 30 })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let seq = r3["seq"].as_u64().unwrap();
        assert_eq!(r3["outcome"], json!("committed"));

        let ga: JsonVal = http
            .get(format!("{kv_base}/get/acct%2Fa?min_seq={}", seq + 1))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ga["value"], json!(70));

        let scan: JsonVal = http
            .get(format!("{kv_base}/scan?prefix=acct%2F&limit=10&min_seq={}", seq + 1))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(scan["items"].as_array().unwrap().len(), 2);

        let st: JsonVal = http.get(format!("{kv_base}/status")).send().await.unwrap().json().await.unwrap();
        assert_eq!(st["keys"], json!(2));
        assert_eq!(st["txns_applied"], json!(3));

        kv_proxy.shutdown();
        kv_srv.abort();

        // --- Part C: SQL HTTP router (`sqlog::sql::server::router`) on producer + follower under NetEm ---
        // Specifically verifies JS `undefined`/`null` returns preserve `"result": null` across
        // MessagePack effect replay on BOTH producer AND non-producer HTTP endpoints!
        let (s2_addr, _s2_state, s2_task) = start_mock_s2().await;
        let s2_url = format!("http://{s2_addr}");
        let make_logs = |url: &str| {
            let base = format!("{url}/v1");
            async move {
                let cmd: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "sql-cmd", "tok", true).await.unwrap());
                let fx: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "sql-fx", "tok", true).await.unwrap());
                let snap: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "sql-snap", "tok", true).await.unwrap());
                Logs { cmd, fx, snap }
            }
        };
        let prod = SqlNode::start(
            make_logs(&s2_url).await,
            SqlConfig { producer: true, snapshot_every: 0, epoch: Duration::from_millis(5), ..Default::default() },
        );
        let follower = SqlNode::start(
            make_logs(&s2_url).await,
            SqlConfig { producer: false, snapshot_every: 0, epoch: Duration::from_millis(5), ..Default::default() },
        );

        let pl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pa = pl.local_addr().unwrap();
        let psrv = tokio::spawn(async move { axum::serve(pl, sqlog::sql::server::router(prod)).await.unwrap() }).abort_handle();

        let fl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fa = fl.local_addr().unwrap();
        let fsrv = tokio::spawn(async move { axum::serve(fl, sqlog::sql::server::router(follower)).await.unwrap() }).abort_handle();

        let p_proxy = NetEmProxy::start(pa, NetEmControls::clean()).await;
        let f_proxy = NetEmProxy::start(fa, NetEmControls::clean()).await;
        p_proxy.controls.apply(NetEmProfile { c2s_slice: 64, s2c_slice: 64, ..Default::default() });
        f_proxy.controls.apply(NetEmProfile { c2s_slice: 64, s2c_slice: 64, ..Default::default() });

        let p_url = p_proxy.http_endpoint();
        let f_url = f_proxy.http_endpoint();

        // DDL through producer HTTP.
        let r = http
            .post(format!("{p_url}/txn"))
            .json(&SqlTxn {
                stmts: vec![Stmt { sql: "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)".into(), params: vec![] }],
                ..Default::default()
            })
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);

        // JS txn returning `undefined` submitted through FOLLOWER HTTP -> decoded from fx stream!
        // Must preserve `"result": null` (regression check for TxnOutcome serde fix!).
        let js_r: JsonVal = http
            .post(format!("{f_url}/txn"))
            .json(&SqlTxn {
                js: Some("db.exec('INSERT INTO t VALUES (1, ?1)', ['hello']);".into()),
                args: JsonVal::Null,
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let min_cmd = js_r["cmd_seq"].as_u64().unwrap() + 1;
        assert!(
            js_r["outcome"]["committed"].as_object().unwrap().contains_key("result"),
            "follower HTTP response dropped `result: null`: {js_r}"
        );
        assert_eq!(js_r["outcome"]["committed"]["result"], JsonVal::Null);

        // SQL abort through HTTP -> 200 OK with `aborted` outcome.
        let abort_r: JsonVal = http
            .post(format!("{f_url}/txn"))
            .json(&SqlTxn {
                stmts: vec![Stmt { sql: "INSERT INTO t VALUES (1, 'dup')".into(), params: vec![] }],
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(abort_r["outcome"]["aborted"]["error"].is_string(), "expected aborted outcome: {abort_r}");

        // Valid `/query` with `min_cmd` on follower.
        let q_ok: JsonVal = http
            .post(format!("{f_url}/query"))
            .json(&json!({ "sql": "SELECT id, v FROM t WHERE id = ?1", "params": [1], "min_cmd": min_cmd }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(q_ok["rows"], json!([[1, "hello"]]));

        // Invalid SQL `/query` -> 400 Bad Request with `{"error": ...}`.
        let q_bad = http
            .post(format!("{f_url}/query"))
            .json(&json!({ "sql": "SELECT * FROM no_such_table", "params": [], "min_cmd": 0 }))
            .send()
            .await
            .unwrap();
        assert_eq!(q_bad.status(), 400);
        let q_bad_body: JsonVal = q_bad.json().await.unwrap();
        assert!(q_bad_body["error"].as_str().unwrap().contains("no_such_table"));

        // `/status` on both producer and follower.
        let pst: JsonVal = http.get(format!("{p_url}/status")).send().await.unwrap().json().await.unwrap();
        let fst: JsonVal = http.get(format!("{f_url}/status")).send().await.unwrap().json().await.unwrap();
        assert_eq!(pst["producer"], json!(true));
        assert_eq!(fst["producer"], json!(false));
        assert_eq!(pst["diverged"], json!(0));
        assert_eq!(fst["diverged"], json!(0));
        assert_eq!(pst["digest"], fst["digest"]);

        p_proxy.shutdown();
        f_proxy.shutdown();
        psrv.abort();
        fsrv.abort();
        s2_task.abort();
    });
    rt.shutdown_background();
}
