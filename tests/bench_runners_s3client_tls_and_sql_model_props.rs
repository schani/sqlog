//! Wave 10 integration suite:
//! - Config validation & race-free snapshot digest alignment for `bench::run` and `sql::bench::run`
//! - `s3log::bench::run` validation, `every_writer_produces` + `kill_producer_after` drain
//!   regression, `no_wait` mode, and JSON report verification over `NetEmProxy`
//! - `S3Client` TLS handshake failure handling, IPv6/URL validation, and closed-port error paths
//! - Hegel property tests for `sql::model::{delta, undelta, digest, encode, decode}` and untagged
//!   `FxRecord` round-trips
//! - Hegel equivalence test comparing `s3log::s3` (`object_store`) vs `s3log::s3_lean` (`S3Client`)
//!   against an oracle over `s3mem` + `NetEmProxy`
//! - Real OS child-process E2E tests for `sqlog serve` and `sqlog sql-serve` routed through
//!   `NetEmProxy`.

mod common;

use std::collections::BTreeMap;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::TryStreamExt;
use hegel::{Generator, TestCase};
use hegel::generators as gs;
use serde_json::{Value as Json, json};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

use common::{NetEmControls, NetEmProfile, NetEmProxy, rt, start_mock_s2, start_s3mem};
use sqlog::bench::{self, BenchConfig};
use sqlog::log::{Log, MemLog};
use sqlog::node::NodeConfig;
use sqlog::s2::S2Log;
use sqlog::s3log::bench::{self as s3bench, BenchConfig as S3BenchConfig};
use sqlog::s3log::client::S3Client;
use sqlog::s3log::{Config as S3LogConfig, PutError, S3Log, Store, s3, s3_lean};
use sqlog::sql::bench::{self as sqlbench, SqlBenchConfig};
use sqlog::sql::model::{
    self, BatchOutcome, Effect, FxRecord, Manifest, PageDelta, SqlTxn, Stmt, TxnOutcome,
};
use sqlog::sql::node::{Logs, SqlConfig};
use sqlog::sql::vfs::{PAGE_SIZE, Page};

/// Kills a spawned CLI child process on drop so failed assertions never leave orphan servers.
struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Reserves a free ephemeral localhost port for spawning a CLI server binary.
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

// ===============================================================================================
// 1. bench::run & sql::bench::run config validation + race-free snapshot alignment
// ===============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bench_and_sql_bench_config_validation_and_snapshot_alignment() {
    // Part A: `bench::run` rejects invalid configs cleanly instead of panicking.
    let mem: Arc<dyn Log> = Arc::new(MemLog::new(Duration::from_millis(1), 0.0));
    let mk_kv = || {
        let m = mem.clone();
        async move { Ok(m) }
    };
    for (writers, accounts, clients, secs) in [
        (0, 10, 2, 1),
        (1, 0, 2, 1),
        (1, 10, 0, 1),
        (1, 10, 2, 0),
    ] {
        let cfg = BenchConfig {
            writers,
            replicas: 0,
            clients,
            accounts,
            duration: Duration::from_secs(secs),
            node: NodeConfig::default(),
        };
        let err = bench::run(mk_kv, cfg).await.expect_err("invalid BenchConfig must error");
        assert!(format!("{err:#}").contains("positive"), "unexpected err: {err:#}");
    }

    // Part B: `sql::bench::run` rejects invalid configs BEFORE spawning any nodes.
    let mk_mem_sql = || async {
        let m = || -> Arc<dyn Log> { Arc::new(MemLog::new(Duration::from_millis(1), 0.0)) };
        Ok(Logs { cmd: m(), fx: m(), snap: m() })
    };
    for (producers, accounts, clients, secs) in [
        (0, 10, 2, 1),
        (1, 0, 2, 1),
        (1, 10, 0, 1),
        (1, 10, 2, 0),
    ] {
        let cfg = SqlBenchConfig {
            writers: 0,
            producers,
            readers: 0,
            clients,
            accounts,
            duration: Duration::from_secs(secs),
            js: false,
            node: SqlConfig::default(),
        };
        assert!(sqlbench::run(mk_mem_sql, cfg).await.is_err(), "invalid SqlBenchConfig must error");
    }

    // Part C: `sql::bench::run` with frequent snapshots (`snapshot_every: 2`) over S2Log + NetEm
    // in both SQL and JS modes verifies race-free digest alignment + late-joining snapshot restore.
    for (label, js) in [("sql", false), ("js", true)] {
        let (s2_addr, _s2_state, s2_handle) = start_mock_s2().await;
        let ctrl = NetEmControls::clean();
        ctrl.apply(NetEmProfile { c2s_slice: 128, s2c_slice: 128, ..Default::default() });
        let proxy = NetEmProxy::start(s2_addr, ctrl).await;
        let base = format!("{}/v1", proxy.http_endpoint());
        let make_logs = || {
            let base = base.clone();
            async move {
                let cmd: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "cmd", "t", false).await?);
                let fx: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "fx", "t", false).await?);
                let snap: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "snap", "t", false).await?);
                Ok(Logs { cmd, fx, snap })
            }
        };
        let cfg = SqlBenchConfig {
            writers: 1,
            producers: 2,
            readers: 1,
            clients: 6,
            accounts: 20,
            duration: Duration::from_millis(700),
            js,
            node: SqlConfig {
                epoch: Duration::from_millis(5),
                snapshot_every: 2,
                ..Default::default()
            },
        };
        let passed = sqlbench::run(make_logs, cfg).await.unwrap_or_else(|e| panic!("sql::bench ({label}) err: {e:#}"));
        assert!(passed, "sql::bench ({label}) failed verification");
        proxy.shutdown();
        s2_handle.abort();
    }
}

// ===============================================================================================
// 2. s3log::bench validation, every_writer_produces + kill_producer_after, no_wait, JSON report
// ===============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3log_bench_validation_kill_every_writer_produces_and_json_report_over_netem() {
    // Part A: Config validation matrix (must return Err cleanly, never panic).
    let base_log = S3Log::new(
        sqlog::s3log::memory(),
        "val",
        S3LogConfig { lag: Duration::from_millis(50), poll: Duration::from_millis(10), max_batch: 50 },
    );
    let invalid_cfgs = [
        S3BenchConfig { clients: 0, producers: 1, readers: 1, duration: Duration::from_secs(1), kill_producer_after: None, slow_frac: 0.0, output: None, no_wait: false, every_writer_produces: false, writers_produce: None },
        S3BenchConfig { clients: 2, producers: 1, readers: 1, duration: Duration::ZERO, kill_producer_after: None, slow_frac: 0.0, output: None, no_wait: false, every_writer_produces: false, writers_produce: None },
        S3BenchConfig { clients: 2, producers: 1, readers: 1, duration: Duration::from_secs(1), kill_producer_after: None, slow_frac: -0.1, output: None, no_wait: false, every_writer_produces: false, writers_produce: None },
        S3BenchConfig { clients: 2, producers: 1, readers: 1, duration: Duration::from_secs(1), kill_producer_after: None, slow_frac: 1.1, output: None, no_wait: false, every_writer_produces: false, writers_produce: None },
        S3BenchConfig { clients: 2, producers: 1, readers: 1, duration: Duration::from_secs(1), kill_producer_after: None, slow_frac: f64::NAN, output: None, no_wait: false, every_writer_produces: false, writers_produce: None },
        S3BenchConfig { clients: 2, producers: 0, readers: 0, duration: Duration::from_secs(1), kill_producer_after: None, slow_frac: 0.0, output: None, no_wait: false, every_writer_produces: false, writers_produce: Some(Duration::from_millis(300)..=Duration::from_millis(100)) },
        S3BenchConfig { clients: 2, producers: 1, readers: 1, duration: Duration::from_secs(1), kill_producer_after: Some(Duration::from_millis(100)), slow_frac: 0.0, output: None, no_wait: false, every_writer_produces: false, writers_produce: None },
    ];
    for (idx, cfg) in invalid_cfgs.into_iter().enumerate() {
        assert!(s3bench::run(base_log.clone(), cfg).await.is_err(), "invalid config #{idx} must fail");
    }

    // CLI `--stall-ms 300-100` must exit non-zero cleanly.
    let bin = env!("CARGO_BIN_EXE_sqlog");
    let out = Command::new(bin)
        .args(["s3log-bench", "--writers-produce", "--stall-ms", "300-100", "--seconds", "1"])
        .output()
        .expect("spawn sqlog s3log-bench");
    assert!(!out.status.success(), "--stall-ms 300-100 must fail");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("MIN must be <= MAX"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Part B: `every_writer_produces: true` + `kill_producer_after` + JSON report over s3mem + NetEm.
    // Previously hung during drain whenever producers[0] was the producer killed!
    let (s3_addr, s3_handle) = start_s3mem().await;
    let ctrl = NetEmControls::clean();
    ctrl.apply(NetEmProfile { c2s_slice: 96, s2c_slice: 96, ..Default::default() });
    let proxy = NetEmProxy::start(s3_addr, ctrl).await;
    let store = s3_lean(&proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();

    let report_path = std::env::temp_dir().join(format!("sqlog-wave10-report-{}.json", std::process::id()));
    let _ = std::fs::remove_file(&report_path);

    let log1 = S3Log::new(
        store.clone(),
        "ewp-kill",
        S3LogConfig { lag: Duration::from_millis(80), poll: Duration::from_millis(10), max_batch: 50 },
    );
    let ok1 = s3bench::run(
        log1,
        S3BenchConfig {
            clients: 3,
            producers: 0,
            readers: 0,
            duration: Duration::from_millis(700),
            kill_producer_after: Some(Duration::from_millis(200)),
            slow_frac: 0.15,
            output: Some(report_path.clone()),
            no_wait: false,
            every_writer_produces: true,
            writers_produce: None,
        },
    )
    .await
    .expect("every_writer_produces + kill_producer_after run");
    assert!(ok1, "every_writer_produces + kill_producer_after audit failed");

    let report_text = std::fs::read_to_string(&report_path).expect("JSON report written");
    let report: Json = serde_json::from_str(&report_text).expect("valid JSON report");
    assert_eq!(report["pass"], json!(true), "report: {report}");
    assert_eq!(report["clients"], json!(3));
    assert_eq!(report["producers"], json!(3));
    assert!(report["commands"].as_u64().unwrap_or(0) > 0, "expected effected commands: {report}");
    let _ = std::fs::remove_file(&report_path);

    // Part C: `no_wait: true` + `kill_producer_after` over s3mem + NetEm.
    let log2 = S3Log::new(
        store,
        "nowait-kill",
        S3LogConfig { lag: Duration::from_millis(80), poll: Duration::from_millis(10), max_batch: 50 },
    );
    let ok2 = s3bench::run(
        log2,
        S3BenchConfig {
            clients: 4,
            producers: 2,
            readers: 1,
            duration: Duration::from_millis(500),
            kill_producer_after: Some(Duration::from_millis(150)),
            slow_frac: 0.1,
            output: None,
            no_wait: true,
            every_writer_produces: false,
            writers_produce: None,
        },
    )
    .await
    .expect("no_wait + kill_producer_after run");
    assert!(ok2, "no_wait + kill_producer_after audit failed");

    proxy.shutdown();
    s3_handle.abort();
}

// ===============================================================================================
// 3. S3Client TLS handshake & URL error paths over NetEmProxy
// ===============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3client_tls_handshake_and_url_error_paths_over_netem() {
    // URL parsing validation matrix.
    for bad in [
        "ftp://127.0.0.1:9000",
        "127.0.0.1:9000",
        "http://",
        "https://",
        "http://127.0.0.1:9000/extra",
        "https://example.com/sub/path",
    ] {
        assert!(S3Client::new(bad, "b", "ak", "sk", "us-east-1").is_err(), "{bad} must be rejected");
    }
    // Valid IPv6 default-port URLs construct cleanly.
    assert!(S3Client::new("http://[::1]", "b", "ak", "sk", "us-east-1").is_ok());
    assert!(S3Client::new("https://[::1]", "b", "ak", "sk", "us-east-1").is_ok());
    assert!(S3Client::new("https://127.0.0.1:8443/", "b", "ak", "sk", "us-east-1").is_ok());

    // Connecting `https://` S3Client to a plain-TCP server behind NetEmProxy fails the TLS
    // handshake cleanly (no panic, no hang).
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plain_addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        while let Ok((mut s, _)) = listener.accept().await {
            tokio::spawn(async move {
                let _ = s.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n").await;
            });
        }
    })
    .abort_handle();
    let proxy = NetEmProxy::start(plain_addr, NetEmControls::clean()).await;

    let tls_client = S3Client::new(&format!("https://{}", proxy.addr), "b", "ak", "sk", "us-east-1").unwrap();
    assert!(tls_client.get("k").await.is_err(), "TLS handshake against plain TCP must fail");
    assert!(
        matches!(tls_client.create("k", Bytes::from_static(b"v")).await, Err(PutError::Unknown(_))),
        "TLS PUT against plain TCP must return PutError::Unknown"
    );

    proxy.shutdown();
    srv.abort();

    // Closed port returns clean connection error (not panic).
    let closed_port = free_port();
    let dead_client = S3Client::new(&format!("http://127.0.0.1:{closed_port}"), "b", "ak", "sk", "us-east-1").unwrap();
    assert!(dead_client.get("k").await.is_err());
    assert!(matches!(dead_client.update("k", "\"1\"", Bytes::from_static(b"v")).await, Err(PutError::Unknown(_))));
}

// ===============================================================================================
// 4. Hegel property test: sql::model delta/undelta/digest/encode/decode & FxRecord discrimination
// ===============================================================================================

#[hegel::test(test_cases = 120)]
fn hegel_sql_model_delta_and_digest_properties(tc: TestCase) {
    let pgno = tc.draw(gs::integers::<u32>().min_value(1).max_value(10_000));
    let base_fill = tc.draw(gs::integers::<u8>());
    let new_fill = tc.draw(gs::integers::<u8>().filter(|&b| b != base_fill));
    // Test around the PAGE_SIZE / 2 XOR threshold: 0, sparse, 2047, 2048, 2049, full.
    let diff_count = tc.draw(gs::sampled_from(vec![
        0usize,
        1,
        64,
        PAGE_SIZE / 2 - 1,
        PAGE_SIZE / 2,
        PAGE_SIZE / 2 + 1,
        PAGE_SIZE,
    ]));
    let start_offset = tc.draw(gs::integers::<usize>().min_value(0).max_value(PAGE_SIZE - diff_count));

    let base: Page = vec![base_fill; PAGE_SIZE].into();
    let mut new_vec = vec![base_fill; PAGE_SIZE];
    new_vec[start_offset..start_offset + diff_count].fill(new_fill);
    let new_page: Page = new_vec.into();

    // With base: XOR iff strictly fewer than PAGE_SIZE / 2 bytes differ.
    let d = model::delta(pgno, &new_page, Some(&base));
    assert_eq!(d.pgno, pgno);
    assert_eq!(d.xor, diff_count < PAGE_SIZE / 2);
    assert_eq!(d.data.len(), PAGE_SIZE);
    let restored = model::undelta(&d, Some(&base)).expect("undelta with base");
    assert_eq!(restored.as_ref(), new_page.as_ref());

    if d.xor {
        assert!(model::undelta(&d, None).is_err(), "XOR delta without base must error");
    }

    // Without base: always full page (xor = false).
    let d_full = model::delta(pgno, &new_page, None);
    assert!(!d_full.xor);
    assert_eq!(model::undelta(&d_full, None).unwrap().as_ref(), new_page.as_ref());

    // Wrong page length must always error.
    let bad_len = PageDelta { pgno, xor: false, data: vec![0u8; PAGE_SIZE - 1] };
    assert!(model::undelta(&bad_len, Some(&base)).is_err());

    // Untagged `FxRecord` round-trip preserves Effect vs Snapshot discrimination.
    let fx = FxRecord::Effect(Effect {
        producer: 7,
        base: 3,
        cmd_from: 10,
        cmd_to: 12,
        db_pages: pgno,
        pages: vec![d],
        outcomes: vec![BatchOutcome {
            writer: 9,
            batch_no: 4,
            cmd_seq: 11,
            txns: vec![
                TxnOutcome::Committed { changes: 1, rows: vec![vec![json!(1), json!("ok")]], result: Some(Json::Null) },
                TxnOutcome::Aborted { error: "nope".into() },
            ],
        }],
        digest: model::digest(&[(pgno, new_page.clone())], pgno),
    });
    let encoded_fx = model::encode(&fx);
    assert!(matches!(model::decode::<FxRecord>(&encoded_fx).unwrap(), FxRecord::Effect(e) if e.base == 3 && e.db_pages == pgno));

    let snap = FxRecord::Snapshot(Manifest {
        writer: 7,
        version: 4,
        cmd_next: 12,
        db_pages: pgno,
        digest: model::digest(&[(pgno, new_page.clone())], pgno),
        chunks: vec![0, 1],
    });
    let encoded_snap = model::encode(&snap);
    assert!(matches!(model::decode::<FxRecord>(&encoded_snap).unwrap(), FxRecord::Snapshot(m) if m.version == 4 && m.chunks == [0, 1]));

    // Corrupted zstd payload returns Err.
    assert!(model::decode::<FxRecord>(b"not-valid-zstd-bytes").is_err());

    // Digest changes if db_pages or page bytes change.
    let dig1 = model::digest(&[(pgno, new_page.clone())], pgno);
    let dig2 = model::digest(&[(pgno, new_page)], pgno + 1);
    assert_ne!(dig1, dig2);
}

// ===============================================================================================
// 5. Hegel equivalence test: s3log::s3 (object_store) vs s3log::s3_lean (S3Client) over NetEm
// ===============================================================================================

#[hegel::test(test_cases = 35)]
fn hegel_s3log_objects_vs_lean_store_equivalence_over_netem(tc: TestCase) {
    let ops_count = tc.draw(gs::integers::<usize>().min_value(8).max_value(28));
    #[derive(Clone, Debug)]
    enum Op {
        Create { key: String, val: Vec<u8> },
        Get { key: String },
        Update { key: String, use_valid_etag: bool, val: Vec<u8> },
        List { dir: String, after: String },
    }
    let dirs = ["alpha", "alpha/sub", "beta"];
    let suffixes = ["k0", "k1", "k2", "k3", "a b", "x+y", "z_9"];
    let mut ops = Vec::with_capacity(ops_count);
    for _ in 0..ops_count {
        let dir = tc.draw(gs::sampled_from(dirs.to_vec())).to_string();
        let suf = tc.draw(gs::sampled_from(suffixes.to_vec())).to_string();
        let key = format!("{dir}/{suf}");
        let val = tc.draw(gs::vecs(gs::integers::<u8>()).min_size(0).max_size(64));
        let kind = tc.draw(gs::integers::<u8>().min_value(0).max_value(3));
        ops.push(match kind {
            0 => Op::Create { key, val },
            1 => Op::Get { key },
            2 => Op::Update { key, use_valid_etag: tc.draw(gs::booleans()), val },
            _ => {
                let after = if tc.draw(gs::booleans()) { String::new() } else { format!("{dir}/{suf}") };
                Op::List { dir, after }
            }
        });
    }

    rt().block_on(async move {
        let (addr1, h1) = start_s3mem().await;
        let (addr2, h2) = start_s3mem().await;
        let c1 = NetEmControls::clean();
        let c2 = NetEmControls::clean();
        c1.apply(NetEmProfile { c2s_slice: 29, s2c_slice: 31, ..Default::default() });
        c2.apply(NetEmProfile { c2s_slice: 29, s2c_slice: 31, ..Default::default() });
        let p1 = NetEmProxy::start(addr1, c1).await;
        let p2 = NetEmProxy::start(addr2, c2).await;

        let obj_store: Arc<dyn Store> = s3(&p1.http_endpoint(), "eq", "ak", "sk", "us-east-1").unwrap();
        let lean_store: Arc<dyn Store> = s3_lean(&p2.http_endpoint(), "eq", "ak", "sk", "us-east-1").unwrap();

        let mut oracle: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        let mut obj_etags: BTreeMap<String, String> = BTreeMap::new();
        let mut lean_etags: BTreeMap<String, String> = BTreeMap::new();

        for op in ops {
            match op {
                Op::Create { key, val } => {
                    let r_obj = obj_store.create(&key, Bytes::from(val.clone())).await;
                    let r_lean = lean_store.create(&key, Bytes::from(val.clone())).await;
                    let existed = oracle.contains_key(&key);
                    if existed {
                        assert!(matches!(r_obj, Err(PutError::Condition)), "obj create existing {key}: {r_obj:?}");
                        assert!(matches!(r_lean, Err(PutError::Condition)), "lean create existing {key}: {r_lean:?}");
                    } else {
                        let e1 = r_obj.expect("obj create new");
                        let e2 = r_lean.expect("lean create new");
                        oracle.insert(key.clone(), val);
                        obj_etags.insert(key.clone(), e1);
                        lean_etags.insert(key, e2);
                    }
                }
                Op::Get { key } => {
                    let g_obj = obj_store.get(&key).await.expect("obj get");
                    let g_lean = lean_store.get(&key).await.expect("lean get");
                    let expected = oracle.get(&key).map(|v| Bytes::from(v.clone()));
                    assert_eq!(g_obj.as_ref().map(|(b, _)| b.clone()), expected, "obj get {key}");
                    assert_eq!(g_lean.as_ref().map(|(b, _)| b.clone()), expected, "lean get {key}");
                }
                Op::Update { key, use_valid_etag, val } => {
                    let e1 = if use_valid_etag {
                        obj_etags.get(&key).cloned().unwrap_or_else(|| "\"stale\"".into())
                    } else {
                        "\"stale\"".into()
                    };
                    let e2 = if use_valid_etag {
                        lean_etags.get(&key).cloned().unwrap_or_else(|| "\"stale\"".into())
                    } else {
                        "\"stale\"".into()
                    };
                    let r_obj = obj_store.update(&key, &e1, Bytes::from(val.clone())).await;
                    let r_lean = lean_store.update(&key, &e2, Bytes::from(val.clone())).await;
                    let should_succeed = use_valid_etag && oracle.contains_key(&key);
                    if should_succeed {
                        let ne1 = r_obj.expect("obj update valid");
                        let ne2 = r_lean.expect("lean update valid");
                        oracle.insert(key.clone(), val);
                        obj_etags.insert(key.clone(), ne1);
                        lean_etags.insert(key, ne2);
                    } else {
                        assert!(matches!(r_obj, Err(PutError::Condition)), "obj update fail {key}: {r_obj:?}");
                        assert!(matches!(r_lean, Err(PutError::Condition)), "lean update fail {key}: {r_lean:?}");
                    }
                }
                Op::List { dir, after } => {
                    let l_obj: Vec<String> = obj_store.list(&dir, &after).try_collect().await.expect("obj list");
                    let l_lean: Vec<String> = lean_store.list(&dir, &after).try_collect().await.expect("lean list");
                    let prefix = format!("{dir}/");
                    let expected: Vec<String> = oracle
                        .keys()
                        .filter(|k| k.starts_with(&prefix) && (after.is_empty() || k.as_str() > after.as_str()))
                        .cloned()
                        .collect();
                    assert_eq!(l_obj, expected, "obj list dir={dir} after={after}");
                    assert_eq!(l_lean, expected, "lean list dir={dir} after={after}");
                }
            }
        }

        p1.shutdown();
        p2.shutdown();
        h1.abort();
        h2.abort();
    });
}

// ===============================================================================================
// 6. Real OS child-process E2E for `sqlog serve` and `sqlog sql-serve` behind NetEmProxy
// ===============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_serve_and_sql_serve_process_e2e_over_netem() {
    let bin = env!("CARGO_BIN_EXE_sqlog");
    let client = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap();

    // Part A: `sqlog serve` (KV HTTP server) behind NetEmProxy.
    let kv_port = free_port();
    let kv_listen = format!("127.0.0.1:{kv_port}");
    let _kv_child = ChildGuard(
        Command::new(bin)
            .args(["serve", "--log", "mem", "--mem-latency-ms", "1", "--listen", &kv_listen])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sqlog serve"),
    );

    let kv_addr: std::net::SocketAddr = kv_listen.parse().unwrap();
    let kv_ctrl = NetEmControls::clean();
    kv_ctrl.apply(NetEmProfile { c2s_slice: 32, s2c_slice: 32, ..Default::default() });
    let kv_proxy = NetEmProxy::start(kv_addr, kv_ctrl).await;

    // Wait until `/status` responds 200 OK.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(r) = client.get(format!("{}/status", kv_proxy.http_endpoint())).send().await
            && r.status().is_success()
        {
            break;
        }
        assert!(Instant::now() < deadline, "sqlog serve did not become ready");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Seed two accounts, transfer 250, verify `/get`, `/scan`, and `/status`.
    for (k, v) in [("acct/a", 1000), ("acct/b", 500)] {
        let r = client
            .post(format!("{}/txn", kv_proxy.http_endpoint()))
            .json(&json!({ "op": "put", "key": k, "value": v }))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success(), "put {k}: {}", r.status());
    }
    let tx = client
        .post(format!("{}/txn", kv_proxy.http_endpoint()))
        .json(&json!({ "op": "transfer", "from": "acct/a", "to": "acct/b", "amount": 250 }))
        .send()
        .await
        .unwrap();
    assert!(tx.status().is_success());
    let tx_json: Json = tx.json().await.unwrap();
    let min_seq = tx_json["seq"].as_u64().unwrap() + 1;

    let get_a: Json = client
        .get(format!("{}/get/acct%2Fa?min_seq={min_seq}", kv_proxy.http_endpoint()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(get_a["value"], json!(750));

    let scan: Json = client
        .get(format!("{}/scan?prefix=acct/&limit=10&min_seq={min_seq}", kv_proxy.http_endpoint()))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(scan["items"], json!([["acct/a", 750], ["acct/b", 750]]));

    let st: Json = client.get(format!("{}/status", kv_proxy.http_endpoint())).send().await.unwrap().json().await.unwrap();
    assert_eq!(st["keys"], json!(2));
    assert_eq!(st["txns_applied"], json!(3));

    kv_proxy.shutdown();
    drop(_kv_child);

    // Part B: `sqlog sql-serve --producer` behind NetEmProxy.
    let sql_port = free_port();
    let sql_listen = format!("127.0.0.1:{sql_port}");
    let _sql_child = ChildGuard(
        Command::new(bin)
            .args(["sql-serve", "--log", "mem", "--mem-latency-ms", "1", "--producer", "--listen", &sql_listen])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sqlog sql-serve"),
    );

    let sql_addr: std::net::SocketAddr = sql_listen.parse().unwrap();
    let sql_ctrl = NetEmControls::clean();
    sql_ctrl.apply(NetEmProfile { c2s_slice: 32, s2c_slice: 32, ..Default::default() });
    let sql_proxy = NetEmProxy::start(sql_addr, sql_ctrl).await;

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(r) = client.get(format!("{}/status", sql_proxy.http_endpoint())).send().await
            && r.status().is_success()
        {
            break;
        }
        assert!(Instant::now() < deadline, "sqlog sql-serve did not become ready");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let create: Json = client
        .post(format!("{}/txn", sql_proxy.http_endpoint()))
        .json(&SqlTxn {
            stmts: vec![
                Stmt { sql: "CREATE TABLE items(id INTEGER PRIMARY KEY, qty INTEGER)".into(), params: vec![] },
                Stmt { sql: "INSERT INTO items VALUES (1, 10), (2, 20)".into(), params: vec![] },
            ],
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(create["outcome"]["committed"].is_object(), "create: {create}");

    let js_update: Json = client
        .post(format!("{}/txn", sql_proxy.http_endpoint()))
        .json(&SqlTxn {
            js: Some("db.exec('UPDATE items SET qty = qty + ?1 WHERE id = ?2', args); return db.query('SELECT sum(qty) AS s FROM items')[0].s;".into()),
            args: json!([5, 1]),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(js_update["outcome"]["committed"]["result"], json!(35));
    let min_cmd = js_update["cmd_seq"].as_u64().unwrap() + 1;

    let q: Json = client
        .post(format!("{}/query", sql_proxy.http_endpoint()))
        .json(&json!({ "sql": "SELECT id, qty FROM items ORDER BY id", "min_cmd": min_cmd }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(q["columns"], json!(["id", "qty"]));
    assert_eq!(q["rows"], json!([[1, 15], [2, 20]]));

    let sql_st: Json = client.get(format!("{}/status", sql_proxy.http_endpoint())).send().await.unwrap().json().await.unwrap();
    assert_eq!(sql_st["producer"], json!(true));
    assert_eq!(sql_st["diverged"], json!(0));

    sql_proxy.shutdown();
}
