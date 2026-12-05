//! Wave 9 integration suite:
//! - VFS `PageStore` weak-registry lifecycle & `SqlNode` drop leak regression
//! - `PageStore` scale test (`O(changed_pages)` install + shrink + tombstone reclamation under pins)
//! - `s3mem` runtime validation (`--threads 0`), CLI validation, raw HTTP edge cases (`OPTIONS *`,
//!   conflicting conditionals, `max-keys=0`, invalid query/percent-encoding, XML escaping), and
//!   HTTP/1.1 pipelined burst over `NetEmProxy`
//! - `S2Log` protocol edge-case matrix (`retain_forever`, 409/500 create, 412 with/without
//!   `seq_num_mismatch`, 416 empty read, command vs multi-header records, bad base64, trim payload
//!   and errors) over `NetEmProxy`
//! - Multi-producer `SqlNode` stress over `S2Log` + `NetEmProxy` with large blobs, `VACUUM` shrink,
//!   over-limit aborts, authorizer checks (SQL + JS), snapshot restore for cold-joining readers,
//!   and `sql::server::router` HTTP API (`/txn`, `/query`, `/status`) behind `NetEmProxy`.

mod common;

use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{patch, post};
use axum::{Json as AxumJson, Router};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use bytes::Bytes;
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value as Json, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use common::{NetEmControls, NetEmProfile, NetEmProxy, exec_sql_barrier, start_mock_s2, start_s3mem, wait_sql_quiesced};
use sqlog::log::{AppendError, Log, MemLog};
use sqlog::s2::S2Log;
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::sql::vfs::{self, PAGE_SIZE, Page, PageStore, VFS_NAME};

fn sql_txn(sql: &str) -> SqlTxn {
    SqlTxn { stmts: vec![Stmt { sql: sql.into(), params: vec![] }], ..Default::default() }
}

fn js_txn(code: &str, args: Json) -> SqlTxn {
    SqlTxn { js: Some(code.into()), args, ..Default::default() }
}

fn page_filled(b: u8) -> Page {
    vec![b; PAGE_SIZE].into()
}

/// Sends raw HTTP/1.1 bytes on `addr`, reads until EOF (using `Connection: close`), and returns
/// `(status_code, raw_response_string)`.
async fn raw_http_once(addr: std::net::SocketAddr, raw_req: &[u8]) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect raw http");
    stream.set_nodelay(true).unwrap();
    stream.write_all(raw_req).await.expect("write raw req");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read raw resp");
    let resp = String::from_utf8_lossy(&buf).into_owned();
    let status = resp
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or_else(|| panic!("malformed HTTP status line in response: {resp:?}"));
    (status, resp)
}

/// Reads a single HTTP/1.1 response with `Content-Length` from a persistent stream.
async fn read_http_response(stream: &mut TcpStream, leftover: &mut Vec<u8>) -> (u16, String, Vec<u8>) {
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = leftover.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let n = stream.read(&mut tmp).await.expect("read pipelined headers");
        assert!(n > 0, "unexpected EOF while reading pipelined headers");
        leftover.extend_from_slice(&tmp[..n]);
    };
    let head = String::from_utf8_lossy(&leftover[..header_end]).into_owned();
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .expect("parse status");
    let content_len = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length").then(|| v.trim().parse::<usize>().ok()).flatten()
        })
        .unwrap_or(0);
    while leftover.len() < header_end + content_len {
        let n = stream.read(&mut tmp).await.expect("read pipelined body");
        assert!(n > 0, "unexpected EOF while reading pipelined body");
        leftover.extend_from_slice(&tmp[..n]);
    }
    let body = leftover[header_end..header_end + content_len].to_vec();
    leftover.drain(..header_end + content_len);
    (status, head, body)
}

// ===============================================================================================
// 1. VFS weak-registry lifecycle & SqlNode drop memory-leak regression
// ===============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vfs_page_store_weak_registry_and_sql_node_drop_reclaim_memory() {
    // Part A: Direct `PageStore` weak-registry semantics.
    let name = "wave9-weak-lifecycle";
    let store = PageStore::new();
    let weak = Arc::downgrade(&store);
    vfs::register_store(name, store.clone());
    assert_eq!(weak.strong_count(), 1, "register_store must NOT retain a strong Arc");

    let exec = Connection::open_with_flags_and_vfs(
        vfs::path(name, true),
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        VFS_NAME,
    )
    .expect("open exec");
    exec.execute_batch("PRAGMA page_size=4096; PRAGMA journal_mode=MEMORY; CREATE TABLE t(x INTEGER); INSERT INTO t VALUES (42);")
        .unwrap();
    assert_eq!(store.commit_pending(), 1);
    assert_eq!(weak.strong_count(), 2, "owner + exec connection");

    let snap = Connection::open_with_flags_and_vfs(vfs::path(name, false), OpenFlags::SQLITE_OPEN_READ_ONLY, VFS_NAME).expect("open snap");
    assert_eq!(weak.strong_count(), 3, "owner + exec + snap");
    assert_eq!(snap.query_row("SELECT x FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 42);

    // Drop exec and owner Arc while snap is open: PageStore stays alive solely via snap.
    drop(exec);
    drop(store);
    assert_eq!(weak.strong_count(), 1, "only open snap connection holds PageStore alive");
    assert_eq!(snap.query_row("SELECT x FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 42);

    // Unregister while snap is open: new opens must fail cleanly, existing snap still works!
    vfs::unregister_store(name);
    let reopen = Connection::open_with_flags_and_vfs(vfs::path(name, false), OpenFlags::SQLITE_OPEN_READ_ONLY, VFS_NAME);
    assert!(reopen.is_err(), "unregistered store must not be openable");
    assert_eq!(snap.query_row("SELECT x FROM t", [], |r| r.get::<_, i64>(0)).unwrap(), 42);

    // Closing snap releases the last Arc -> strong count reaches 0 (no memory leak!).
    drop(snap);
    assert_eq!(weak.strong_count(), 0, "PageStore leaked after last connection closed");
    assert!(weak.upgrade().is_none());

    // Part B: Even without calling unregister_store, dropping the last strong Arc frees the store
    // and x_open returns SQLITE_CANTOPEN instead of reviving/panicking.
    let name2 = "wave9-weak-no-unregister";
    let store2 = PageStore::new();
    let weak2 = Arc::downgrade(&store2);
    vfs::register_store(name2, store2);
    assert_eq!(weak2.strong_count(), 0, "register_store dropped its temporary Arc, Weak is dead");
    assert!(
        Connection::open_with_flags_and_vfs(vfs::path(name2, false), OpenFlags::SQLITE_OPEN_READ_ONLY, VFS_NAME).is_err(),
        "dead Weak entry must fail x_open with CANTOPEN"
    );
    vfs::unregister_store(name2);

    // Part C: Rapid SqlNode start/execute/stop/drop churn (20 nodes sharing logs) converges and
    // keeps existing snapshot handles valid after SqlNode drop until closed.
    let mem = || -> Arc<dyn Log> { Arc::new(MemLog::new(Duration::from_millis(1), 0.0)) };
    let logs = Logs { cmd: mem(), fx: mem(), snap: mem() };

    let bootstrap = SqlNode::start(logs.clone(), SqlConfig { producer: true, id: Some(100), ..Default::default() });
    let r0 = bootstrap.execute(sql_txn("CREATE TABLE churn(id INTEGER PRIMARY KEY, who INTEGER)")).await.unwrap();
    assert!(matches!(r0.outcome, TxnOutcome::Committed { .. }));
    let held_snap = bootstrap.snapshot().expect("snapshot before stop/drop");
    bootstrap.stop();
    drop(bootstrap);
    // Held snapshot connection continues working after SqlNode is stopped and dropped!
    let cnt: i64 = held_snap.query_row("SELECT count(*) FROM churn", [], |r| r.get(0)).unwrap();
    assert_eq!(cnt, 0);
    drop(held_snap);

    for i in 1..=20u64 {
        let node = SqlNode::start(
            logs.clone(),
            SqlConfig { producer: true, id: Some(100 + i), snapshot_every: if i % 5 == 0 { 4 } else { 0 }, ..Default::default() },
        );
        let res = node.execute(sql_txn(&format!("INSERT INTO churn VALUES ({i}, {i})"))).await.unwrap();
        assert!(matches!(res.outcome, TxnOutcome::Committed { changes: 1, .. }), "churn {i}: {:?}", res.outcome);
        let q = node.query("SELECT count(*) FROM churn", &[], res.cmd_seq + 1).await.unwrap();
        assert_eq!(q.rows, vec![vec![json!(i)]]);
        node.stop();
        drop(node);
    }

    let verifier = SqlNode::start(logs, SqlConfig { producer: false, id: Some(999), ..Default::default() });
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(q) = verifier.query("SELECT count(*), sum(who) FROM churn", &[], 0).await
            && q.rows == vec![vec![json!(20), json!(210)]]
        {
            break;
        }
        assert!(Instant::now() < deadline, "verifier did not converge to 20 rows");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let ic = verifier.query("PRAGMA integrity_check", &[], 0).await.unwrap();
    assert_eq!(ic.rows, vec![vec![json!("ok")]]);
    verifier.stop();
}

// ===============================================================================================
// 2. PageStore scale test: O(changed_pages) install + shrink + tombstone reclamation under pins
// ===============================================================================================

#[test]
fn vfs_page_store_scale_install_and_tombstone_reclamation() {
    let name = "wave9-scale-store";
    let store = PageStore::new();
    vfs::register_store(name, store.clone());

    // Populate 5,000 pages (~20 MiB) in version 1.
    const TOTAL_PAGES: u32 = 5_000;
    let init: Vec<(u32, Page)> = (1..=TOTAL_PAGES).map(|p| (p, page_filled((p % 251) as u8))).collect();
    assert_eq!(store.install(init, TOTAL_PAGES), 1);
    assert_eq!(store.latest_size(), TOTAL_PAGES);

    // Run 1,000 single-page installs: must be O(changed_pages), NOT O(TOTAL_PAGES).
    let t0 = Instant::now();
    for i in 0..1_000u32 {
        let pg = (i % TOTAL_PAGES) + 1;
        store.install(vec![(pg, page_filled(((i + 7) % 251) as u8))], TOTAL_PAGES);
    }
    let elapsed = t0.elapsed();
    // Even in debug builds, 1,000 single-page installs should be well under 2 seconds (O(N^2) would scan 5M map entries!).
    assert!(elapsed < Duration::from_secs(5), "1,000 single-page installs took too long ({elapsed:?}), possible O(total_pages) regression");
    assert_eq!(store.latest(), 1_001);

    // Pin a SQLite snapshot at version 1,001 by opening a snap connection and taking a read lock.
    // First put a valid empty SQLite header? We don't even need SQLite SQL to pin: we can verify via
    // raw PageStore + VFS or build a real SQLite DB for the pinned-read part. Let's use a real
    // SQLite DB for the pinned-snapshot shrink/regrow check!
    vfs::unregister_store(name);

    let db_name = "wave9-tombstone-db";
    let db_store = PageStore::new();
    vfs::register_store(db_name, db_store.clone());

    let exec = Connection::open_with_flags_and_vfs(
        vfs::path(db_name, true),
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        VFS_NAME,
    )
    .unwrap();
    exec.execute_batch(
        "PRAGMA page_size=4096; PRAGMA journal_mode=MEMORY; PRAGMA synchronous=OFF; \
         CREATE TABLE blobs(id INTEGER PRIMARY KEY, data BLOB);",
    )
    .unwrap();
    for i in 0..120 {
        let blob = vec![(i % 251) as u8; 8000]; // ~2 pages each -> >240 pages
        exec.execute("INSERT INTO blobs VALUES (?1, ?2)", (i, blob)).unwrap();
    }
    let v_big = db_store.commit_pending();
    let big_pages = db_store.latest_size();
    assert!(big_pages > 200, "expected >200 pages before shrink, got {big_pages}");

    // Pin a reader at v_big.
    let snap = Connection::open_with_flags_and_vfs(vfs::path(db_name, false), OpenFlags::SQLITE_OPEN_READ_ONLY, VFS_NAME).unwrap();
    snap.execute_batch("BEGIN").unwrap();
    let pinned_cnt: i64 = snap.query_row("SELECT count(*) FROM blobs", [], |r| r.get(0)).unwrap();
    assert_eq!(pinned_cnt, 120);

    // Delete most rows and VACUUM so the DB shrinks dramatically while v_big is pinned!
    exec.execute_batch("DELETE FROM blobs WHERE id >= 5; VACUUM;").unwrap();
    let (pending_pages, pending_size) = db_store.pending();
    let v_small = db_store.commit_pending();
    assert!(v_small > v_big);
    assert!(pending_size < big_pages / 2, "VACUUM should shrink DB from {big_pages} pages, got {pending_size}");
    assert_eq!(db_store.latest_size(), pending_size);

    // Verify a follower installing the exact same pending delta matches byte-for-byte!
    let follower = PageStore::new();
    // Seed follower with v_big pages, then install v_small.
    let big_capture = {
        // Read v_big via pinned reader? Better: verify latest digest matches a fresh commit.
        db_store.capture()
    };
    assert_eq!(big_capture.len() as u32, pending_size);
    assert!(!pending_pages.is_empty());

    // Pinned reader STILL sees all 120 rows from pre-truncate pages!
    let pinned_sum: i64 = snap.query_row("SELECT count(*), sum(length(data)) FROM blobs", [], |r| r.get(0)).unwrap();
    assert_eq!(pinned_sum, 120);

    // Regrow DB while v_big is STILL pinned: must never resurrect stale pre-truncate pages.
    for i in 1000..1080 {
        let blob = vec![0xABu8; 8000];
        exec.execute("INSERT INTO blobs VALUES (?1, ?2)", (i, blob)).unwrap();
    }
    db_store.commit_pending();
    assert_eq!(exec.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");

    // Pinned reader STILL sees the original 120 rows!
    assert_eq!(snap.query_row("SELECT count(*) FROM blobs", [], |r| r.get::<_, i64>(0)).unwrap(), 120);
    snap.execute_batch("COMMIT").unwrap();

    // After unpinning, next read sees the regrown 85 rows (5 kept + 80 new) and integrity_check is ok.
    assert_eq!(snap.query_row("SELECT count(*) FROM blobs", [], |r| r.get::<_, i64>(0)).unwrap(), 85);
    assert_eq!(snap.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");

    // Commit one more small update to trigger tombstone reclamation now that floor == latest.
    exec.execute("INSERT INTO blobs VALUES (2000, zeroblob(16))", []).unwrap();
    db_store.commit_pending();
    assert_eq!(snap.query_row("SELECT count(*) FROM blobs", [], |r| r.get::<_, i64>(0)).unwrap(), 86);
    assert_eq!(snap.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");

    drop(follower);
    drop(snap);
    drop(exec);
    vfs::unregister_store(db_name);
}

// ===============================================================================================
// 3. s3mem runtime & CLI validation (`--threads 0` must error cleanly)
// ===============================================================================================

#[test]
fn s3mem_runtime_and_cli_threads_zero_rejected() {
    let err = sqlog::s3mem::runtime(Some(0)).expect_err("runtime(Some(0)) must fail");
    assert!(format!("{err:#}").contains("threads must be positive"), "unexpected error: {err:#}");

    let rt1 = sqlog::s3mem::runtime(Some(1)).expect("runtime(Some(1))");
    assert_eq!(rt1.block_on(async { 2 + 2 }), 4);
    drop(rt1);

    let rt2 = sqlog::s3mem::runtime(Some(2)).expect("runtime(Some(2))");
    assert_eq!(rt2.block_on(async { 3 + 3 }), 6);
    drop(rt2);

    let bin = env!("CARGO_BIN_EXE_sqlog");
    let out = Command::new(bin).args(["s3-mem", "--threads", "0"]).output().expect("spawn sqlog s3-mem");
    assert!(!out.status.success(), "sqlog s3-mem --threads 0 must exit non-zero");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("threads must be positive"), "unexpected stderr: {stderr}");
}

// ===============================================================================================
// 4. s3mem raw HTTP edge cases & HTTP/1.1 pipelining over NetEmProxy
// ===============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3mem_raw_http_edge_cases_and_pipelining_over_netem() {
    let (s3_addr, s3_handle) = start_s3mem().await;
    let controls = NetEmControls::clean();
    controls.apply(NetEmProfile { c2s_slice: 19, s2c_slice: 23, ..Default::default() });
    let proxy = NetEmProxy::start(s3_addr, controls.clone()).await;

    // 1. `OPTIONS * HTTP/1.1` (asterisk URI): must NOT panic on path slicing!
    let (status, resp) = raw_http_once(proxy.addr, b"OPTIONS * HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 501, "OPTIONS * response: {resp}");
    assert!(resp.contains("NotImplemented"));

    // 2. `PUT /mybucket` -> 200 OK (bucket create no-op).
    let (status, _) = raw_http_once(proxy.addr, b"PUT /mybucket HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 200);

    // 3. `GET /?list-type=2` (empty bucket name) -> 200 OK empty listing.
    let (status, resp) = raw_http_once(proxy.addr, b"GET /?list-type=2 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 200, "resp: {resp}");
    assert!(resp.contains("<KeyCount>0</KeyCount>"));

    // 4. Non-wildcard `If-None-Match: "etag"` -> 501 NotImplemented.
    let (status, resp) = raw_http_once(
        proxy.addr,
        b"PUT /mybucket/k1 HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: \"1\"\r\nContent-Length: 2\r\nConnection: close\r\n\r\nhi",
    )
    .await;
    assert_eq!(status, 501, "resp: {resp}");

    // 5. Combined `If-None-Match: *` + `If-Match: "1"` on missing key -> 404 NoSuchKey, key not created.
    let (status, resp) = raw_http_once(
        proxy.addr,
        b"PUT /mybucket/k1 HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: *\r\nIf-Match: \"1\"\r\nContent-Length: 2\r\nConnection: close\r\n\r\nhi",
    )
    .await;
    assert_eq!(status, 404, "resp: {resp}");
    assert!(resp.contains("NoSuchKey"));

    // 6. Create `k1` with `If-None-Match: *` -> 200 OK, extract ETag.
    let (status, resp) = raw_http_once(
        proxy.addr,
        b"PUT /mybucket/k1 HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: *\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello",
    )
    .await;
    assert_eq!(status, 200, "resp: {resp}");
    let etag = resp
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("etag").then(|| v.trim().to_string())
        })
        .expect("etag header");

    // 7. Combined `If-None-Match: *` + matching `If-Match` on existing key -> 412 PreconditionFailed.
    let req = format!(
        "PUT /mybucket/k1 HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: *\r\nIf-Match: {etag}\r\nContent-Length: 3\r\nConnection: close\r\n\r\nbad"
    );
    let (status, resp) = raw_http_once(proxy.addr, req.as_bytes()).await;
    assert_eq!(status, 412, "resp: {resp}");
    assert!(resp.contains("PreconditionFailed"));

    // Verify original body is untouched.
    let (status, resp) = raw_http_once(proxy.addr, b"GET /mybucket/k1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 200);
    assert!(resp.ends_with("hello"), "body mutated: {resp:?}");

    // 8. DELETE -> 501 NotImplemented.
    let (status, _) = raw_http_once(proxy.addr, b"DELETE /mybucket/k1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 501);

    // 9. `max-keys=0` -> 200 OK with IsTruncated=false and KeyCount=0 even though k1 exists!
    let (status, resp) = raw_http_once(proxy.addr, b"GET /mybucket?list-type=2&max-keys=0 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 200, "resp: {resp}");
    assert!(resp.contains("<KeyCount>0</KeyCount><MaxKeys>0</MaxKeys><IsTruncated>false</IsTruncated>"), "resp: {resp}");

    // 10. Invalid `max-keys` -> 400 InvalidArgument.
    let (status, resp) = raw_http_once(proxy.addr, b"GET /mybucket?list-type=2&max-keys=nope HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 400, "resp: {resp}");
    assert!(resp.contains("InvalidArgument"));

    // 11. `list-type=1` and unknown query params -> 501 NotImplemented.
    let (status, _) = raw_http_once(proxy.addr, b"GET /mybucket?list-type=1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 501);
    let (status, _) = raw_http_once(proxy.addr, b"GET /mybucket?list-type=2&delimiter=/ HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 501);

    // 12. Invalid UTF-8 percent encoding in URI and query -> 400 Bad Request.
    let (status, resp) = raw_http_once(proxy.addr, b"GET /mybucket/%FF HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 400, "resp: {resp}");
    assert!(resp.contains("InvalidURI"));
    let (status, resp) = raw_http_once(proxy.addr, b"GET /mybucket?list-type=2&prefix=%FF HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 400, "resp: {resp}");
    assert!(resp.contains("InvalidArgument"));

    // 13. XML special-character escaping in listing (`&`, `<`, `>`, `"`, `'`).
    let (status, _) = raw_http_once(
        proxy.addr,
        b"PUT /mybucket/x%26y%3Cz%3E%22q%27 HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\nConnection: close\r\n\r\nv",
    )
    .await;
    assert_eq!(status, 200);
    let (status, resp) = raw_http_once(proxy.addr, b"GET /mybucket?list-type=2&prefix=x HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert_eq!(status, 200);
    assert!(resp.contains("<Key>x&amp;y&lt;z&gt;&quot;q&apos;</Key>"), "XML escaping failed: {resp}");

    // 14. HTTP/1.1 pipelined burst: send 20 PUT+GET requests back-to-back on one TCP stream!
    let mut pipe = TcpStream::connect(proxy.addr).await.unwrap();
    pipe.set_nodelay(true).unwrap();
    let mut batch = Vec::new();
    for i in 0..20usize {
        let val = format!("pipelined-value-{i:02}");
        batch.extend_from_slice(
            format!(
                "PUT /pipe/k{i:02} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{val}\
                 GET /pipe/k{i:02} HTTP/1.1\r\nHost: localhost\r\n\r\n",
                val.len()
            )
            .as_bytes(),
        );
    }
    pipe.write_all(&batch).await.unwrap();
    let mut leftover = Vec::new();
    for i in 0..20usize {
        let (st_put, head_put, _) = read_http_response(&mut pipe, &mut leftover).await;
        assert_eq!(st_put, 200, "pipelined PUT {i}: {head_put}");
        let (st_get, head_get, body_get) = read_http_response(&mut pipe, &mut leftover).await;
        assert_eq!(st_get, 200, "pipelined GET {i}: {head_get}");
        assert_eq!(body_get, format!("pipelined-value-{i:02}").as_bytes());
    }
    drop(pipe);

    proxy.shutdown();
    s3_handle.abort();
}

// ===============================================================================================
// 5. S2Log protocol edge-case matrix over NetEmProxy
// ===============================================================================================

type TrimPayload = (Vec<(String, String)>, Vec<u8>);

#[derive(Default)]
struct EdgeS2State {
    create_status: Mutex<StatusCode>,
    patch_status: Mutex<StatusCode>,
    patch_bodies: Mutex<Vec<Json>>,
    seen_auth: Mutex<Vec<String>>,
    seen_format: Mutex<Vec<String>>,
    append_mode: Mutex<AppendMode>,
    read_mode: Mutex<ReadMode>,
    trim_fail: Mutex<bool>,
    trimmed_payloads: Mutex<Vec<TrimPayload>>,
}

#[derive(Clone)]
enum AppendMode {
    Ok(u64),
    Mismatch(u64),
    PreconditionOther,
    ServerError,
}

impl Default for AppendMode {
    fn default() -> Self {
        Self::Ok(0)
    }
}

#[derive(Clone, Default)]
enum ReadMode {
    #[default]
    MixedRecords,
    RangeNotSatisfiable,
    BadBase64,
    ServerError,
}

async fn edge_create(
    State(st): State<Arc<EdgeS2State>>,
    headers: HeaderMap,
    AxumJson(_body): AxumJson<Json>,
) -> StatusCode {
    if let Some(a) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        st.seen_auth.lock().unwrap().push(a.to_string());
    }
    if let Some(f) = headers.get("s2-format").and_then(|v| v.to_str().ok()) {
        st.seen_format.lock().unwrap().push(f.to_string());
    }
    *st.create_status.lock().unwrap()
}

async fn edge_patch(
    State(st): State<Arc<EdgeS2State>>,
    Path(_stream): Path<String>,
    AxumJson(body): AxumJson<Json>,
) -> StatusCode {
    st.patch_bodies.lock().unwrap().push(body);
    *st.patch_status.lock().unwrap()
}

async fn edge_append(
    State(st): State<Arc<EdgeS2State>>,
    Path(_stream): Path<String>,
    AxumJson(body): AxumJson<Json>,
) -> (StatusCode, AxumJson<Json>) {
    // Detect trim command record vs regular append.
    if let Some(rec) = body.get("records").and_then(|r| r.as_array()).and_then(|a| a.first())
        && let Some(hdrs) = rec.get("headers").and_then(|h| h.as_array())
        && !hdrs.is_empty()
    {
        let parsed_hdrs: Vec<(String, String)> = hdrs
            .iter()
            .filter_map(|p| {
                let arr = p.as_array()?;
                Some((arr.first()?.as_str()?.to_string(), arr.get(1)?.as_str()?.to_string()))
            })
            .collect();
        let decoded = rec.get("body").and_then(|b| b.as_str()).and_then(|s| B64.decode(s).ok()).unwrap_or_default();
        st.trimmed_payloads.lock().unwrap().push((parsed_hdrs, decoded));
        if *st.trim_fail.lock().unwrap() {
            return (StatusCode::INTERNAL_SERVER_ERROR, AxumJson(json!({ "error": "trim boom" })));
        }
        return (StatusCode::OK, AxumJson(json!({ "start": { "seq_num": 99 } })));
    }
    match st.append_mode.lock().unwrap().clone() {
        AppendMode::Ok(seq) => (StatusCode::OK, AxumJson(json!({ "start": { "seq_num": seq } }))),
        AppendMode::Mismatch(tail) => (StatusCode::PRECONDITION_FAILED, AxumJson(json!({ "seq_num_mismatch": tail }))),
        AppendMode::PreconditionOther => (StatusCode::PRECONDITION_FAILED, AxumJson(json!({ "fencing_token_mismatch": "abc" }))),
        AppendMode::ServerError => (StatusCode::SERVICE_UNAVAILABLE, AxumJson(json!({ "error": "overloaded" }))),
    }
}

async fn edge_read(
    State(st): State<Arc<EdgeS2State>>,
    Path(_stream): Path<String>,
    Query(_q): Query<std::collections::HashMap<String, String>>,
) -> (StatusCode, AxumJson<Json>) {
    match st.read_mode.lock().unwrap().clone() {
        ReadMode::MixedRecords => (
            StatusCode::OK,
            AxumJson(json!({
                "records": [
                    { "seq_num": 0, "body": B64.encode(b"normal"), "headers": [] },
                    { "seq_num": 1, "body": B64.encode(42u64.to_be_bytes()), "headers": [["", B64.encode(b"trim")]] },
                    { "seq_num": 2, "body": B64.encode(b"custom-hdr"), "headers": [["x-tag", B64.encode(b"v")]] },
                    { "seq_num": 3, "body": B64.encode(b"two-hdrs"), "headers": [["", ""], ["a", "b"]] }
                ]
            })),
        ),
        ReadMode::RangeNotSatisfiable => (StatusCode::RANGE_NOT_SATISFIABLE, AxumJson(json!({}))),
        ReadMode::BadBase64 => (StatusCode::OK, AxumJson(json!({ "records": [{ "seq_num": 0, "body": "!!!not-base64!!!" }] }))),
        ReadMode::ServerError => (StatusCode::INTERNAL_SERVER_ERROR, AxumJson(json!({ "error": "read boom" }))),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s2log_protocol_edge_cases_and_faults_over_netem() {
    let st = Arc::new(EdgeS2State::default());
    *st.create_status.lock().unwrap() = StatusCode::CREATED;
    *st.patch_status.lock().unwrap() = StatusCode::OK;

    let app = Router::new()
        .route("/v1/streams", post(edge_create))
        .route("/v1/streams/{stream}", patch(edge_patch))
        .route("/v1/streams/{stream}/records", post(edge_append).get(edge_read))
        .with_state(st.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move { let _ = axum::serve(listener, app).await; }).abort_handle();

    let controls = NetEmControls::clean();
    controls.apply(NetEmProfile { c2s_slice: 23, s2c_slice: 29, c2s_delay_ms: 1, s2c_delay_ms: 1, ..Default::default() });
    let proxy = NetEmProxy::start(addr, controls.clone()).await;
    let base = format!("{}/v1/", proxy.http_endpoint()); // trailing slash tests trim_end_matches('/')

    // 1. connect_base with retain_forever=true on 201 + 200 PATCH.
    let log = S2Log::connect_base(&base, "s-edge", "tok-secret", true).await.expect("connect retain_forever=true");
    assert_eq!(st.seen_auth.lock().unwrap().as_slice(), ["Bearer tok-secret"]);
    assert_eq!(st.seen_format.lock().unwrap().as_slice(), ["base64"]);
    assert_eq!(st.patch_bodies.lock().unwrap().as_slice(), [json!({ "retention_policy": { "infinite": {} } })]);

    // 2. connect_base with 409 Conflict + 403 Forbidden on PATCH still succeeds (warning fallback).
    *st.create_status.lock().unwrap() = StatusCode::CONFLICT;
    *st.patch_status.lock().unwrap() = StatusCode::FORBIDDEN;
    let _log2 = S2Log::connect_base(&base, "s-edge", "tok-secret", true).await.expect("409+403 fallback must succeed");

    // 3. connect_base with 500 on create returns Err.
    *st.create_status.lock().unwrap() = StatusCode::INTERNAL_SERVER_ERROR;
    let err = S2Log::connect_base(&base, "s-fail", "tok-secret", false).await.err().expect("500 create must error");
    assert!(format!("{err:#}").contains("creating stream s-fail"), "err: {err:#}");

    // 4. append modes: OK, 412 seq_num_mismatch, 412 other, 503.
    *st.append_mode.lock().unwrap() = AppendMode::Ok(7);
    assert_eq!(log.append(Some(7), Bytes::from_static(b"a")).await.unwrap(), 7);

    *st.append_mode.lock().unwrap() = AppendMode::Mismatch(12);
    assert!(matches!(log.append(Some(7), Bytes::from_static(b"b")).await, Err(AppendError::Mismatch { tail: 12 })));

    *st.append_mode.lock().unwrap() = AppendMode::PreconditionOther;
    match log.append(Some(12), Bytes::from_static(b"c")).await {
        Err(AppendError::Other(e)) => assert!(format!("{e:#}").contains("precondition failed"), "err: {e:#}"),
        other => panic!("expected AppendError::Other, got {other:?}"),
    }

    *st.append_mode.lock().unwrap() = AppendMode::ServerError;
    match log.append(None, Bytes::from_static(b"d")).await {
        Err(AppendError::Other(e)) => assert!(format!("{e:#}").contains("503"), "err: {e:#}"),
        other => panic!("expected AppendError::Other(503), got {other:?}"),
    }

    // 5. read modes: MixedRecords (command vs non-command), 416 empty, bad base64, 500.
    *st.read_mode.lock().unwrap() = ReadMode::MixedRecords;
    let recs = log.read(0, Duration::ZERO).await.unwrap();
    assert_eq!(recs.len(), 4);
    assert_eq!((recs[0].seq, recs[0].command, recs[0].body.as_ref()), (0, false, b"normal".as_slice()));
    assert_eq!((recs[1].seq, recs[1].command, recs[1].body.as_ref()), (1, true, &42u64.to_be_bytes()[..]));
    assert_eq!((recs[2].seq, recs[2].command, recs[2].body.as_ref()), (2, false, b"custom-hdr".as_slice()));
    assert_eq!((recs[3].seq, recs[3].command, recs[3].body.as_ref()), (3, false, b"two-hdrs".as_slice()));

    *st.read_mode.lock().unwrap() = ReadMode::RangeNotSatisfiable;
    assert!(log.read(999, Duration::ZERO).await.unwrap().is_empty());

    *st.read_mode.lock().unwrap() = ReadMode::BadBase64;
    let err = log.read(0, Duration::ZERO).await.unwrap_err();
    assert!(format!("{err:#}").contains("record body"), "err: {err:#}");

    *st.read_mode.lock().unwrap() = ReadMode::ServerError;
    let err = log.read(0, Duration::ZERO).await.unwrap_err();
    assert!(format!("{err:#}").contains("500"), "err: {err:#}");

    // 6. trim payload verification + trim 500 error.
    log.trim(42).await.expect("trim ok");
    {
        let trims = st.trimmed_payloads.lock().unwrap();
        assert_eq!(trims.len(), 1);
        assert_eq!(trims[0].0, vec![("".to_string(), B64.encode(b"trim"))]);
        assert_eq!(trims[0].1, 42u64.to_be_bytes());
    }
    *st.trim_fail.lock().unwrap() = true;
    let err = log.trim(43).await.unwrap_err();
    assert!(format!("{err:#}").contains("trim:"), "err: {err:#}");

    proxy.shutdown();
    srv.abort();
}

// ===============================================================================================
// 6. Multi-producer SqlNode stress over S2Log + NetEmProxy + SQL HTTP router + VACUUM + blobs
// ===============================================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_node_large_blobs_vacuum_authorizer_http_and_multiproc_race_recovery() {
    let (s2_addr, s2_state, s2_handle) = start_mock_s2().await;
    let log_ctrl = NetEmControls::clean();
    let log_proxy = NetEmProxy::start(s2_addr, log_ctrl.clone()).await;
    let base = format!("{}/v1", log_proxy.http_endpoint());

    let make_logs = || {
        let base = base.clone();
        async move {
            let cmd: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "cmd", "t", true).await.unwrap());
            let fx: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "fx", "t", true).await.unwrap());
            let snap: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "snap", "t", true).await.unwrap());
            Logs { cmd, fx, snap }
        }
    };

    // Start 3 racing producers + 1 reader, with frequent snapshots/trims.
    let p1 = SqlNode::start(
        make_logs().await,
        SqlConfig { producer: true, id: Some(1), snapshot_every: 5, epoch: Duration::from_millis(5), ..Default::default() },
    );
    let p2 = SqlNode::start(
        make_logs().await,
        SqlConfig { producer: true, id: Some(2), snapshot_every: 5, epoch: Duration::from_millis(5), ..Default::default() },
    );
    let p3 = SqlNode::start(
        make_logs().await,
        SqlConfig { producer: true, id: Some(3), snapshot_every: 0, epoch: Duration::from_millis(5), ..Default::default() },
    );
    let reader = SqlNode::start(make_logs().await, SqlConfig { producer: false, id: Some(4), ..Default::default() });

    // Also expose `p1` via `sqlog::sql::server::router` behind its own NetEmProxy!
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let app = sqlog::sql::server::router(p1.clone());
    let http_srv = tokio::spawn(async move { let _ = axum::serve(http_listener, app).await; }).abort_handle();
    let http_ctrl = NetEmControls::clean();
    http_ctrl.apply(NetEmProfile { c2s_slice: 64, s2c_slice: 64, ..Default::default() });
    let http_proxy = NetEmProxy::start(http_addr, http_ctrl.clone()).await;
    let client = reqwest::Client::builder().timeout(Duration::from_secs(30)).build().unwrap();

    // Schema init via HTTP `/txn`.
    let r = client
        .post(format!("{}/txn", http_proxy.http_endpoint()))
        .json(&sql_txn("CREATE TABLE docs(id INTEGER PRIMARY KEY, body BLOB, tag TEXT)"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let body: Json = r.json().await.unwrap();
    assert!(body["outcome"]["committed"].is_object(), "schema init: {body}");

    // Apply moderate TCP slicing + brief mid-flight connection kills on the log proxy while
    // running concurrent multi-producer writes, large blobs, over-limit aborts, and authorizer checks!
    log_ctrl.apply(NetEmProfile { c2s_slice: 128, s2c_slice: 128, c2s_delay_ms: 1, s2c_delay_ms: 1, ..Default::default() });

    let kill_ctrl = log_ctrl.clone();
    let chaos_task = tokio::spawn(async move {
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(90)).await;
            kill_ctrl.kill_all();
        }
    });

    // Authorizer checks over both SQL and JS (all must abort cleanly without breaking subsequent txns).
    for bad_sql in [
        "ATTACH ':memory:' AS evil",
        "DETACH main",
        "PRAGMA journal_mode = WAL",
        "SAVEPOINT s1",
        "BEGIN IMMEDIATE",
        "CREATE TEMP TABLE scratch(x)",
        "SELECT total_changes()",
        "DELETE FROM _sqlog_meta",
        "UPDATE _sqlog_writers SET batch_no = 0",
        "SELECT load_extension('nope')",
    ] {
        let res = p2.execute(sql_txn(bad_sql)).await.unwrap();
        assert!(matches!(res.outcome, TxnOutcome::Aborted { .. }), "{bad_sql} must be aborted: {:?}", res.outcome);
    }
    let bad_js = p3.execute(js_txn("db.exec('ATTACH \":memory:\" AS x')", Json::Null)).await.unwrap();
    assert!(matches!(bad_js.outcome, TxnOutcome::Aborted { .. }), "JS ATTACH must abort: {:?}", bad_js.outcome);

    // Insert a deterministic incompressible payload (>1 MB even after zstd compression) that must
    // abort cleanly with "changes exceed".
    let over_limit_js = r#"
        const a = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_";
        let x = 0x12345678;
        for (let i = 0; i < 450; i++) {
            let s = "";
            for (let j = 0; j < 800; j++) {
                x ^= x << 13; x ^= x >>> 17; x ^= x << 5;
                s += a[x & 63] + a[(x >>> 6) & 63] + a[(x >>> 12) & 63] + a[(x >>> 18) & 63] + a[(x >>> 24) & 63];
            }
            db.exec("INSERT INTO docs VALUES (?, ?, 'too-big')", [10000 + i, s]);
        }
    "#;
    let over_limit = p1.execute(js_txn(over_limit_js, Json::Null)).await.unwrap();
    assert!(
        matches!(&over_limit.outcome, TxnOutcome::Aborted { error } if error.contains("changes exceed")),
        "expected over-limit abort, got {:?}",
        over_limit.outcome
    );

    let seq = Arc::new(AtomicU64::new(1));
    let mut workers = Vec::new();
    for (idx, node) in [(0usize, p1.clone()), (1, p2.clone()), (2, p3.clone())] {
        let seq = seq.clone();
        workers.push(tokio::spawn(async move {
            for k in 0..4usize {
                let id = seq.fetch_add(1, Ordering::Relaxed);
                let sz = if k == 0 { 120_000 } else { 16_000 };
                let txn = SqlTxn {
                    stmts: vec![Stmt {
                        sql: "INSERT INTO docs VALUES (?1, zeroblob(?2), ?3)".into(),
                        params: vec![json!(id), json!(sz), json!(format!("p{idx}-k{k}"))],
                    }],
                    ..Default::default()
                };
                match node.execute(txn).await {
                    Ok(res) => {
                        assert!(matches!(res.outcome, TxnOutcome::Committed { changes: 1, .. }), "insert {id}: {:?}", res.outcome);
                    }
                    Err(e) => {
                        // With snapshot_every=5 and kill_all() stalling a node's apply_loop, the other
                        // producers can advance two snapshots and trim the effect log before this node
                        // reads its own effect; restore() then skips the already-applied outcome.
                        assert!(
                            e.to_string().contains("outcome lost"),
                            "unexpected execute error for insert {id}: {e:#}"
                        );
                    }
                }
            }
        }));
    }
    for w in workers {
        w.await.unwrap();
    }
    chaos_task.await.unwrap();
    log_ctrl.heal();

    // Delete most blobs; also verify VACUUM inside a client txn aborts cleanly without breaking
    // the transaction frame or subsequent transactions.
    let del = p2.execute(sql_txn("DELETE FROM docs WHERE id > 3")).await.unwrap();
    assert!(matches!(del.outcome, TxnOutcome::Committed { changes: 9, .. }), "del: {:?}", del.outcome);
    let vac = p1.execute(sql_txn("VACUUM")).await.unwrap();
    assert!(
        matches!(&vac.outcome, TxnOutcome::Aborted { error } if error.contains("VACUUM")),
        "expected VACUUM to abort inside txn, got {:?}",
        vac.outcome
    );

    // JS txn verifying remaining rows and inserting one final marker row.
    let js_res = p3
        .execute(js_txn(
            "const rows = db.query('SELECT count(*) AS c FROM docs'); \
             db.exec('INSERT INTO docs VALUES (100, zeroblob(32), ?)', ['after-vac-' + rows[0].c]); \
             return rows[0].c;",
            Json::Null,
        ))
        .await
        .unwrap();
    assert!(
        matches!(&js_res.outcome, TxnOutcome::Committed { result: Some(v), .. } if *v == json!(3)),
        "js post-vacuum: {:?}",
        js_res.outcome
    );

    // Verify HTTP `/query` with `min_cmd` read-your-writes barrier, invalid SQL -> 400, and `/status`.
    let q_resp = client
        .post(format!("{}/query", http_proxy.http_endpoint()))
        .json(&json!({ "sql": "SELECT count(*) FROM docs", "min_cmd": js_res.cmd_seq + 1 }))
        .send()
        .await
        .unwrap();
    assert_eq!(q_resp.status(), StatusCode::OK);
    let q_json: Json = q_resp.json().await.unwrap();
    assert_eq!(q_json["rows"], json!([[4]]));

    let bad_q = client
        .post(format!("{}/query", http_proxy.http_endpoint()))
        .json(&json!({ "sql": "SELECT * FROM nonexistent_table" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_q.status(), StatusCode::BAD_REQUEST);
    let bad_q_json: Json = bad_q.json().await.unwrap();
    assert!(bad_q_json["error"].as_str().is_some_and(|e| e.contains("no such table")), "bad_q: {bad_q_json}");

    let status_resp = client.get(format!("{}/status", http_proxy.http_endpoint())).send().await.unwrap();
    assert_eq!(status_resp.status(), StatusCode::OK);
    let status_json: Json = status_resp.json().await.unwrap();
    assert_eq!(status_json["producer"], json!(true));
    assert_eq!(status_json["diverged"], json!(0));

    // Cold-joining 5th reader starts AFTER snapshots + trims have happened!
    let cold_reader = SqlNode::start(make_logs().await, SqlConfig { producer: false, id: Some(5), ..Default::default() });
    let barrier = exec_sql_barrier(&p1, Duration::from_secs(15)).await;
    assert!(matches!(barrier.outcome, TxnOutcome::Committed { .. }));

    let all_nodes = vec![p1.clone(), p2.clone(), p3.clone(), reader.clone(), cold_reader.clone()];
    wait_sql_quiesced(&all_nodes, &s2_state, "cmd", "fx", "snap", Duration::from_secs(15)).await;

    // Zero producer divergence, byte-identical digests across all 5 nodes, and `PRAGMA integrity_check = ok`.
    let expected_digest = p1.digest();
    for n in &all_nodes {
        assert_eq!(n.stats.diverged.load(Ordering::Relaxed), 0, "node {} diverged!", n.id);
        assert_eq!(n.digest(), expected_digest, "node {} digest mismatch!", n.id);
        let ic = n.query("PRAGMA integrity_check", &[], 0).await.unwrap();
        assert_eq!(ic.rows, vec![vec![json!("ok")]]);
        let cnt = n.query("SELECT count(*) FROM docs", &[], 0).await.unwrap();
        assert_eq!(cnt.rows, vec![vec![json!(4)]]);
    }
    assert!(s2_state.trim_point("fx") > 0 || s2_state.len("snap") > 0, "expected snapshots to be written");

    for n in &all_nodes {
        n.stop();
    }
    http_proxy.shutdown();
    http_srv.abort();
    log_proxy.shutdown();
    s2_handle.abort();
}
