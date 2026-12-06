//! Wave 20 deep test suite:
//! 1. Multi-node SQL HTTP server (`POST /txn`, `POST /query` with `min_cmd`, `GET /status`) over NetEm → MockS2
//! 2. Multi-node KV HTTP server (`POST /txn`, `GET /get/{key}`, `GET /scan`, `GET /status`) over NetEm → MockS2
//! 3. `S3Client` IPv6 (`http://[::1]:port`) concurrent CAS race + >1000-key pagination against `s3mem`
//! 4. Advanced SQLite features (`STRICT`, `WITHOUT ROWID`, `FTS5`, `JSON`, window fns, generated cols,
//!    `ALTER TABLE`, `VACUUM`) determinism across racing producers + snapshot-trim-restore
//! 5. `sql::bench::run` writerless (`writers = 0`) multi-producer JS mode with snapshots
//! 6. Hegel property test for Elle `checker::check` on generated valid histories + injected anomalies
//! 7. 20 fresh hostile deterministic simulator seeds (`700..720`) + trace determinism check

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use serde_json::{Value as Json, json};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};

use sqlog::log::{Log, MemLog};
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::s3log::{PutError, Store, s3_lean};
use sqlog::s3mem;
use sqlog::server as kv_server;
use sqlog::sim::checker::{Mop, Op, Order, Status, check};
use sqlog::sim::log::Bug;
use sqlog::sim::run::{Options as SimOptions, run_seed};
use sqlog::sql::bench::{SqlBenchConfig, run as run_sql_bench};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use sqlog::sql::server as sql_server;

use common::{NetEmControls, NetEmProfile, NetEmProxy, start_mock_s2};

fn stmt_txn(sql: &str, params: Vec<Json>) -> SqlTxn {
    SqlTxn { stmts: vec![Stmt { sql: sql.into(), params }], ..Default::default() }
}

// ============================================================================
// 1. Multi-node SQL HTTP cluster under NetEm → MockS2
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_http_cluster_read_your_writes_sandbox_and_status_under_netem() {
    let (s2_addr, _s2_state, s2_abort) = start_mock_s2().await;
    let controls = NetEmControls::clean();
    let proxy = NetEmProxy::start(s2_addr, controls.clone()).await;
    let base = format!("http://{}/v1", proxy.addr);

    let connect_logs = || {
        let base = base.clone();
        async move {
            let cmd: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "http-sql-cmd", "tok", true).await.unwrap());
            let fx: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "http-sql-fx", "tok", true).await.unwrap());
            let snap: Arc<dyn Log> = Arc::new(S2Log::connect_base(&base, "http-sql-snap", "tok", true).await.unwrap());
            Logs { cmd, fx, snap }
        }
    };

    let producer = SqlNode::start(
        connect_logs().await,
        SqlConfig { producer: true, snapshot_every: 5, epoch: Duration::from_millis(5), ..Default::default() },
    );
    let reader = SqlNode::start(connect_logs().await, SqlConfig { producer: false, ..Default::default() });

    let l_prod = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let prod_url = format!("http://{}", l_prod.local_addr().unwrap());
    let prod_srv = tokio::spawn({
        let n = producer.clone();
        async move {
            let _ = axum::serve(l_prod, sql_server::router(n)).await;
        }
    })
    .abort_handle();

    let l_read = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let read_url = format!("http://{}", l_read.local_addr().unwrap());
    let read_srv = tokio::spawn({
        let n = reader.clone();
        async move {
            let _ = axum::serve(l_read, sql_server::router(n)).await;
        }
    })
    .abort_handle();

    let http = reqwest::Client::builder().timeout(Duration::from_secs(15)).build().unwrap();

    // Schema setup via POST /txn on producer.
    let resp: Json = http
        .post(format!("{prod_url}/txn"))
        .json(&json!({
            "stmts": [{ "sql": "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT NOT NULL)", "params": [] }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(resp["outcome"]["committed"].is_object(), "unexpected setup resp: {resp}");

    controls.apply(NetEmProfile {
        c2s_delay_ms: 3,
        s2c_delay_ms: 3,
        c2s_slice: 4096,
        s2c_slice: 4096,
        ..Default::default()
    });

    // 16 sequential + mixed SQL/JS writes to producer, each immediately verified via read-your-writes
    // `POST /query` with `min_cmd = cmd_seq + 1` on the separate reader node!
    for i in 1..=16i64 {
        if i == 8 {
            controls.kill_all();
        }
        let payload = if i % 3 == 0 {
            json!({
                "js": "db.exec('INSERT INTO notes VALUES (?1, ?2)', [args.id, args.body]); return args.id * 10;",
                "args": { "id": i, "body": format!("js-note-{i}") }
            })
        } else {
            json!({
                "stmts": [{ "sql": "INSERT INTO notes VALUES (?1, ?2)", "params": [i, format!("sql-note-{i}")] }]
            })
        };
        let r = http.post(format!("{prod_url}/txn")).json(&payload).send().await.unwrap();
        assert_eq!(r.status(), 200);
        let body: Json = r.json().await.unwrap();
        assert!(body["outcome"]["committed"].is_object(), "write {i} failed: {body}");
        let cmd_seq = body["cmd_seq"].as_u64().unwrap();

        let q = http
            .post(format!("{read_url}/query"))
            .json(&json!({
                "sql": "SELECT body FROM notes WHERE id = ?1",
                "params": [i],
                "min_cmd": cmd_seq + 1
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(q.status(), 200);
        let qbody: Json = q.json().await.unwrap();
        let want = if i % 3 == 0 { format!("js-note-{i}") } else { format!("sql-note-{i}") };
        assert_eq!(qbody["rows"], json!([[want]]), "read-your-writes failed at i={i}");
    }

    // Verify POST /query rejects writes and sandbox-escape attempts with 400.
    for bad_sql in [
        "INSERT INTO notes VALUES (999, 'bad')",
        "ATTACH DATABASE '/tmp/should_not_exist.db' AS x",
        "VACUUM INTO '/tmp/should_not_exist.db'",
    ] {
        let r = http
            .post(format!("{read_url}/query"))
            .json(&json!({ "sql": bad_sql, "params": [], "min_cmd": 0 }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 400, "expected 400 for query `{bad_sql}`");
    }

    // Wait for snapshots/fx to align and check /status on both nodes.
    controls.heal();
    while producer.is_snapshotting() {
        sleep(Duration::from_millis(10)).await;
    }
    let hi = producer.progress().fx_next.max(reader.progress().fx_next);
    timeout(Duration::from_secs(10), producer.wait_fx(hi)).await.unwrap();
    timeout(Duration::from_secs(10), reader.wait_fx(hi)).await.unwrap();

    let s_prod: Json = http.get(format!("{prod_url}/status")).send().await.unwrap().json().await.unwrap();
    let s_read: Json = http.get(format!("{read_url}/status")).send().await.unwrap().json().await.unwrap();
    assert_eq!(s_prod["producer"], json!(true));
    assert_eq!(s_read["producer"], json!(false));
    assert_eq!(s_prod["digest"], s_read["digest"]);
    assert_eq!(s_prod["diverged"], json!(0));
    assert_eq!(s_read["diverged"], json!(0));

    prod_srv.abort();
    read_srv.abort();
    producer.stop();
    reader.stop();
    drop(proxy);
    s2_abort.abort();
}

// ============================================================================
// 2. Multi-node KV HTTP cluster under NetEm → MockS2
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_http_cluster_scan_min_seq_aborts_and_status_under_netem() {
    let (s2_addr, _s2_state, s2_abort) = start_mock_s2().await;
    let controls = NetEmControls::clean();
    controls.apply(NetEmProfile {
        c2s_delay_ms: 2,
        s2c_delay_ms: 2,
        c2s_slice: 2048,
        s2c_slice: 2048,
        ..Default::default()
    });
    let proxy = NetEmProxy::start(s2_addr, controls.clone()).await;
    let base = format!("http://{}/v1", proxy.addr);

    let cfg = NodeConfig {
        epoch: Duration::from_millis(5),
        max_batch_bytes: 64 * 1024,
        append: AppendMode::Conditional,
    };
    let n1 = Node::start(Arc::new(S2Log::connect_base(&base, "http-kv", "tok", false).await.unwrap()), cfg.clone());
    let n2 = Node::start(Arc::new(S2Log::connect_base(&base, "http-kv", "tok", false).await.unwrap()), cfg);

    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let u1 = format!("http://{}", l1.local_addr().unwrap());
    let h1 = tokio::spawn({
        let n = n1.clone();
        async move {
            let _ = axum::serve(l1, kv_server::router(n)).await;
        }
    })
    .abort_handle();

    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let u2 = format!("http://{}", l2.local_addr().unwrap());
    let h2 = tokio::spawn({
        let n = n2.clone();
        async move {
            let _ = axum::serve(l2, kv_server::router(n)).await;
        }
    })
    .abort_handle();

    let http = reqwest::Client::builder().timeout(Duration::from_secs(15)).build().unwrap();

    // Seed accounts & text keys across both nodes.
    let mut last_seq = 0u64;
    for (i, body) in [
        json!({ "op": "put", "key": "acct:a", "value": 100 }),
        json!({ "op": "put", "key": "acct:b", "value": 50 }),
        json!({ "op": "put", "key": "acct:c", "value": 25 }),
        json!({ "op": "put", "key": "meta:note", "value": "hello" }),
        json!({ "op": "incr", "key": "acct:a", "by": 20 }),
        json!({ "op": "transfer", "from": "acct:a", "to": "acct:b", "amount": 40 }),
        json!({ "op": "delete", "key": "acct:c" }),
    ]
    .into_iter()
    .enumerate()
    {
        let target = if i % 2 == 0 { &u1 } else { &u2 };
        let r: Json = http.post(format!("{target}/txn")).json(&body).send().await.unwrap().json().await.unwrap();
        assert_eq!(r["outcome"], json!("committed"), "op {i} failed: {r}");
        last_seq = r["seq"].as_u64().unwrap();
    }

    // Aborted transactions (insufficient funds, negative amount, incr on text, overflow) return 200 with aborted outcome.
    for bad in [
        json!({ "op": "transfer", "from": "acct:b", "to": "acct:a", "amount": 9999 }),
        json!({ "op": "transfer", "from": "acct:a", "to": "acct:b", "amount": -5 }),
        json!({ "op": "incr", "key": "meta:note", "by": 1 }),
        json!({ "op": "incr", "key": "acct:a", "by": i64::MAX }),
    ] {
        let r = http.post(format!("{u1}/txn")).json(&bad).send().await.unwrap();
        assert_eq!(r.status(), 200);
        let j: Json = r.json().await.unwrap();
        assert!(j["outcome"]["aborted"].is_string(), "expected abort for {bad}, got {j}");
        last_seq = j["seq"].as_u64().unwrap();
    }

    // Read-your-writes on node 2 using min_seq = last_seq + 1.
    let min_seq = last_seq + 1;
    let ga: Json = http.get(format!("{u2}/get/acct:a?min_seq={min_seq}")).send().await.unwrap().json().await.unwrap();
    assert_eq!(ga["value"], json!(80));
    let gb: Json = http.get(format!("{u2}/get/acct:b?min_seq={min_seq}")).send().await.unwrap().json().await.unwrap();
    assert_eq!(gb["value"], json!(90));
    let gc: Json = http.get(format!("{u2}/get/acct:c?min_seq={min_seq}")).send().await.unwrap().json().await.unwrap();
    assert_eq!(gc["value"], Json::Null);

    // Prefix + limit scan via HTTP.
    let scan1: Json = http
        .get(format!("{u2}/scan?prefix=acct:&limit=1&min_seq={min_seq}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(scan1["items"], json!([["acct:a", 80]]));

    let scan_all: Json = http
        .get(format!("{u2}/scan?prefix=acct:&limit=10&min_seq={min_seq}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(scan_all["items"], json!([["acct:a", 80], ["acct:b", 90]]));

    // Both nodes report identical state_hash via /status.
    n1.wait_applied(min_seq).await;
    n2.wait_applied(min_seq).await;
    let s1: Json = http.get(format!("{u1}/status")).send().await.unwrap().json().await.unwrap();
    let s2: Json = http.get(format!("{u2}/status")).send().await.unwrap().json().await.unwrap();
    assert_eq!(s1["state_hash"], s2["state_hash"]);
    assert_eq!(s1["next_seq"], s2["next_seq"]);
    assert_eq!(s1["keys"], json!(3));

    h1.abort();
    h2.abort();
    n1.stop();
    n2.stop();
    drop(proxy);
    s2_abort.abort();
}

// ============================================================================
// 3. `S3Client` over IPv6 (`http://[::1]:port`) CAS race + >1000-key pagination
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3client_ipv6_cas_race_and_multipage_listing() {
    let Ok(listener) = TcpListener::bind("[::1]:0").await else {
        // Skip gracefully only if the host completely lacks IPv6 loopback.
        return;
    };
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = s3mem::serve(listener).await;
    })
    .abort_handle();

    let endpoint = format!("http://{addr}");
    assert!(endpoint.contains("[::1]:"), "expected bracketed IPv6 endpoint, got {endpoint}");
    let store: Arc<dyn Store> = s3_lean(&endpoint, "ipv6-bkt", "ak", "sk", "us-east-1").unwrap();

    // 1. Concurrent 16-way CAS increment race over IPv6 keep-alive pool.
    store.create("ctr", Bytes::from_static(b"0")).await.unwrap();
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let s = store.clone();
        tasks.push(tokio::spawn(async move {
            let mut done = 0;
            while done < 15 {
                let (body, etag) = s.get("ctr").await.unwrap().unwrap();
                let cur: u64 = std::str::from_utf8(&body).unwrap().parse().unwrap();
                match s.update("ctr", &etag, Bytes::from((cur + 1).to_string())).await {
                    Ok(_) => done += 1,
                    Err(PutError::Condition) => {}
                    Err(e) => panic!("unexpected CAS error over IPv6: {e}"),
                }
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let (final_val, _) = store.get("ctr").await.unwrap().unwrap();
    assert_eq!(std::str::from_utf8(&final_val).unwrap(), "240");

    // 2. Write 1,080 keys over IPv6 and verify multi-page ListObjectsV2 pagination + start-after.
    let mut want = Vec::with_capacity(1080);
    for i in 0..1080u32 {
        let k = format!("page/k{i:04}");
        want.push(k.clone());
    }
    let futs = want.iter().map(|k| {
        let s = store.clone();
        let k = k.clone();
        async move { s.create(&k, Bytes::from_static(b"v")).await.unwrap() }
    });
    futures::stream::iter(futs).buffer_unordered(32).collect::<Vec<_>>().await;

    let all: Vec<String> = store.list("page", "").try_collect().await.unwrap();
    assert_eq!(all, want);
    let tail: Vec<String> = store.list("page", "page/k1020").try_collect().await.unwrap();
    assert_eq!(tail, want[1021..]);

    srv.abort();
}

// ============================================================================
// 4. Advanced SQLite features determinism across racing producers + snapshots
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_advanced_sqlite_features_deterministic_across_racing_producers_and_snapshots() {
    let mem = || -> Arc<dyn Log> { Arc::new(MemLog::new(Duration::from_millis(2), 0.0)) };
    let logs = Logs { cmd: mem(), fx: mem(), snap: mem() };

    let p1 = SqlNode::start(
        logs.clone(),
        SqlConfig { producer: true, snapshot_every: 3, epoch: Duration::ZERO, ..Default::default() },
    );
    let p2 = SqlNode::start(
        logs.clone(),
        SqlConfig { producer: true, snapshot_every: 3, epoch: Duration::ZERO, ..Default::default() },
    );
    let reader = SqlNode::start(logs.clone(), SqlConfig { producer: false, ..Default::default() });

    let txns = vec![
        // STRICT table + GENERATED columns (STORED & VIRTUAL)
        stmt_txn(
            "CREATE TABLE products(
                id INTEGER PRIMARY KEY,
                price INT NOT NULL CHECK (price >= 0),
                qty INT NOT NULL CHECK (qty >= 0),
                total INT GENERATED ALWAYS AS (price * qty) STORED,
                label TEXT GENERATED ALWAYS AS ('#' || id) VIRTUAL,
                meta TEXT NOT NULL DEFAULT '{}'
            ) STRICT",
            vec![],
        ),
        // WITHOUT ROWID composite PK table
        stmt_txn("CREATE TABLE kv_wr(ns TEXT NOT NULL, k TEXT NOT NULL, v BLOB, PRIMARY KEY(ns, k)) WITHOUT ROWID", vec![]),
        // FTS5 full-text search virtual table
        stmt_txn("CREATE VIRTUAL TABLE docs_fts USING fts5(title, body)", vec![]),
        // Populate products with JSON metadata & UPSERT
        SqlTxn {
            stmts: vec![
                Stmt { sql: "INSERT INTO products(id, price, qty, meta) VALUES (1, 100, 3, '{\"tag\":\"alpha\",\"score\":10}')".into(), params: vec![] },
                Stmt { sql: "INSERT INTO products(id, price, qty, meta) VALUES (2, 250, 2, '{\"tag\":\"beta\",\"score\":20}')".into(), params: vec![] },
                Stmt {
                    sql: "INSERT INTO products(id, price, qty, meta) VALUES (1, 120, 4, '{\"tag\":\"alpha\",\"score\":15}') \
                          ON CONFLICT(id) DO UPDATE SET price = excluded.price, qty = excluded.qty, meta = json_set(products.meta, '$.score', 99)"
                        .into(),
                    params: vec![],
                },
            ],
            ..Default::default()
        },
        // ALTER TABLE ... ADD COLUMN on a STRICT table with CHECK constraint (triggers PRAGMA quick_check internally!)
        stmt_txn("ALTER TABLE products ADD COLUMN active INT NOT NULL DEFAULT 1 CHECK (active IN (0, 1))", vec![]),
        // Partial index on JSON expression
        stmt_txn("CREATE INDEX idx_active_products ON products(price) WHERE active = 1", vec![]),
        // WITHOUT ROWID inserts & updates
        SqlTxn {
            stmts: vec![
                Stmt { sql: "INSERT INTO kv_wr VALUES ('a', 'k1', X'010203'), ('a', 'k2', X'ff'), ('b', 'k1', X'00')".into(), params: vec![] },
                Stmt { sql: "UPDATE kv_wr SET v = X'aabb' WHERE ns = 'a' AND k = 'k2'".into(), params: vec![] },
            ],
            ..Default::default()
        },
        // FTS5 inserts, update, delete (triggers PRAGMA data_version internally!)
        SqlTxn {
            stmts: vec![
                Stmt { sql: "INSERT INTO docs_fts(title, body) VALUES ('sqlog', 'deterministic sqlite on shared logs')".into(), params: vec![] },
                Stmt { sql: "INSERT INTO docs_fts(title, body) VALUES ('s3log', 'object storage consensus without servers')".into(), params: vec![] },
                Stmt { sql: "INSERT INTO docs_fts(title, body) VALUES ('temp', 'ephemeral row to delete')".into(), params: vec![] },
                Stmt { sql: "DELETE FROM docs_fts WHERE title = 'temp'".into(), params: vec![] },
            ],
            ..Default::default()
        },
        // JS transaction combining FTS5 MATCH + window functions + JSON extract + recursive CTE
        SqlTxn {
            js: Some(
                "const hits = db.query(\"SELECT title FROM docs_fts WHERE docs_fts MATCH 'sqlite OR consensus' ORDER BY title\"); \
                 const win = db.query(\"SELECT id, total, label, json_extract(meta, '$.score') AS sc, \
                   SUM(total) OVER (ORDER BY id) AS running FROM products ORDER BY id\"); \
                 const cte = db.query(\"WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM s WHERE n < 5) SELECT sum(n) AS s FROM s\"); \
                 db.exec(\"UPDATE products SET meta = json_set(meta, '$.hits', ?1) WHERE id = 1\", [hits.length]); \
                 return { hits, win, cte: cte[0].s };"
                    .into(),
            ),
            ..Default::default()
        },
        // Insert & delete bloat, then FTS5 optimize + REINDEX + ANALYZE across snapshots.
        SqlTxn {
            stmts: vec![
                Stmt {
                    sql: "WITH RECURSIVE c(x) AS (SELECT 100 UNION ALL SELECT x + 1 FROM c WHERE x < 300) \
                          INSERT INTO products(id, price, qty, meta) SELECT x, x, 1, printf('%0200d', x) FROM c"
                        .into(),
                    params: vec![],
                },
                Stmt { sql: "DELETE FROM products WHERE id >= 100".into(), params: vec![] },
            ],
            ..Default::default()
        },
        SqlTxn {
            stmts: vec![
                Stmt { sql: "INSERT INTO docs_fts(docs_fts) VALUES ('optimize')".into(), params: vec![] },
                Stmt { sql: "REINDEX".into(), params: vec![] },
                Stmt { sql: "ANALYZE products".into(), params: vec![] },
            ],
            ..Default::default()
        },
    ];

    let mut js_result = None;
    for (idx, t) in txns.into_iter().enumerate() {
        let node = if idx % 2 == 0 { &p1 } else { &p2 };
        let res = node.execute(t).await.unwrap();
        match res.outcome {
            TxnOutcome::Committed { result, .. } => {
                if result.is_some() {
                    js_result = result;
                }
            }
            TxnOutcome::Aborted { error } => panic!("advanced sqlite txn {idx} aborted: {error}"),
        }
    }

    // VACUUM runs inside the record's transaction and must abort cleanly without diverging producers.
    let vac = p1.execute(stmt_txn("VACUUM", vec![])).await.unwrap();
    assert!(matches!(vac.outcome, TxnOutcome::Aborted { .. }), "expected VACUUM to abort inside txn, got {:?}", vac.outcome);

    assert_eq!(
        js_result,
        Some(json!({
            "hits": [{ "title": "s3log" }, { "title": "sqlog" }],
            "win": [
                { "id": 1, "total": 480, "label": "#1", "sc": 99, "running": 480 },
                { "id": 2, "total": 500, "label": "#2", "sc": 20, "running": 980 }
            ],
            "cte": 15
        }))
    );

    // Wait for snapshots to finish, then join a late reader from scratch.
    while p1.is_snapshotting() || p2.is_snapshotting() {
        sleep(Duration::from_millis(10)).await;
    }
    let final_cmd = p1.progress().cmd_next.max(p2.progress().cmd_next);
    let late = SqlNode::start(logs, SqlConfig { producer: false, ..Default::default() });
    for n in [&p1, &p2, &reader, &late] {
        timeout(Duration::from_secs(10), n.wait_cmd(final_cmd)).await.unwrap();
    }
    let hi_fx = [&p1, &p2, &reader, &late].iter().map(|n| n.progress().fx_next).max().unwrap();
    for n in [&p1, &p2, &reader, &late] {
        timeout(Duration::from_secs(10), n.wait_fx(hi_fx)).await.unwrap();
    }

    // Verify zero divergence, bit-identical pages, FTS5/STRICT/WITHOUT ROWID queries on late-joiner.
    let digest = p1.digest();
    for n in [&p1, &p2, &reader, &late] {
        assert_eq!(n.digest(), digest);
        let ic = n.query("PRAGMA integrity_check", &[], final_cmd).await.unwrap();
        assert_eq!(ic.rows, vec![vec![json!("ok")]]);
    }
    assert_eq!(p1.stats.diverged.load(Relaxed), 0);
    assert_eq!(p2.stats.diverged.load(Relaxed), 0);
    assert!(late.stats.restores.load(Relaxed) >= 1, "late node should have restored from snapshot");

    let fts_q = late.query("SELECT title FROM docs_fts WHERE docs_fts MATCH 'sqlite'", &[], final_cmd).await.unwrap();
    assert_eq!(fts_q.rows, vec![vec![json!("sqlog")]]);
    let wr_q = late.query("SELECT ns, k, v FROM kv_wr ORDER BY ns, k", &[], final_cmd).await.unwrap();
    assert_eq!(
        wr_q.rows,
        vec![
            vec![json!("a"), json!("k1"), json!("010203")],
            vec![json!("a"), json!("k2"), json!("aabb")],
            vec![json!("b"), json!("k1"), json!("00")],
        ]
    );

    p1.stop();
    p2.stop();
    reader.stop();
    late.stop();
}

// ============================================================================
// 5. `sql::bench::run` writerless (`writers = 0`) multi-producer JS mode + snapshots
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_bench_writerless_multi_producer_js_with_snapshots() {
    let shared = Logs {
        cmd: Arc::new(MemLog::new(Duration::from_millis(2), 0.0)),
        fx: Arc::new(MemLog::new(Duration::from_millis(2), 0.0)),
        snap: Arc::new(MemLog::new(Duration::from_millis(2), 0.0)),
    };
    let ok = run_sql_bench(
        async || Ok(shared.clone()),
        SqlBenchConfig {
            writers: 0,
            producers: 2,
            readers: 1,
            clients: 12,
            accounts: 40,
            duration: Duration::from_millis(600),
            js: true,
            node: SqlConfig {
                epoch: Duration::from_millis(2),
                snapshot_every: 5,
                ..Default::default()
            },
        },
    )
    .await
    .unwrap();
    assert!(ok, "writerless JS sql::bench should pass");
}

// ============================================================================
// 6. Hegel property test for Elle `checker::check` soundness & anomaly detection
// ============================================================================

#[test]
fn hegel_elle_checker_valid_serial_and_stale_histories_plus_injected_anomalies() {
    hegel::Hegel::new(|tc| {
        let n_keys = tc.draw(hegel::generators::integers::<u64>().min_value(2).max_value(5));
        let n_ops = tc.draw(hegel::generators::integers::<usize>().min_value(4).max_value(20));

        // Ground-truth state snapshots at each committed serial step (index 0 = empty initial DB).
        let mut snapshots: Vec<BTreeMap<u64, Vec<u64>>> = vec![BTreeMap::new()];
        let mut node_min_snap: BTreeMap<u64, usize> = BTreeMap::new();
        let mut client_min_snap: BTreeMap<u64, usize> = BTreeMap::new();
        let mut ops: Vec<Op> = Vec::new();
        let mut next_val = 1u64;
        let mut clock = 1u64;

        for _ in 0..n_ops {
            let client = tc.draw(hegel::generators::integers::<u64>().min_value(0).max_value(2));
            let node = tc.draw(hegel::generators::integers::<u64>().min_value(0).max_value(2));
            let kind = tc.draw(hegel::generators::integers::<u8>().min_value(0).max_value(5));
            let invoke = clock;
            clock += 1;

            match kind {
                // Committed read-write transaction (strict serializable)
                0..=2 => {
                    let mut cur = snapshots.last().unwrap().clone();
                    let n_mops = tc.draw(hegel::generators::integers::<usize>().min_value(1).max_value(3));
                    let mut mops = Vec::with_capacity(n_mops);
                    for _ in 0..n_mops {
                        let k = tc.draw(hegel::generators::integers::<u64>().min_value(0).max_value(n_keys - 1));
                        if tc.draw(hegel::generators::booleans()) {
                            let v = next_val;
                            next_val += 1;
                            cur.entry(k).or_default().push(v);
                            mops.push(Mop::Append { key: k, val: v });
                        } else {
                            let list = cur.get(&k).cloned().unwrap_or_default();
                            mops.push(Mop::Read { key: k, list: Some(list) });
                        }
                    }
                    snapshots.push(cur);
                    let snap_idx = snapshots.len() - 1;
                    node_min_snap.entry(node).and_modify(|m| *m = (*m).max(snap_idx)).or_insert(snap_idx);
                    client_min_snap.entry(client).and_modify(|m| *m = (*m).max(snap_idx)).or_insert(snap_idx);
                    let complete = clock;
                    clock += 1;
                    ops.push(Op {
                        client,
                        node,
                        txn: true,
                        order: Order::Strict,
                        invoke,
                        complete,
                        status: Status::Ok,
                        mops,
                    });
                }
                // Aborted transaction (must leave no effect)
                3 => {
                    let k = tc.draw(hegel::generators::integers::<u64>().min_value(0).max_value(n_keys - 1));
                    let v = next_val;
                    next_val += 1;
                    let complete = clock;
                    clock += 1;
                    ops.push(Op {
                        client,
                        node,
                        txn: true,
                        order: Order::Strict,
                        invoke,
                        complete,
                        status: Status::Aborted,
                        mops: vec![Mop::Append { key: k, val: v }],
                    });
                }
                // Unknown transaction (either fully applied or not applied at all)
                4 => {
                    let applied = tc.draw(hegel::generators::booleans());
                    let k = tc.draw(hegel::generators::integers::<u64>().min_value(0).max_value(n_keys - 1));
                    let v = next_val;
                    next_val += 1;
                    if applied {
                        let mut cur = snapshots.last().unwrap().clone();
                        cur.entry(k).or_default().push(v);
                        snapshots.push(cur);
                    }
                    let complete = clock;
                    clock += 1;
                    ops.push(Op {
                        client,
                        node,
                        txn: true,
                        order: Order::Strict,
                        invoke,
                        complete,
                        status: Status::Unknown,
                        mops: vec![Mop::Append { key: k, val: v }],
                    });
                }
                // Read-only query (Strict, Session, or Stale) respecting its minimum snapshot floor
                _ => {
                    let ord_choice = tc.draw(hegel::generators::integers::<u8>().min_value(0).max_value(2));
                    let latest = snapshots.len() - 1;
                    let n_floor = *node_min_snap.get(&node).unwrap_or(&0);
                    let c_floor = *client_min_snap.get(&client).unwrap_or(&0);
                    let (order, floor) = match ord_choice {
                        0 => (Order::Strict, latest),
                        1 => (Order::Session, n_floor.max(c_floor)),
                        _ => (Order::Stale, n_floor),
                    };
                    let snap_idx = tc.draw(hegel::generators::integers::<usize>().min_value(floor).max_value(latest));
                    node_min_snap.entry(node).and_modify(|m| *m = (*m).max(snap_idx)).or_insert(snap_idx);
                    let snap = &snapshots[snap_idx];
                    let mops: Vec<Mop> = (0..n_keys)
                        .map(|k| Mop::Read { key: k, list: Some(snap.get(&k).cloned().unwrap_or_default()) })
                        .collect();
                    let complete = clock;
                    clock += 1;
                    ops.push(Op {
                        client,
                        node,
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

        // Final strict full-DB read so every committed append is visible.
        let latest = snapshots.last().unwrap();
        let final_mops: Vec<Mop> = (0..n_keys)
            .map(|k| Mop::Read { key: k, list: Some(latest.get(&k).cloned().unwrap_or_default()) })
            .collect();
        ops.push(Op {
            client: 99,
            node: 99,
            txn: false,
            order: Order::Strict,
            invoke: clock,
            complete: clock + 1,
            status: Status::Ok,
            mops: final_mops,
        });

        let anomalies = check(&ops);
        assert!(anomalies.is_empty(), "valid generated history flagged anomalies: {anomalies:?}");

        // Inject a real anomaly (either G1a aborted read or lost-write) and confirm checker catches it.
        let mut broken = ops.clone();
        let inject_g1a = tc.draw(hegel::generators::booleans());
        let bad_val = next_val + 1000;
        if inject_g1a {
            broken.push(Op {
                client: 50,
                node: 50,
                txn: true,
                order: Order::Strict,
                invoke: clock + 2,
                complete: clock + 3,
                status: Status::Aborted,
                mops: vec![Mop::Append { key: 0, val: bad_val }],
            });
            let mut list = latest.get(&0).cloned().unwrap_or_default();
            list.push(bad_val);
            broken.push(Op {
                client: 51,
                node: 51,
                txn: false,
                order: Order::Strict,
                invoke: clock + 4,
                complete: clock + 5,
                status: Status::Ok,
                mops: vec![Mop::Read { key: 0, list: Some(list) }],
            });
            let found = check(&broken);
            assert!(found.iter().any(|a| a.kind == "G1a"), "expected G1a anomaly, got {found:?}");
        } else {
            // Lost write: committed append that never appears in any read.
            broken.push(Op {
                client: 50,
                node: 50,
                txn: true,
                order: Order::Strict,
                invoke: clock + 2,
                complete: clock + 3,
                status: Status::Ok,
                mops: vec![Mop::Append { key: 0, val: bad_val }],
            });
            let found = check(&broken);
            assert!(found.iter().any(|a| a.kind == "lost-write"), "expected lost-write anomaly, got {found:?}");
        }
    })
    .settings(hegel::Settings::new().test_cases(100))
    .run();
}

// ============================================================================
// 7. 20 fresh hostile deterministic simulator seeds (`700..720`) + determinism
// ============================================================================

#[test]
fn sim_seeds_700_to_719_hostile_20_seed_sweep() {
    let opts = SimOptions { secs: 20, bug: Bug::None, hostile: true };
    let mut seed_700_trace = None;
    for seed in 700..720 {
        let (report, _) = run_seed(seed, &opts);
        assert!(report.failures.is_empty(), "seed {seed} failed: {:?}", report.failures);
        assert!(report.committed > 0, "seed {seed} made no progress");
        if seed == 700 {
            seed_700_trace = Some(report.trace);
        }
    }
    let (repeat, _) = run_seed(700, &opts);
    assert!(repeat.failures.is_empty());
    assert_eq!(Some(repeat.trace), seed_700_trace, "seed 700 trace is not deterministic");
}
