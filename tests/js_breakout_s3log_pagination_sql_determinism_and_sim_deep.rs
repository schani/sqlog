//! Wave 16 deep test suite (Suite 25):
//! 1. JS ephemeral lexical-scope isolation (`let`/`const`/`class`/`var` via strict indirect eval),
//!    PRELUDE closure privacy, strict-mode enforcement, syntax/rollback aborts, trailing comments,
//!    edge return values, and multi-producer convergence.
//! 2. `S3Log::commands` exact page-boundary pagination (no wasted extra `ListObjectsV2` RPC at
//!    `max == 1000`, `max == 0` skips LIST), `S3Client::list` empty/slash-padded dir normalization,
//!    and cross-client (`S3Client` + `Objects`) prefix normalization interop over NetEm.
//! 3. SQLite deterministic built-ins (`last_insert_rowid`, `changes`, `RETURNING`, window functions,
//!    `json_*`, `UPSERT`, `FOREIGN KEY`, partial/expression indexes) across racing producers +
//!    snapshot restore over NetEm.
//! 4. Hegel property test: `json_to_sql` / `value_to_json` round-trip and `SqlNode` vs sequential
//!    SQLite reference model across mixed SQL/JS transactions and aborts.
//! 5. `S3Client` + `s3mem` concurrent keep-alive pool churn, periodic NetEm TCP resets, small TCP
//!    slicing, special-character keys, CAS races, and >1000-key paginated listing consistency.
//! 6. Deterministic simulator Wave 16 hostile multi-seed sweep (`300..306`) + trace determinism.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use hegel::generators as gs;
use rusqlite::Connection;
use serde_json::{Value as Json, json};
use sqlog::log::MemLog;
use sqlog::s2::S2Log;
use sqlog::s3log::{self, Config as S3Config, Outcome as S3Outcome, PutError, Replica, S3Log, StateMachine, Store, Submit};
use sqlog::sim::log::Bug;
use sqlog::sim::run::{Options, run_seed};
use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode, json_to_sql, value_to_json};

use common::{
    NetEmControls, NetEmProfile, NetEmProxy, exec_sql_barrier, local_rt, start_mock_s2, start_s3mem,
    wait_sql_quiesced,
};

fn sql_txn(stmts: &[(&str, Json)]) -> SqlTxn {
    SqlTxn {
        stmts: stmts
            .iter()
            .map(|(s, p)| Stmt { sql: (*s).into(), params: p.as_array().cloned().unwrap_or_default() })
            .collect(),
        ..Default::default()
    }
}

fn js_txn(code: &str, args: Json) -> SqlTxn {
    SqlTxn { js: Some(code.into()), args, ..Default::default() }
}

async fn connect_sql_logs(base: &str, prefix: &str) -> Logs {
    let base = format!("{base}/v1");
    let mk = |suffix: &str| {
        let b = base.clone();
        let name = format!("{prefix}-{suffix}");
        async move {
            let log: Arc<dyn sqlog::log::Log> =
                Arc::new(S2Log::connect_base(&b, &name, "tok", false).await.unwrap());
            log
        }
    };
    Logs { cmd: mk("cmd").await, fx: mk("fx").await, snap: mk("snap").await }
}

// ============================================================================
// 1. JS function-body breakout isolation & edge syntax over NetEm
// ============================================================================

#[test]
fn js_function_body_breakout_isolation_and_edge_syntax_over_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_srv) = start_mock_s2().await;
        let proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        proxy.controls.apply(NetEmProfile {
            c2s_delay_ms: 2,
            s2c_delay_ms: 2,
            c2s_slice: 64,
            s2c_slice: 64,
            ..Default::default()
        });
        let ep = proxy.http_endpoint();
        let pfx = "w16-js-breakout";

        let p1 = SqlNode::start(
            connect_sql_logs(&ep, pfx).await,
            SqlConfig { producer: true, epoch: Duration::from_millis(2), snapshot_every: 8, ..Default::default() },
        );
        let p2 = SqlNode::start(
            connect_sql_logs(&ep, pfx).await,
            SqlConfig { producer: true, epoch: Duration::from_millis(3), snapshot_every: 8, ..Default::default() },
        );
        let r1 = SqlNode::start(
            connect_sql_logs(&ep, pfx).await,
            SqlConfig { producer: false, ..Default::default() },
        );

        let setup = p1
            .execute(sql_txn(&[("CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT)", json!([]))]))
            .await
            .unwrap();
        assert!(matches!(setup.outcome, TxnOutcome::Committed { .. }));

        // Verify ephemeral lexical-scope isolation: even if code closes the wrapper and declares
        // top-level `let`/`const`/`class`/`var` bindings, running each twice in a row must neither
        // throw a redeclaration error nor leak any binding into subsequent transactions.
        let scoped_decls = [
            "}); let leaked_let = 42; (function () { return leaked_let;",
            "}); const leaked_const = 99; (function () { return leaked_const;",
            "}); class LeakedClass {} (function () { return 1;",
            "}); var leaked_var = 7; (function () { return leaked_var;",
        ];
        for round in 0..2 {
            for (idx, code) in scoped_decls.iter().enumerate() {
                let writer = if (idx + round) % 2 == 0 { &p1 } else { &p2 };
                let res = writer.execute(js_txn(code, json!(null))).await.unwrap();
                assert!(
                    matches!(res.outcome, TxnOutcome::Committed { .. }),
                    "ephemeral scope round {round} #{idx} must commit cleanly without redeclaration leak, got: {:?}",
                    res.outcome
                );
            }
        }

        // Strict-mode global mutation, accidental syntax errors, non-function evaluation, and
        // mid-transaction errors after a SQL write must all abort cleanly and roll back writes.
        let must_abort = [
            "return 1; }); globalThis.escaped = true; (function () {",
            "return 1; } else {",
            "}); 123; //",
            "/* unterminated comment",
            "db.exec(\"INSERT INTO kv VALUES ('bad', '1')\"); throw new Error('abort_after_write');",
            "undeclared_global = 123; return 1;",
            "Function.prototype.injected = 1; return 1;",
            "db.extra = 1; return 1;",
            "return 1n;", // BigInt cannot JSON.stringify -> TypeError
        ];
        for (idx, code) in must_abort.iter().enumerate() {
            let writer = if idx % 2 == 0 { &p1 } else { &p2 };
            let res = writer.execute(js_txn(code, json!(null))).await.unwrap();
            assert!(
                matches!(res.outcome, TxnOutcome::Aborted { .. }),
                "expected abort for case #{idx} ({code}), got: {:?}",
                res.outcome
            );
        }

        // Verify none of the declarations leaked, PRELUDE internals are unreachable, strict mode
        // is active, and frozen intrinsics (including Function.prototype and db) cannot be mutated.
        let check = p1
            .execute(js_txn(
                r#"
                const checks = {
                  leaked_let: typeof leaked_let,
                  leaked_const: typeof leaked_const,
                  LeakedClass: typeof LeakedClass,
                  leaked_var: typeof leaked_var,
                  escaped: typeof globalThis.escaped,
                  prelude_query: typeof query,
                  prelude_exec: typeof exec,
                  prelude_unwrap: typeof unwrap,
                  prelude_indEval: typeof indEval,
                  strict_this: this === undefined,
                  fn_frozen: Object.isFrozen(Function) && Object.isFrozen(Function.prototype),
                  db_frozen: Object.isFrozen(db),
                };
                return checks; // trailing single-line comment with no newline"#,
                json!(null),
            ))
            .await
            .unwrap();
        match check.outcome {
            TxnOutcome::Committed { result: Some(v), .. } => {
                assert_eq!(v["leaked_let"], "undefined");
                assert_eq!(v["leaked_const"], "undefined");
                assert_eq!(v["LeakedClass"], "undefined");
                assert_eq!(v["leaked_var"], "undefined");
                assert_eq!(v["escaped"], "undefined");
                assert_eq!(v["prelude_query"], "undefined");
                assert_eq!(v["prelude_exec"], "undefined");
                assert_eq!(v["prelude_unwrap"], "undefined");
                assert_eq!(v["prelude_indEval"], "undefined");
                assert_eq!(v["strict_this"], true);
                assert_eq!(v["fn_frozen"], true);
                assert_eq!(v["db_frozen"], true);
            }
            other => panic!("check txn failed: {other:?}"),
        }

        // Valid edge return values: undefined, NaN, Infinity, nested unicode, Promise microtasks.
        let edge_cases: &[(&str, Json, Json)] = &[
            ("// only comment", json!(null), json!(null)),
            ("return undefined;", json!(null), json!(null)),
            ("return NaN;", json!(null), json!(null)),
            ("return Infinity;", json!(null), json!(null)),
            ("return { msg: `hi ${args.who} 🚀`, arr: [1, null, true] };", json!({"who": "sqlog"}), json!({"msg": "hi sqlog 🚀", "arr": [1, null, true]})),
            (
                "Promise.resolve().then(() => db.exec('INSERT INTO kv VALUES (?1, ?2)', ['async', 'ok'])); return 'done';",
                json!(null),
                json!("done"),
            ),
        ];
        for (i, (code, args, expected)) in edge_cases.iter().enumerate() {
            let writer = if i % 2 == 0 { &p1 } else { &p2 };
            let res = writer.execute(js_txn(code, args.clone())).await.unwrap();
            match res.outcome {
                TxnOutcome::Committed { result: Some(got), .. } => {
                    assert_eq!(&got, expected, "mismatch on edge case #{i}");
                }
                other => panic!("edge case #{i} failed: {other:?}"),
            }
        }

        // Confirm aborted write never landed, while async promise write did.
        let q = r1
            .query("SELECT k, v FROM kv ORDER BY k", &[], p1.progress().cmd_next.max(p2.progress().cmd_next))
            .await
            .unwrap();
        assert_eq!(q.rows, vec![vec![json!("async"), json!("ok")]]);

        wait_sql_quiesced(
            &[p1.clone(), p2.clone(), r1.clone()],
            &s2_state,
            &format!("{pfx}-cmd"),
            &format!("{pfx}-fx"),
            &format!("{pfx}-snap"),
            Duration::from_secs(10),
        )
        .await;

        assert_eq!(p1.stats.diverged.load(Ordering::Relaxed), 0);
        assert_eq!(p2.stats.diverged.load(Ordering::Relaxed), 0);
        assert_eq!(p1.digest(), p2.digest());
        assert_eq!(p1.digest(), r1.digest());
        let ic = r1.query("PRAGMA integrity_check", &[], 0).await.unwrap();
        assert_eq!(ic.rows[0][0], json!("ok"));

        p1.stop();
        p2.stop();
        r1.stop();
        proxy.shutdown();
        s2_srv.abort();
    });
}

// ============================================================================
// 2. S3Log exact page-boundary pagination & prefix/dir normalization over NetEm
// ============================================================================

/// Wraps a `Store` and counts how many items are yielded from `list()` as well as
/// how many `list()` calls are started.
struct CountingStore {
    inner: Arc<dyn Store>,
    list_calls: Arc<AtomicUsize>,
    list_items: Arc<AtomicUsize>,
}

#[async_trait]
impl Store for CountingStore {
    async fn get(&self, key: &str) -> anyhow::Result<Option<(Bytes, String)>> {
        self.inner.get(key).await
    }

    async fn create(&self, key: &str, body: Bytes) -> Result<String, PutError> {
        self.inner.create(key, body).await
    }

    async fn update(&self, key: &str, etag: &str, body: Bytes) -> Result<String, PutError> {
        self.inner.update(key, etag, body).await
    }

    fn list<'a>(&'a self, dir: &str, after: &str) -> BoxStream<'a, anyhow::Result<String>> {
        self.list_calls.fetch_add(1, Ordering::Relaxed);
        let items = self.list_items.clone();
        self.inner
            .list(dir, after)
            .inspect_ok(move |_| {
                items.fetch_add(1, Ordering::Relaxed);
            })
            .boxed()
    }
}

/// Counts HTTP `GET /<bucket>?list-type=2...` requests at the TCP/HTTP layer by using
/// a tiny forwarding proxy in front of `s3mem`.
async fn start_list_counting_s3_proxy(upstream: std::net::SocketAddr) -> (String, Arc<AtomicUsize>, tokio::task::AbortHandle) {
    let list_rpcs = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let counter = list_rpcs.clone();
    let client = reqwest::Client::new();
    let upstream_url = format!("http://{upstream}");
    let app = axum::Router::new().fallback({
        move |req: axum::extract::Request| {
            let counter = counter.clone();
            let client = client.clone();
            let upstream_url = upstream_url.clone();
            async move {
                let method = req.method().clone();
                let uri = req.uri().clone();
                if method == axum::http::Method::GET
                    && uri.query().is_some_and(|q| q.contains("list-type=2"))
                {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                let url = format!("{upstream_url}{uri}");
                let mut builder = client.request(method, url);
                for (k, v) in req.headers() {
                    if k != axum::http::header::HOST {
                        builder = builder.header(k, v);
                    }
                }
                let body = axum::body::to_bytes(req.into_body(), usize::MAX).await.unwrap();
                let resp = builder.body(body).send().await.unwrap();
                let status = resp.status();
                let headers = resp.headers().clone();
                let resp_body = resp.bytes().await.unwrap();
                let mut out = axum::response::Response::builder().status(status);
                for (k, v) in headers {
                    if let Some(k) = k
                        && k != axum::http::header::TRANSFER_ENCODING
                    {
                        out = out.header(k, v);
                    }
                }
                out.body(axum::body::Body::from(resp_body)).unwrap()
            }
        }
    });
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    })
    .abort_handle();
    (format!("http://{addr}"), list_rpcs, handle)
}

#[derive(Clone, Default, PartialEq, Debug)]
struct AppendLogSm(Vec<Vec<u8>>);

impl StateMachine for AppendLogSm {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        self.0.push(body.to_vec());
        (self.0.len() as u64).to_le_bytes().to_vec()
    }
}

#[test]
fn s3log_commands_exact_page_boundary_no_extra_list_and_prefix_normalization_over_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s3_addr, s3_srv) = start_s3mem().await;
        let proxy = NetEmProxy::start(s3_addr, NetEmControls::clean()).await;
        proxy.controls.apply(NetEmProfile { c2s_delay_ms: 1, s2c_delay_ms: 1, ..Default::default() });
        let (counting_ep, list_rpcs, count_srv) = start_list_counting_s3_proxy(proxy.addr).await;

        let lean = s3log::s3_lean(&counting_ep, "bkt", "ak", "sk", "us-east-1").unwrap();
        let obj = s3log::s3(&counting_ep, "bkt", "ak", "sk", "us-east-1").unwrap();

        // Populate 1,150 command objects under `pg/cmd/` (more than one 1,000-key S3 page).
        let keys: Vec<String> = (0..1150u32).map(|i| format!("pg/cmd/k{i:05}")).collect();
        futures::stream::iter(&keys)
            .for_each_concurrent(32, |k| {
                let lean = lean.clone();
                async move {
                    lean.create(k, Bytes::from_static(b"v")).await.unwrap();
                }
            })
            .await;

        let list_calls = Arc::new(AtomicUsize::new(0));
        let list_items = Arc::new(AtomicUsize::new(0));
        let counted_store: Arc<dyn Store> = Arc::new(CountingStore {
            inner: lean.clone(),
            list_calls: list_calls.clone(),
            list_items: list_items.clone(),
        });
        let log = S3Log::new(counted_store, "/pg/", S3Config::default());

        // 1) max == 0 must make 0 LIST RPCs and return empty.
        list_rpcs.store(0, Ordering::SeqCst);
        list_calls.store(0, Ordering::SeqCst);
        assert!(log.commands("", "~", 0).await.unwrap().is_empty());
        assert_eq!(list_rpcs.load(Ordering::SeqCst), 0, "max == 0 must not send LIST RPC");
        assert_eq!(list_calls.load(Ordering::SeqCst), 0);

        // 2) max == 1000 (exact S3 ListObjectsV2 page size) must fetch ONLY 1 HTTP LIST page,
        //    NOT 2! (Previously pulling item #1001 triggered a wasted second paginated RPC.)
        list_rpcs.store(0, Ordering::SeqCst);
        list_items.store(0, Ordering::SeqCst);
        let first_1000 = log.commands("", "~", 1000).await.unwrap();
        assert_eq!(first_1000.len(), 1000);
        assert_eq!(first_1000[0], "k00000");
        assert_eq!(first_1000[999], "k00999");
        assert_eq!(
            list_rpcs.load(Ordering::SeqCst),
            1,
            "S3Log::commands(..., 1000) must stop after 1 ListObjectsV2 page"
        );
        assert_eq!(list_items.load(Ordering::SeqCst), 1000);

        // 3) Continuing after k00999 fetches the remaining 150 keys in 1 LIST page.
        list_rpcs.store(0, Ordering::SeqCst);
        let rest = log.commands("k00999", "~", 1000).await.unwrap();
        assert_eq!(rest.len(), 150);
        assert_eq!(rest[0], "k01000");
        assert_eq!(rest[149], "k01149");
        assert_eq!(list_rpcs.load(Ordering::SeqCst), 1);

        // 4) S3Client::list vs Objects::list agreement on empty dir, trailing slash, and padded slashes.
        lean.create("root_a", Bytes::from_static(b"1")).await.unwrap();
        lean.create("dir/sub/x", Bytes::from_static(b"2")).await.unwrap();
        lean.create("dir/sub/y", Bytes::from_static(b"3")).await.unwrap();
        for dir in ["", "dir", "dir/", "/dir/", "dir/sub", "dir/sub/"] {
            let got_lean: Vec<String> = lean.list(dir, "").try_collect().await.unwrap();
            let got_obj: Vec<String> = obj.list(dir, "").try_collect().await.unwrap();
            assert_eq!(got_lean, got_obj, "S3Client::list vs Objects::list mismatch for dir={dir:?}");
        }

        // 5) Cross-client S3Log interop with slash-padded prefix (`"/interop/"` vs `"interop"`).
        let cfg = S3Config { lag: Duration::from_millis(20), poll: Duration::from_millis(10), max_batch: 8 };
        let writer_log = S3Log::new(lean.clone(), "/interop/", cfg.clone());
        let prod_log = S3Log::new(obj.clone(), "interop", cfg.clone());
        let reader_log = S3Log::new(lean.clone(), "interop/", cfg.clone());
        let (prod, prod_h) = Replica::start(prod_log, AppendLogSm::default(), true);
        let (reader, reader_h) = Replica::start(reader_log, AppendLogSm::default(), false);

        let mut acked = Vec::new();
        for i in 0..12u32 {
            let sub = writer_log.submit(format!("m{i}").into_bytes(), Duration::ZERO).await;
            let name = match sub {
                Submit::Acked(n) | Submit::Unknown(n) => n,
            };
            acked.push((name, format!("m{i}").into_bytes()));
        }
        for (name, _) in &acked {
            let o1 = tokio::time::timeout(Duration::from_secs(5), prod.wait_outcome(name))
                .await
                .unwrap()
                .unwrap();
            let o2 = tokio::time::timeout(Duration::from_secs(5), reader.wait_outcome(name))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(o1, o2);
            assert!(matches!(o1, S3Outcome::Ran(_)));
        }
        assert_eq!(prod.state(), reader.state());
        assert_eq!(prod.state().0.len(), 12);

        // Also verify empty prefix (`""`) works cleanly across both clients.
        let empty_w = S3Log::new(lean.clone(), "", cfg.clone());
        let empty_p = S3Log::new(obj.clone(), "", cfg);
        let (ep_rep, ep_h) = Replica::start(empty_p, AppendLogSm::default(), true);
        let sub = empty_w.submit(b"root-cmd".to_vec(), Duration::ZERO).await;
        let name = match sub {
            Submit::Acked(n) | Submit::Unknown(n) => n,
        };
        let o = tokio::time::timeout(Duration::from_secs(5), ep_rep.wait_outcome(&name))
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(o, S3Outcome::Ran(_)));
        assert_eq!(ep_rep.state().0, vec![b"root-cmd".to_vec()]);

        prod_h.abort();
        reader_h.abort();
        ep_h.abort();
        count_srv.abort();
        proxy.shutdown();
        s3_srv.abort();
    });
}

// ============================================================================
// 3. SQLite deterministic built-ins, RETURNING, window functions, JSON, UPSERT,
//    FKs, indexes across racing producers + snapshot restore over NetEm
// ============================================================================

#[test]
fn sql_deterministic_functions_changes_rowid_subqueries_window_json_upsert_multi_producer_over_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_srv) = start_mock_s2().await;
        let proxy = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        proxy.controls.apply(NetEmProfile {
            c2s_delay_ms: 2,
            s2c_delay_ms: 2,
            c2s_slice: 96,
            s2c_slice: 96,
            ..Default::default()
        });
        let ep = proxy.http_endpoint();
        let pfx = "w16-sql-det";

        let p1 = SqlNode::start(
            connect_sql_logs(&ep, pfx).await,
            SqlConfig { producer: true, epoch: Duration::from_millis(2), snapshot_every: 4, ..Default::default() },
        );
        let p2 = SqlNode::start(
            connect_sql_logs(&ep, pfx).await,
            SqlConfig { producer: true, epoch: Duration::from_millis(2), snapshot_every: 4, ..Default::default() },
        );
        let r1 = SqlNode::start(
            connect_sql_logs(&ep, pfx).await,
            SqlConfig { producer: false, ..Default::default() },
        );

        // Rich DDL: parent/child FKs, CHECK, COLLATE NOCASE, DEFAULT, partial + expression indexes.
        let ddl = p1
            .execute(sql_txn(&[
                ("CREATE TABLE teams(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE COLLATE NOCASE)", json!([])),
                ("CREATE TABLE members(id INTEGER PRIMARY KEY AUTOINCREMENT, team_id INTEGER NOT NULL REFERENCES teams(id), name TEXT NOT NULL, score INTEGER NOT NULL DEFAULT 0 CHECK (score >= 0), meta TEXT NOT NULL DEFAULT '{}')", json!([])),
                ("CREATE INDEX idx_members_high ON members(score) WHERE score >= 50", json!([])),
                ("CREATE INDEX idx_members_lower ON members(lower(name))", json!([])),
                ("CREATE TABLE audit(id INTEGER PRIMARY KEY AUTOINCREMENT, rid INTEGER, chg INTEGER, note TEXT)", json!([])),
            ]))
            .await
            .unwrap();
        assert!(matches!(ddl.outcome, TxnOutcome::Committed { .. }), "ddl failed: {:?}", ddl.outcome);

        // RETURNING + last_insert_rowid() + changes() inside SQL txns.
        let r_ins = p1
            .execute(sql_txn(&[
                ("INSERT INTO teams(name) VALUES ('Alpha'), ('Beta') RETURNING id, name", json!([])),
            ]))
            .await
            .unwrap();
        match r_ins.outcome {
            TxnOutcome::Committed { rows, .. } => {
                assert_eq!(rows, vec![vec![json!(1), json!("Alpha")], vec![json!(2), json!("Beta")]]);
            }
            other => panic!("RETURNING insert failed: {other:?}"),
        }

        // Concurrent burst mixing `last_insert_rowid()`, `changes()`, `UPSERT`, `json_*`,
        // `RETURNING`, and JS transactions so p1 and p2 race and reopen `exec` connections.
        let mut futs = Vec::new();
        for i in 0..24i64 {
            let node = if i % 2 == 0 { p1.clone() } else { p2.clone() };
            futs.push(tokio::spawn(async move {
                let team = (i % 2) + 1;
                let res = node
                    .execute(sql_txn(&[
                        (
                            "INSERT INTO members(team_id, name, score, meta) VALUES (?1, ?2, ?3, json_object('idx', ?4, 'tags', json_array('a', 'b')))",
                            json!([team, format!("user_{i}"), (i * 7) % 100, i]),
                        ),
                        (
                            "INSERT INTO audit(rid, chg, note) VALUES (last_insert_rowid(), changes(), ?1) RETURNING rid, chg",
                            json!([format!("m{i}")]),
                        ),
                    ]))
                    .await
                    .unwrap();
                match res.outcome {
                    TxnOutcome::Committed { rows, .. } => {
                        assert_eq!(rows.len(), 1);
                        assert_eq!(rows[0][1], json!(1), "changes() after single INSERT must be 1");
                    }
                    other => panic!("member insert {i} failed: {other:?}"),
                }
            }));
        }
        for f in futs {
            f.await.unwrap();
        }

        // UPSERT with WHERE guard + RETURNING.
        let up = p2
            .execute(sql_txn(&[
                ("INSERT INTO teams(id, name) VALUES (1, 'alpha') ON CONFLICT(name) DO UPDATE SET name = 'Alpha-v2' WHERE teams.id = 1 RETURNING id, name", json!([])),
            ]))
            .await
            .unwrap();
        match up.outcome {
            TxnOutcome::Committed { rows, .. } => {
                assert_eq!(rows, vec![vec![json!(1), json!("Alpha-v2")]]);
            }
            other => panic!("UPSERT failed: {other:?}"),
        }

        // Window functions + json_extract + json_group_array inside a JS transaction.
        let win = p1
            .execute(js_txn(
                r#"
                const rows = db.query(`
                    SELECT team_id,
                           name,
                           score,
                           json_extract(meta, '$.idx') AS idx,
                           ROW_NUMBER() OVER (PARTITION BY team_id ORDER BY score DESC, id ASC) AS rn,
                           SUM(score) OVER (PARTITION BY team_id) AS team_total
                    FROM members
                    ORDER BY team_id, rn
                `);
                const top = rows.filter(r => r.rn === 1);
                return { count: rows.length, top_teams: top.map(r => r.team_id), totals: top.map(r => r.team_total) };
                "#,
                json!(null),
            ))
            .await
            .unwrap();
        match win.outcome {
            TxnOutcome::Committed { result: Some(v), .. } => {
                assert_eq!(v["count"], json!(24));
                assert_eq!(v["top_teams"], json!([1, 2]));
            }
            other => panic!("window/json query failed: {other:?}"),
        }

        // Authorizer must still deny transaction framing, ATTACH, mutating PRAGMA, total_changes().
        for denied in [
            "BEGIN",
            "SAVEPOINT sp",
            "ATTACH DATABASE ':memory:' AS extra",
            "PRAGMA user_version = 9",
            "SELECT total_changes()",
            "CREATE TEMP TABLE tmp(x)",
            "DELETE FROM _sqlog_meta",
        ] {
            let res = p1.execute(sql_txn(&[(denied, json!([]))])).await.unwrap();
            assert!(matches!(res.outcome, TxnOutcome::Aborted { .. }), "{denied} must be denied, got {:?}", res.outcome);
        }

        // Quiesce and verify late-joining reader restores from trimmed snapshot and matches digest.
        let _ = exec_sql_barrier(&p1, Duration::from_secs(10)).await;
        wait_sql_quiesced(
            &[p1.clone(), p2.clone(), r1.clone()],
            &s2_state,
            &format!("{pfx}-cmd"),
            &format!("{pfx}-fx"),
            &format!("{pfx}-snap"),
            Duration::from_secs(10),
        )
        .await;

        let late = SqlNode::start(
            connect_sql_logs(&ep, pfx).await,
            SqlConfig { producer: false, ..Default::default() },
        );
        wait_sql_quiesced(
            &[p1.clone(), p2.clone(), r1.clone(), late.clone()],
            &s2_state,
            &format!("{pfx}-cmd"),
            &format!("{pfx}-fx"),
            &format!("{pfx}-snap"),
            Duration::from_secs(10),
        )
        .await;

        assert_eq!(p1.stats.diverged.load(Ordering::Relaxed), 0);
        assert_eq!(p2.stats.diverged.load(Ordering::Relaxed), 0);
        assert_eq!(p1.digest(), p2.digest());
        assert_eq!(p1.digest(), r1.digest());
        assert_eq!(p1.digest(), late.digest());
        for n in [&p1, &p2, &r1, &late] {
            let ic = n.query("PRAGMA integrity_check", &[], 0).await.unwrap();
            assert_eq!(ic.rows[0][0], json!("ok"));
            let cnt = n.query("SELECT count(*) FROM members", &[], 0).await.unwrap();
            assert_eq!(cnt.rows[0][0], json!(24));
        }

        p1.stop();
        p2.stop();
        r1.stop();
        late.stop();
        proxy.shutdown();
        s2_srv.abort();
    });
}

// ============================================================================
// 4. Hegel property test: json_to_sql/value_to_json & SqlNode vs reference SQLite
// ============================================================================

#[hegel::test(test_cases = 60)]
fn hegel_sql_json_value_roundtrip_and_state_machine_invariants(tc: hegel::TestCase) {
    // Part A: `json_to_sql` -> SQLite -> `value_to_json` round-trip invariants.
    let conn = Connection::open_in_memory().unwrap();
    let i_val: i64 = tc.draw(gs::integers::<i64>());
    let f_raw: i32 = tc.draw(gs::integers::<i32>().min_value(-1_000_000).max_value(1_000_000));
    let f_val = f_raw as f64 / 128.0 + 0.125;
    let b_val: bool = tc.draw(gs::booleans());
    let s_val: String = tc.draw(gs::text().max_size(64));
    let blob_val: Vec<u8> = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(32));

    let samples: Vec<Json> = vec![
        Json::Null,
        Json::Bool(b_val),
        json!(i_val),
        json!(f_val),
        Json::String(s_val.clone()),
        json!({"k": s_val, "n": i_val}),
    ];
    for sample in &samples {
        let got: Json = conn
            .query_row("SELECT ?1", [json_to_sql(sample)], |row| Ok(value_to_json(row.get_ref(0)?)))
            .unwrap();
        match sample {
            Json::Null => assert_eq!(got, Json::Null),
            Json::Bool(b) => assert_eq!(got, json!(*b as i64)),
            Json::Number(n) if n.is_i64() => assert_eq!(got, *sample),
            Json::Number(n) => {
                let want = n.as_f64().unwrap();
                let got_f = got.as_f64().unwrap();
                assert!((got_f - want).abs() <= 1e-12, "float mismatch: got {got_f}, want {want}");
            }
            Json::String(s) => assert_eq!(got, Json::String(s.clone())),
            other => assert_eq!(got, Json::String(other.to_string())),
        }
    }
    let got_blob: Json = conn
        .query_row("SELECT ?1", [rusqlite::types::Value::Blob(blob_val.clone())], |row| {
            Ok(value_to_json(row.get_ref(0)?))
        })
        .unwrap();
    let expected_hex: String = blob_val.iter().map(|x| format!("{x:02x}")).collect();
    assert_eq!(got_blob, Json::String(expected_hex));

    // Part B: Differential model check — random sequence of SQL + JS txns (including aborts)
    // against a reference in-memory SQLite database.
    let n_ops: usize = tc.draw(gs::integers::<usize>().min_value(3).max_value(18));
    #[derive(Debug)]
    enum Step {
        Upsert { k: i64, delta: i64, use_js: bool },
        Transfer { from: i64, to: i64, amt: i64, use_js: bool },
        AbortAfterWrite { k: i64, use_js: bool },
        Delete { k: i64 },
    }
    let mut steps = Vec::with_capacity(n_ops);
    for _ in 0..n_ops {
        let tag: u8 = tc.draw(gs::integers::<u8>().min_value(0).max_value(3));
        let k: i64 = tc.draw(gs::integers::<i64>().min_value(0).max_value(5));
        let use_js: bool = tc.draw(gs::booleans());
        let step = match tag {
            0 => Step::Upsert { k, delta: tc.draw(gs::integers::<i64>().min_value(-50).max_value(100)), use_js },
            1 => Step::Transfer {
                from: k,
                to: tc.draw(gs::integers::<i64>().min_value(0).max_value(5)),
                amt: tc.draw(gs::integers::<i64>().min_value(1).max_value(80)),
                use_js,
            },
            2 => Step::AbortAfterWrite { k, use_js },
            _ => Step::Delete { k },
        };
        steps.push(step);
    }

    let rt = local_rt();
    rt.block_on(async {
        let cmd: Arc<dyn sqlog::log::Log> = Arc::new(MemLog::new(Duration::ZERO, 0.0));
        let fx: Arc<dyn sqlog::log::Log> = Arc::new(MemLog::new(Duration::ZERO, 0.0));
        let snap: Arc<dyn sqlog::log::Log> = Arc::new(MemLog::new(Duration::ZERO, 0.0));
        let logs = Logs { cmd, fx, snap };
        let node = SqlNode::start(logs.clone(), SqlConfig { producer: true, ..Default::default() });
        let reader = SqlNode::start(logs, SqlConfig { producer: false, ..Default::default() });

        let schema = "CREATE TABLE a(k INTEGER PRIMARY KEY, v INTEGER NOT NULL CHECK (v >= 0))";
        let ref_db = Connection::open_in_memory().unwrap();
        ref_db.execute_batch(schema).unwrap();
        let r = node.execute(sql_txn(&[(schema, json!([]))])).await.unwrap();
        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));

        for step in &steps {
            let (txn, ref_ok) = match step {
                Step::Upsert { k, delta, use_js } => {
                    let ok = (|| -> rusqlite::Result<()> {
                        ref_db.execute_batch("SAVEPOINT s")?;
                        let r = ref_db.execute(
                            "INSERT INTO a(k, v) VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = v + excluded.v",
                            (*k, *delta),
                        );
                        match r {
                            Ok(_) => {
                                ref_db.execute_batch("RELEASE s")?;
                                Ok(())
                            }
                            Err(e) => {
                                ref_db.execute_batch("ROLLBACK TO s; RELEASE s")?;
                                Err(e)
                            }
                        }
                    })()
                    .is_ok();
                    let txn = if *use_js {
                        js_txn(
                            "return db.exec('INSERT INTO a(k, v) VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = v + excluded.v', args);",
                            json!([k, delta]),
                        )
                    } else {
                        sql_txn(&[(
                            "INSERT INTO a(k, v) VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = v + excluded.v",
                            json!([k, delta]),
                        )])
                    };
                    (txn, ok)
                }
                Step::Transfer { from, to, amt, use_js } => {
                    let ok = (|| -> rusqlite::Result<bool> {
                        ref_db.execute_batch("SAVEPOINT s")?;
                        let r = (|| -> rusqlite::Result<bool> {
                            let c1 = ref_db.execute("UPDATE a SET v = v - ?1 WHERE k = ?2", (*amt, *from))?;
                            if c1 == 0 {
                                return Ok(false);
                            }
                            ref_db.execute(
                                "INSERT INTO a(k, v) VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = v + excluded.v",
                                (*to, *amt),
                            )?;
                            Ok(true)
                        })();
                        match r {
                            Ok(true) => {
                                ref_db.execute_batch("RELEASE s")?;
                                Ok(true)
                            }
                            _ => {
                                ref_db.execute_batch("ROLLBACK TO s; RELEASE s")?;
                                Ok(false)
                            }
                        }
                    })()
                    .unwrap();
                    let txn = if *use_js {
                        js_txn(
                            r#"
                            const [from, to, amt] = args;
                            if (db.exec("UPDATE a SET v = v - ?1 WHERE k = ?2", [amt, from]) === 0) {
                                throw new Error("missing source");
                            }
                            db.exec("INSERT INTO a(k, v) VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = v + excluded.v", [to, amt]);
                            return true;
                            "#,
                            json!([from, to, amt]),
                        )
                    } else {
                        // Mirror the exact same condition via SQL: if `from` is missing, force CHECK abort.
                        sql_txn(&[
                            ("UPDATE a SET v = v - ?1 WHERE k = ?2", json!([amt, from])),
                            ("INSERT INTO a(k, v) SELECT ?1, CASE WHEN changes() = 0 THEN -1 ELSE ?2 END ON CONFLICT(k) DO UPDATE SET v = CASE WHEN excluded.v < 0 THEN -1 ELSE v + excluded.v END", json!([to, amt])),
                        ])
                    };
                    (txn, ok)
                }
                Step::AbortAfterWrite { k, use_js } => {
                    let txn = if *use_js {
                        js_txn(
                            "db.exec('INSERT OR REPLACE INTO a(k, v) VALUES (?1, 999)', [args]); throw new Error('planned');",
                            json!(k),
                        )
                    } else {
                        sql_txn(&[
                            ("INSERT OR REPLACE INTO a(k, v) VALUES (?1, 999)", json!([k])),
                            ("INSERT INTO a(k, v) VALUES (?1, -1)", json!([k])),
                        ])
                    };
                    (txn, false)
                }
                Step::Delete { k } => {
                    ref_db.execute("DELETE FROM a WHERE k = ?1", [*k]).unwrap();
                    (sql_txn(&[("DELETE FROM a WHERE k = ?1", json!([k]))]), true)
                }
            };

            let res = node.execute(txn).await.unwrap();
            let got_ok = matches!(res.outcome, TxnOutcome::Committed { .. });
            assert_eq!(got_ok, ref_ok, "commit/abort mismatch on {step:?}: outcome={:?}", res.outcome);
        }

        let target = node.progress().fx_next;
        reader.wait_fx(target).await;
        assert_eq!(node.digest(), reader.digest());

        let mut st = ref_db.prepare("SELECT k, v FROM a ORDER BY k").unwrap();
        let want: Vec<Vec<Json>> = st
            .query_map([], |r| Ok(vec![json!(r.get::<_, i64>(0)?), json!(r.get::<_, i64>(1)?)]))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        let got = reader.query("SELECT k, v FROM a ORDER BY k", &[], node.progress().cmd_next).await.unwrap();
        assert_eq!(got.rows, want);

        node.stop();
        reader.stop();
    });
}

// ============================================================================
// 5. S3Client + s3mem concurrent keep-alive churn, NetEm resets & pagination
// ============================================================================

#[test]
fn s3log_client_and_s3mem_concurrent_keepalive_churn_and_sigv4_headers_over_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s3_addr, s3_srv) = start_s3mem().await;
        let proxy = NetEmProxy::start(s3_addr, NetEmControls::clean()).await;
        proxy.controls.apply(NetEmProfile {
            c2s_delay_ms: 2,
            s2c_delay_ms: 2,
            c2s_slice: 23,
            s2c_slice: 29,
            ..Default::default()
        });
        let ep = proxy.http_endpoint();
        let store = s3log::s3_lean(&ep, "churn-bkt", "ak-test", "sk-secret", "us-east-1").unwrap();

        // Seed special-character keys including empty body, unicode, XML entities, percent & plus.
        let special = [
            ("sp/empty", b"".as_slice()),
            ("sp/a&b<c>\"d'e", b"xml-entities"),
            ("sp/sp ace+plus%20", b"url-chars"),
            ("sp/ü-日本-🚀", b"utf8-body"),
        ];
        for (k, v) in special {
            store.create(k, Bytes::copy_from_slice(v)).await.unwrap();
        }

        // Seed CAS counter key.
        store.create("cas/counter", Bytes::from_static(b"0")).await.unwrap();

        // Background disrupter: kills live TCP connections periodically while 12 tasks do
        // concurrent GETs, CAS updates, and creates.
        let disrupter_ctl = proxy.controls.clone();
        let disrupter = tokio::spawn(async move {
            for _ in 0..8 {
                tokio::time::sleep(Duration::from_millis(35)).await;
                disrupter_ctl.kill_all();
            }
        });

        let expected_created = Arc::new(std::sync::Mutex::new(BTreeMap::<String, Vec<u8>>::new()));
        let mut tasks = Vec::new();
        // 4 CAS incrementer workers (each must land 10 increments).
        for wid in 0..4u32 {
            let store = store.clone();
            tasks.push(tokio::spawn(async move {
                let mut done = 0u32;
                let mut attempts = 0u32;
                while done < 10 {
                    attempts += 1;
                    assert!(attempts < 400, "cas worker {wid} made no progress");
                    let Ok(Some((body, etag))) = store.get("cas/counter").await else {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        continue;
                    };
                    let n: u64 = std::str::from_utf8(&body).unwrap().parse().unwrap();
                    match store.update("cas/counter", &etag, Bytes::from((n + 1).to_string())).await {
                        Ok(_) => done += 1,
                        Err(PutError::Condition) => {}
                        Err(PutError::Unknown(_)) => {
                            // Might have committed before the TCP reset! Check whether `n + 1` landed.
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                }
            }));
        }
        // 8 creator/reader workers creating unique keys under `bulk/` and reading `sp/` keys.
        for wid in 0..8u32 {
            let store = store.clone();
            let expected = expected_created.clone();
            tasks.push(tokio::spawn(async move {
                for j in 0..140u32 {
                    let key = format!("bulk/w{wid:02}-k{j:04}");
                    let val = format!("val-{wid}-{j}").into_bytes();
                    loop {
                        match store.create(&key, Bytes::from(val.clone())).await {
                            Ok(_) | Err(PutError::Condition) => {
                                expected.lock().unwrap().insert(key.clone(), val.clone());
                                break;
                            }
                            Err(PutError::Unknown(_)) => {
                                // Retry create: if it actually committed, retry gets Condition.
                                tokio::time::sleep(Duration::from_millis(3)).await;
                            }
                        }
                    }
                    if j % 20 == 0 {
                        let _ = store.get("sp/a&b<c>\"d'e").await;
                    }
                }
            }));
        }

        disrupter.await.unwrap();
        proxy.controls.heal();
        for t in tasks {
            t.await.unwrap();
        }

        // Verify all 1,120 bulk keys list in exact sorted order across 2 pages (>1000 keys)
        // and match expected bodies, and all special keys round-tripped cleanly.
        let listed: Vec<String> = store.list("bulk", "").try_collect().await.unwrap();
        let expected_keys: Vec<String> = expected_created.lock().unwrap().keys().cloned().collect();
        assert_eq!(listed.len(), 8 * 140);
        assert_eq!(listed, expected_keys);

        for (k, v) in special {
            let (got, etag) = store.get(k).await.unwrap().expect("special key missing");
            assert_eq!(got.as_ref(), v, "body mismatch for {k}");
            assert!(!etag.is_empty());
        }
        let (ctr_body, _) = store.get("cas/counter").await.unwrap().unwrap();
        let ctr: u64 = std::str::from_utf8(&ctr_body).unwrap().parse().unwrap();
        assert!(ctr >= 40, "expected >= 40 CAS increments (40 acked + possible unknown-committed), got {ctr}");

        // Cross-check full bucket listing (`dir == ""`) via both S3Client and Objects.
        let obj = s3log::s3(&ep, "churn-bkt", "ak-test", "sk-secret", "us-east-1").unwrap();
        let all_lean: BTreeSet<String> = store.list("", "").try_collect().await.unwrap();
        let all_obj: BTreeSet<String> = obj.list("", "").try_collect().await.unwrap();
        assert_eq!(all_lean, all_obj);
        assert_eq!(all_lean.len(), 8 * 140 + special.len() + 1);

        proxy.shutdown();
        s3_srv.abort();
    });
}

// ============================================================================
// 6. Deterministic simulator Wave 16 hostile multi-seed sweep + determinism
// ============================================================================

#[test]
fn sim_run_hostile_multiseed_wave16() {
    let opts = Options { secs: 20, bug: Bug::None, hostile: true };
    let mut total_committed = 0u64;
    let mut total_aborted = 0u64;
    let mut total_queries = 0u64;
    let mut total_crashes = 0u64;
    let mut total_snapshots = 0u64;
    let mut seed300_trace = None;

    for seed in 300..306u64 {
        let (report, _history) = run_seed(seed, &opts);
        assert!(
            report.failures.is_empty(),
            "hostile sim seed {seed} failed: {:?}",
            report.failures
        );
        if seed == 300 {
            seed300_trace = Some(report.trace);
        }
        total_committed += report.committed;
        total_aborted += report.aborted;
        total_queries += report.queries;
        total_crashes += report.crashes;
        total_snapshots += report.snapshots;
    }

    assert!(total_committed > 50, "too few commits across 6 hostile seeds: {total_committed}");
    assert!(total_aborted > 0, "expected aborts in hostile sweep");
    assert!(total_queries > 25, "too few queries: {total_queries}");
    assert!(total_crashes > 0, "expected crashes in hostile sweep");
    assert!(total_snapshots > 0, "expected snapshots in hostile sweep");

    // Re-running seed 300 must produce the exact same trace hash.
    let (repeat, _) = run_seed(300, &opts);
    assert!(repeat.failures.is_empty());
    assert_eq!(Some(repeat.trace), seed300_trace, "seed 300 was not deterministic");
}
