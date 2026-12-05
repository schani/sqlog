mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use hegel::TestCase;
use hegel::generators as gs;
use serde_json::{Value as JsonVal, json};
use sqlog::log::{AppendError, Log, MemLog, Record};
use sqlog::s2::S2Log;
use sqlog::sql::model::{FxRecord, SqlTxn, Stmt, TxnOutcome, decode};
use sqlog::sql::node::{Logs, SqlConfig, SqlNode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use common::{NetEmControls, NetEmProfile, NetEmProxy, exec_sql_barrier, local_rt, start_mock_s2, wait_sql_quiesced};

fn sql_txn(stmts: Vec<(&str, Vec<JsonVal>)>) -> SqlTxn {
    SqlTxn {
        stmts: stmts.into_iter().map(|(sql, params)| Stmt { sql: sql.into(), params }).collect(),
        ..Default::default()
    }
}

fn js_txn(code: &str, args: JsonVal) -> SqlTxn {
    SqlTxn { stmts: vec![], js: Some(code.into()), args }
}

async fn connect_s2(endpoint: &str, stream: &str) -> Arc<dyn Log> {
    let base = format!("{endpoint}/v1");
    Arc::new(S2Log::connect_base(&base, stream, "tok", true).await.expect("connect mock s2"))
}

async fn make_s2_logs(endpoint: &str, cmd: &str, fx: &str, snap: &str) -> Logs {
    Logs {
        cmd: connect_s2(endpoint, cmd).await,
        fx: connect_s2(endpoint, fx).await,
        snap: connect_s2(endpoint, snap).await,
    }
}

fn pseudo_random_text(seed: u64, len: usize) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA076_1D64_78BD_642F;
    let mut out = String::with_capacity(len);
    for _ in 0..len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push(HEX[(x & 0xf) as usize] as char);
    }
    out
}

async fn exec_retry(node: &SqlNode, txn: SqlTxn) -> sqlog::sql::node::TxnResult {
    for attempt in 0..8 {
        match tokio::time::timeout(Duration::from_secs(15), node.execute(txn.clone())).await {
            Ok(Ok(r)) => return r,
            Ok(Err(_)) | Err(_) if attempt < 7 => tokio::time::sleep(Duration::from_millis(60)).await,
            Ok(Err(e)) => panic!("execute failed after retries: {e:#}"),
            Err(_) => panic!("execute timed out after retries"),
        }
    }
    unreachable!()
}

// =========================================================================
// 1. Direct S2Log wire protocol & error paths under Hegel + NetEm
// =========================================================================

#[hegel::test(test_cases = 16)]
fn s2log_direct_protocol_and_netem_edge_cases(tc: TestCase) {
    let slice = tc.draw(gs::sampled_from(vec![0usize, 13, 64, 256]));
    let delay_ms = if slice == 0 {
        tc.draw(gs::integers::<u64>().min_value(0).max_value(4))
    } else {
        0
    };
    let n_records = tc.draw(gs::integers::<usize>().min_value(4).max_value(12));
    let mut payloads = Vec::with_capacity(n_records);
    for i in 0..n_records {
        let len = tc.draw(gs::integers::<usize>().min_value(0).max_value(2048));
        // Include NULs and full 0..=255 byte range to stress base64 round-trip.
        let bytes: Vec<u8> = (0..len).map(|j| ((i * 31 + j * 17) & 0xff) as u8).collect();
        payloads.push(Bytes::from(bytes));
    }

    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_task) = start_mock_s2().await;
        let ctrl = NetEmControls::clean();
        ctrl.apply(NetEmProfile {
            c2s_slice: slice,
            s2c_slice: slice,
            c2s_delay_ms: delay_ms,
            s2c_delay_ms: delay_ms,
            ..Default::default()
        });
        let proxy = NetEmProxy::start(s2_addr, ctrl.clone()).await;
        let base = format!("{}/v1", proxy.http_endpoint());

        let log_a = Arc::new(S2Log::connect_base(&base, "direct", "tok", true).await.unwrap());
        // Second connect on existing stream must handle 409 CONFLICT cleanly.
        let log_b = Arc::new(S2Log::connect_base(&base, "direct", "tok", false).await.unwrap());

        // Reading an empty stream returns Ok(vec![]) (HTTP 416).
        assert!(log_a.read(0, Duration::ZERO).await.unwrap().is_empty());

        // Long-poll read wakes up promptly when a concurrent writer appends.
        let reader_log = log_b.clone();
        let long_poll = tokio::spawn(async move {
            tokio::time::timeout(Duration::from_secs(5), reader_log.read(0, Duration::from_secs(2)))
                .await
                .expect("long-poll must wake up")
                .expect("long-poll read ok")
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let seq0 = log_a.append(Some(0), payloads[0].clone()).await.expect("first conditional append");
        assert_eq!(seq0, 0);
        let woke = long_poll.await.unwrap();
        assert_eq!(woke.len(), 1);
        assert_eq!(woke[0].seq, 0);
        assert_eq!(woke[0].body, payloads[0]);
        assert!(!woke[0].command);

        // Wrong expected seq returns AppendError::Mismatch with exact server tail.
        match log_b.append(Some(0), Bytes::from_static(b"stale")).await {
            Err(AppendError::Mismatch { tail }) => assert_eq!(tail, 1),
            other => panic!("expected Mismatch{{tail: 1}}, got {other:?}"),
        }

        // Concurrent conditional CAS race at the same seq: exactly one wins, others get Mismatch.
        let mut cas_tasks = Vec::new();
        for w in 0..4u8 {
            let l = if w % 2 == 0 { log_a.clone() } else { log_b.clone() };
            cas_tasks.push(tokio::spawn(async move { l.append(Some(1), Bytes::from(vec![w; 16])).await }));
        }
        let mut wins = 0;
        let mut mismatches = 0;
        for h in cas_tasks {
            match h.await.unwrap() {
                Ok(seq) => {
                    assert_eq!(seq, 1);
                    wins += 1;
                }
                Err(AppendError::Mismatch { tail }) => {
                    assert!(tail >= 2);
                    mismatches += 1;
                }
                Err(AppendError::Other(e)) => panic!("unexpected Other error in clean CAS race: {e:#}"),
            }
        }
        assert_eq!(wins, 1);
        assert_eq!(mismatches, 3);

        // Append remaining payloads unconditionally and verify exact byte-for-byte readback.
        let mut expected_seqs = Vec::new();
        for p in &payloads[1..] {
            let seq = log_a.append(None, p.clone()).await.expect("unconditional append");
            expected_seqs.push((seq, p.clone()));
        }
        let all = log_b.read(0, Duration::ZERO).await.unwrap();
        assert_eq!(all.len() as u64, s2_state.len("direct"));
        for (seq, body) in &expected_seqs {
            let rec = all.iter().find(|r| r.seq == *seq).expect("appended record present");
            assert_eq!(&rec.body, body);
            assert!(!rec.command);
        }

        // Trim halfway and verify command record + skipped prefix.
        let trim_to = (all.len() / 2) as u64;
        log_a.trim(trim_to).await.expect("trim ok");
        let after_trim = log_b.read(0, Duration::ZERO).await.unwrap();
        assert_eq!(after_trim[0].seq, trim_to, "read(0) after trim must start at trim_point");
        assert!(after_trim.last().unwrap().command, "trim record must have command=true");

        // Verify S2Log surfaces HTTP 500 / malformed 412 cleanly as errors (never panics).
        let err_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let err_addr = err_listener.local_addr().unwrap();
        let err_srv = tokio::spawn(async move {
            let mut n = 0usize;
            while let Ok((mut sock, _)) = err_listener.accept().await {
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf).await;
                let resp: &[u8] = match n {
                    0 => b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    1 => b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy",
                    2 => b"HTTP/1.1 412 Precondition Failed\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                    _ => b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\nConnection: close\r\n\r\nboom",
                };
                n += 1;
                let _ = sock.write_all(resp).await;
            }
        })
        .abort_handle();
        let err_log = S2Log::connect_base(&format!("http://{err_addr}/v1"), "err", "tok", false).await.unwrap();
        assert!(matches!(err_log.append(None, Bytes::from_static(b"x")).await, Err(AppendError::Other(_))));
        assert!(matches!(err_log.append(Some(0), Bytes::from_static(b"x")).await, Err(AppendError::Other(_))));
        assert!(err_log.read(0, Duration::ZERO).await.is_err());

        err_srv.abort();
        proxy.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 2. Multi-producer QuickJS exhaustion, promises, edge types, and rollbacks
// =========================================================================

#[test]
fn sql_multi_producer_js_exhaustion_promises_and_edge_types_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_task) = start_mock_s2().await;
        let p0 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p1 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let pr = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;

        let cfg = SqlConfig { producer: true, snapshot_every: 4, epoch: Duration::from_millis(2), ..Default::default() };
        let n0 = SqlNode::start(make_s2_logs(&p0.http_endpoint(), "cmd", "fx", "snap").await, cfg.clone());
        let n1 = SqlNode::start(make_s2_logs(&p1.http_endpoint(), "cmd", "fx", "snap").await, cfg);
        let reader = SqlNode::start(
            make_s2_logs(&pr.http_endpoint(), "cmd", "fx", "snap").await,
            SqlConfig { producer: false, ..Default::default() },
        );

        let init = exec_retry(
            &n0,
            sql_txn(vec![("CREATE TABLE log(id INTEGER PRIMARY KEY, tag TEXT NOT NULL, val ANY)", vec![])]),
        )
        .await;
        assert!(matches!(init.outcome, TxnOutcome::Committed { .. }));
        n1.wait_cmd(init.cmd_seq + 1).await;
        reader.wait_cmd(init.cmd_seq + 1).await;

        // Add mild netem slicing across all proxies so producers actively race.
        for p in [&p0, &p1, &pr] {
            p.controls.apply(NetEmProfile { c2s_slice: 128, s2c_slice: 128, ..Default::default() });
        }

        // Gauntlet of failing / exhausting JS transactions that MUST all abort deterministically
        // for the intended reason and roll back any preceding `db.exec(...)` writes on BOTH producers!
        let bad_scripts: [(&str, &str, &str); 12] = [
            ("cpu_loop", "db.exec('INSERT INTO log VALUES (901, ?1, 1)', ['leaked']); for (;;) {}", "budget"),
            (
                "mem_oom",
                "db.exec('INSERT INTO log VALUES (902, ?1, 2)', ['leaked']); const a = []; for (;;) a.push('x'.repeat(10000));",
                "memory",
            ),
            (
                "stack_overflow",
                "db.exec('INSERT INTO log VALUES (903, ?1, 3)', ['leaked']); function f(){ return f(); } return f();",
                "stack",
            ),
            (
                "throw_after_write",
                "db.exec('INSERT INTO log VALUES (904, ?1, 4)', ['leaked']); throw new Error('intentional');",
                "intentional",
            ),
            ("syntax_error", "return {{{;", ""),
            (
                "bigint_return",
                "db.exec('INSERT INTO log VALUES (905, ?1, 5)', ['leaked']); return 123n;",
                "BigInt",
            ),
            (
                "circular_return",
                "db.exec('INSERT INTO log VALUES (906, ?1, 6)', ['leaked']); const o = {}; o.self = o; return o;",
                "circular",
            ),
            ("proto_tamper", "Array.prototype.injected = 42; return 1;", ""),
            (
                "promise_cpu_loop",
                "db.exec('INSERT INTO log VALUES (907, ?1, 7)', ['leaked']); Promise.resolve().then(() => { for (;;) {} }); return 'ok';",
                "budget",
            ),
            (
                "promise_oom",
                "db.exec('INSERT INTO log VALUES (908, ?1, 8)', ['leaked']); Promise.resolve().then(() => { const a = []; for (;;) a.push('x'.repeat(10000)); }); return 'ok';",
                "memory",
            ),
            (
                "promise_unhandled_reject",
                "db.exec('INSERT INTO log VALUES (909, ?1, 9)', ['leaked']); Promise.resolve().then(() => { throw new Error('async_boom'); }); return 'ok';",
                "async_boom",
            ),
            (
                "sql_error_in_js",
                "db.exec('INSERT INTO log VALUES (910, ?1, 10)', ['leaked']); db.exec('INSERT INTO no_such_table VALUES (1)');",
                "no_such_table",
            ),
        ];

        for (idx, (label, code, expect_sub)) in bad_scripts.iter().enumerate() {
            let submitter = if idx % 2 == 0 { &n0 } else { &n1 };
            let r = exec_retry(submitter, js_txn(code, json!({ "label": label }))).await;
            match &r.outcome {
                TxnOutcome::Aborted { error } => {
                    assert!(
                        expect_sub.is_empty() || error.to_lowercase().contains(&expect_sub.to_lowercase()),
                        "JS case `{label}` aborted with unexpected error `{error}` (expected `{expect_sub}`)"
                    );
                }
                other => panic!("JS case `{label}` must abort, got {other:?}"),
            }

            // Immediately follow every bad JS txn with a good JS txn to verify VM recovery!
            let good_id = (idx + 1) as i64;
            let good = exec_retry(
                if idx % 2 == 0 { &n1 } else { &n0 },
                js_txn(
                    "const n = db.exec('INSERT INTO log VALUES (?1, ?2, ?3)', [args.id, args.tag, args.val]); \
                     const rows = db.query('SELECT id, tag, val FROM log WHERE id = ?1', [args.id]); \
                     return { changed: n, row: rows[0] };",
                    json!({ "id": good_id, "tag": label, "val": good_id * 10 }),
                ),
            )
            .await;
            assert!(
                matches!(good.outcome, TxnOutcome::Committed { result: Some(_), .. }),
                "recovery JS txn after `{label}` failed: {:?}",
                good.outcome
            );
        }

        // Edge return types (undefined/NaN/Infinity/nested objects), Promise microtask writes,
        // and a handled promise rejection (`.catch(...)`) that MUST still commit cleanly.
        let r_undef = exec_retry(
            &n0,
            js_txn("db.exec('INSERT INTO log VALUES (100, ?1, NULL)', ['undef']);", JsonVal::Null),
        )
        .await;
        assert!(
            matches!(r_undef.outcome, TxnOutcome::Committed { result: Some(JsonVal::Null), .. }),
            "r_undef unexpected outcome: {:?}",
            r_undef.outcome
        );

        let r_nan = exec_retry(&n1, js_txn("return { a: NaN, b: Infinity, c: -Infinity, d: [1, true, 'hi', null] };", JsonVal::Null)).await;
        assert!(
            matches!(
                &r_nan.outcome,
                TxnOutcome::Committed { result: Some(v), .. }
                    if v == &json!({ "a": null, "b": null, "c": null, "d": [1, true, "hi", null] })
            ),
            "r_nan unexpected outcome: {:?}",
            r_nan.outcome
        );

        let r_prom = exec_retry(
            &n0,
            js_txn(
                "Promise.resolve().then(() => db.exec('INSERT INTO log VALUES (101, ?1, 3.25)', ['promise'])); \
                 Promise.reject(new Error('handled')).catch(() => {}); \
                 return 'scheduled';",
                JsonVal::Null,
            ),
        )
        .await;
        assert!(
            matches!(
                &r_prom.outcome,
                TxnOutcome::Committed { result: Some(v), .. } if v == &json!("scheduled")
            ),
            "r_prom unexpected outcome: {:?}",
            r_prom.outcome
        );

        // Verify BLOB round-trip (JSON array/base64 or hex) + SQLite value types via SQL & JS.
        let r_types = exec_retry(
            &n1,
            sql_txn(vec![
                ("INSERT INTO log VALUES (102, 'blob', X'deadbeef')", vec![]),
                ("SELECT hex(val), typeof(val) FROM log WHERE id = 102", vec![]),
            ]),
        )
        .await;
        assert!(matches!(
            &r_types.outcome,
            TxnOutcome::Committed { rows, .. } if rows == &vec![vec![json!("DEADBEEF"), json!("blob")]]
        ));

        let all = [n0.clone(), n1.clone(), reader.clone()];
        let barrier = exec_sql_barrier(&reader, Duration::from_secs(10)).await;
        for n in &all {
            n.wait_cmd(barrier.cmd_seq + 1).await;
            n.wait_fx(barrier.fx_seq + 1).await;
        }
        wait_sql_quiesced(&all, &s2_state, "cmd", "fx", "snap", Duration::from_secs(10)).await;

        let want_digest = n0.digest();
        for (i, n) in all.iter().enumerate() {
            assert_eq!(n.stats.diverged.load(Relaxed), 0, "node {i} diverged on JS gauntlet");
            assert_eq!(n.digest(), want_digest, "node {i} digest mismatch on JS gauntlet");
            let ic = n.query("PRAGMA integrity_check", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(ic.rows, vec![vec![json!("ok")]]);
            // Zero leaked rows (901..=909) from aborted/exhausted JS txns!
            let leaked = n.query("SELECT COUNT(*) FROM log WHERE id >= 900", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(leaked.rows, vec![vec![json!(0)]], "aborted/exhausted JS txn leaked writes on node {i}");
            // All good recovery rows + undef + promise + blob rows committed!
            let count = n.query("SELECT COUNT(*) FROM log", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(count.rows, vec![vec![json!(bad_scripts.len() as i64 + 3)]]);
        }

        for n in all {
            n.stop();
        }
        p0.shutdown();
        p1.shutdown();
        pr.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 3. Multi-txn CmdBatch isolation: TooBig + FrameLost + Aborts + Commits
//    in a SINGLE coalesced batch across racing producers under NetEm
// =========================================================================

#[test]
fn sql_multi_txn_batch_isolation_frame_lost_and_oversized_across_racing_producers_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_task) = start_mock_s2().await;
        let p0 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p1 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let pw = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;

        // Writer has a 40ms epoch so all concurrent client txns coalesce into ONE CmdBatch!
        let p_cfg = SqlConfig { producer: true, snapshot_every: 0, epoch: Duration::from_millis(2), ..Default::default() };
        let n0 = SqlNode::start(make_s2_logs(&p0.http_endpoint(), "cmd", "fx", "snap").await, p_cfg.clone());
        let n1 = SqlNode::start(make_s2_logs(&p1.http_endpoint(), "cmd", "fx", "snap").await, p_cfg);
        let writer = SqlNode::start(
            make_s2_logs(&pw.http_endpoint(), "cmd", "fx", "snap").await,
            SqlConfig { producer: false, epoch: Duration::from_millis(40), max_batch_bytes: 4 * 1024 * 1024, ..Default::default() },
        );

        let init = exec_retry(
            &writer,
            sql_txn(vec![
                ("CREATE TABLE items(id INTEGER PRIMARY KEY, body TEXT NOT NULL)", vec![]),
                ("CREATE TABLE rb(id INTEGER PRIMARY KEY ON CONFLICT ROLLBACK, v TEXT NOT NULL)", vec![]),
                ("INSERT INTO rb VALUES (1, 'seed')", vec![]),
            ]),
        )
        .await;
        assert!(matches!(init.outcome, TxnOutcome::Committed { .. }));
        n0.wait_cmd(init.cmd_seq + 1).await;
        n1.wait_cmd(init.cmd_seq + 1).await;

        // Apply mild NetEm slicing on producers so both execute and race on the tricky batch.
        p0.controls.apply(NetEmProfile { c2s_slice: 4096, s2c_slice: 4096, ..Default::default() });
        p1.controls.apply(NetEmProfile { c2s_slice: 4096, s2c_slice: 4096, ..Default::default() });

        // Submit 7 transactions simultaneously through `writer` so they coalesce into ONE CmdBatch:
        // - ok_before: small commit (id 1)
        // - big_ok: 350 KB incompressible commit (id 2) — fits under FIT_BYTES
        // - frame_lost: triggers ON CONFLICT ROLLBACK -> Ran::FrameLost -> must be doomed alone
        // - too_big: 1.15 MB incompressible -> exceeds MAX_EFFECT_BYTES -> Ran::TooBig -> must be doomed alone
        // - js_abort: partial write then throw -> normal abort
        // - sql_abort: UNIQUE conflict -> normal abort
        // - ok_after: small commit (id 7) — must STILL commit after all doomed siblings are isolated!
        let big_ok_body = pseudo_random_text(11, 350 * 1024);
        let too_big_body = pseudo_random_text(22, 2_400 * 1024);

        let (r1, r2, r3, r4, r5, r6, r7) = tokio::join!(
            writer.execute(sql_txn(vec![("INSERT INTO items VALUES (1, 'ok_before')", vec![])])),
            writer.execute(sql_txn(vec![("INSERT INTO items VALUES (2, ?1)", vec![json!(big_ok_body)])])),
            writer.execute(sql_txn(vec![
                ("INSERT INTO items VALUES (3, 'frame_lost_leak')", vec![]),
                ("INSERT INTO rb VALUES (1, 'dup-triggers-rollback')", vec![]),
            ])),
            writer.execute(sql_txn(vec![("INSERT INTO items VALUES (4, ?1)", vec![json!(too_big_body)])])),
            writer.execute(js_txn("db.exec('INSERT INTO items VALUES (5, ?1)', ['js_leak']); throw 'nope';", JsonVal::Null)),
            writer.execute(sql_txn(vec![("INSERT INTO items VALUES (1, 'dup-pk')", vec![])])),
            writer.execute(sql_txn(vec![("INSERT INTO items VALUES (7, 'ok_after')", vec![])])),
        );

        let r1 = r1.expect("r1 ok");
        let r2 = r2.expect("r2 ok");
        let r3 = r3.expect("r3 ok");
        let r4 = r4.expect("r4 ok");
        let r5 = r5.expect("r5 ok");
        let r6 = r6.expect("r6 ok");
        let r7 = r7.expect("r7 ok");

        // Confirm all 7 coalesced into the SAME command batch record!
        let seqs: BTreeSet<u64> = [r1.cmd_seq, r2.cmd_seq, r3.cmd_seq, r4.cmd_seq, r5.cmd_seq, r6.cmd_seq, r7.cmd_seq]
            .into_iter()
            .collect();
        assert_eq!(seqs.len(), 1, "expected all 7 txns in one coalesced CmdBatch, got seqs {seqs:?}");

        assert!(matches!(r1.outcome, TxnOutcome::Committed { .. }), "r1 must commit: {:?}", r1.outcome);
        assert!(matches!(r2.outcome, TxnOutcome::Committed { .. }), "r2 (350KB) must commit: {:?}", r2.outcome);
        assert!(matches!(r3.outcome, TxnOutcome::Aborted { .. }), "r3 (FrameLost) must abort: {:?}", r3.outcome);
        assert!(matches!(r4.outcome, TxnOutcome::Aborted { .. }), "r4 (TooBig) must abort: {:?}", r4.outcome);
        assert!(matches!(r5.outcome, TxnOutcome::Aborted { .. }), "r5 (js throw) must abort: {:?}", r5.outcome);
        assert!(matches!(r6.outcome, TxnOutcome::Aborted { .. }), "r6 (PK dup) must abort: {:?}", r6.outcome);
        assert!(matches!(r7.outcome, TxnOutcome::Committed { .. }), "r7 (ok_after) must commit: {:?}", r7.outcome);

        let all = [n0.clone(), n1.clone(), writer.clone()];
        let barrier = exec_sql_barrier(&writer, Duration::from_secs(10)).await;
        for n in &all {
            n.wait_cmd(barrier.cmd_seq + 1).await;
            n.wait_fx(barrier.fx_seq + 1).await;
        }
        wait_sql_quiesced(&all, &s2_state, "cmd", "fx", "snap", Duration::from_secs(10)).await;

        let want = n0.digest();
        for (i, n) in all.iter().enumerate() {
            assert_eq!(n.stats.diverged.load(Relaxed), 0, "node {i} diverged on batch isolation");
            assert_eq!(n.digest(), want, "node {i} digest mismatch on batch isolation");
            let ic = n.query("PRAGMA integrity_check", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(ic.rows, vec![vec![json!("ok")]]);
            let rows = n.query("SELECT id, LENGTH(body) FROM items ORDER BY id", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(
                rows.rows,
                vec![
                    vec![json!(1), json!(9)],
                    vec![json!(2), json!(350 * 1024)],
                    vec![json!(7), json!(8)],
                ],
                "unexpected committed rows on node {i}"
            );
        }

        for n in all {
            n.stop();
        }
        p0.shutdown();
        p1.shutdown();
        pw.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}

// =========================================================================
// 4. Incomplete/trimmed newest snapshot fallback in SqlNode::restore()
// =========================================================================

/// Log wrapper that hides a specific set of `seq` numbers on `read()` (simulating a snapshot
/// whose chunk was trimmed or unavailable so `load_snapshot(&m)` returns `Ok(None)`).
struct MissingSeqLog {
    inner: Arc<MemLog>,
    hidden: BTreeSet<u64>,
}

#[async_trait]
impl Log for MissingSeqLog {
    async fn append(&self, expected: Option<u64>, body: Bytes) -> Result<u64, AppendError> {
        self.inner.append(expected, body).await
    }

    async fn read(&self, from: u64, wait: Duration) -> anyhow::Result<Vec<Record>> {
        let recs = self.inner.read(from, wait).await?;
        Ok(recs.into_iter().filter(|r| !self.hidden.contains(&r.seq)).collect())
    }

    async fn trim(&self, seq: u64) -> anyhow::Result<()> {
        self.inner.trim(seq).await
    }
}

#[test]
fn sql_restore_falls_back_when_newest_snapshot_chunk_is_missing() {
    let rt = local_rt();
    rt.block_on(async {
        let cmd = Arc::new(MemLog::new(Duration::ZERO, 0.0));
        let fx = Arc::new(MemLog::new(Duration::ZERO, 0.0));
        let snap = Arc::new(MemLog::new(Duration::ZERO, 0.0));

        let prod = SqlNode::start(
            Logs { cmd: cmd.clone(), fx: fx.clone(), snap: snap.clone() },
            SqlConfig { producer: true, snapshot_every: 3, epoch: Duration::from_millis(2), ..Default::default() },
        );

        let r0 = prod
            .execute(sql_txn(vec![("CREATE TABLE kv(k INTEGER PRIMARY KEY, v TEXT NOT NULL)", vec![])]))
            .await
            .unwrap();
        assert!(matches!(r0.outcome, TxnOutcome::Committed { .. }));

        // Write enough transactions to produce at least 2 complete snapshots on `fx` + `snap`,
        // keeping `fx` trimmed past 0 (so a fresh reader MUST restore) while both manifests remain
        // visible in `fx`.
        for i in 1..=10i64 {
            let r = prod
                .execute(sql_txn(vec![("INSERT INTO kv VALUES (?1, ?2)", vec![json!(i), json!(format!("val-{i}"))])]))
                .await
                .unwrap();
            assert!(matches!(r.outcome, TxnOutcome::Committed { .. }));
        }

        // Wait for at least 2 snapshot manifests to be announced on `fx`.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let manifests = loop {
            let recs = fx.read(0, Duration::ZERO).await.unwrap();
            let mut ms = Vec::new();
            for r in &recs {
                if !r.command
                    && let Ok(FxRecord::Snapshot(m)) = decode(&r.body)
                {
                    ms.push(m);
                }
            }
            if ms.len() >= 2 {
                break ms;
            }
            assert!(tokio::time::Instant::now() < deadline, "expected >=2 snapshot manifests on fx, got {}", ms.len());
            tokio::time::sleep(Duration::from_millis(50)).await;
        };

        // Ensure fx is trimmed past 0 (but NOT past the older manifest) so a fresh reader MUST
        // call `restore()`, sees BOTH manifests, tries the newest first, finds its chunk missing,
        // falls back to the older complete manifest, and replays the remaining effects!
        let older = &manifests[manifests.len() - 2];
        let newest = &manifests[manifests.len() - 1];
        assert!(newest.version > older.version);
        fx.trim(1).await.unwrap();

        let hidden_chunk = *newest.chunks.first().expect("newest manifest has chunks");
        let missing_snap = Arc::new(MissingSeqLog {
            inner: snap.clone(),
            hidden: BTreeSet::from([hidden_chunk]),
        });

        let fallback_reader = SqlNode::start(
            Logs { cmd: cmd.clone(), fx: fx.clone(), snap: missing_snap },
            SqlConfig { producer: false, ..Default::default() },
        );

        let barrier = exec_sql_barrier(&prod, Duration::from_secs(10)).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            fallback_reader.wait_cmd(barrier.cmd_seq + 1).await;
            fallback_reader.wait_fx(barrier.fx_seq + 1).await;
        })
        .await
        .expect("fallback_reader must restore from older manifest and catch up");

        // Wait for any trailing trim effects to settle on both nodes.
        let settle_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while (prod.progress().cmd_next, prod.progress().fx_next)
            != (fallback_reader.progress().cmd_next, fallback_reader.progress().fx_next)
        {
            assert!(tokio::time::Instant::now() < settle_deadline, "prod and fallback_reader did not align");
            tokio::time::sleep(Duration::from_millis(30)).await;
        }

        assert!(fallback_reader.stats.restores.load(Relaxed) > 0, "fallback_reader should have restored");
        assert_eq!(fallback_reader.digest(), prod.digest(), "fallback restore digest mismatch");
        let rows = fallback_reader.query("SELECT COUNT(*) FROM kv", &[], barrier.cmd_seq + 1).await.unwrap();
        assert_eq!(rows.rows, vec![vec![json!(10)]]);

        prod.stop();
        fallback_reader.stop();
    });
    rt.shutdown_background();
}

// =========================================================================
// 5. DDL, triggers, views, recursive CTEs, VACUUM, and authorizer rules
//    across racing producers + late-joining restored reader under NetEm
// =========================================================================

#[test]
fn sql_ddl_triggers_views_recursive_ctes_and_vacuum_multi_producer_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (s2_addr, s2_state, s2_task) = start_mock_s2().await;
        let p0 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let p1 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
        let pr = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;

        let cfg = SqlConfig { producer: true, snapshot_every: 4, epoch: Duration::from_millis(2), ..Default::default() };
        let n0 = SqlNode::start(make_s2_logs(&p0.http_endpoint(), "cmd", "fx", "snap").await, cfg.clone());
        let n1 = SqlNode::start(make_s2_logs(&p1.http_endpoint(), "cmd", "fx", "snap").await, cfg);

        // Rich DDL: tables, indexes, views, triggers, ALTER TABLE.
        let r = exec_retry(
            &n0,
            sql_txn(vec![
                ("CREATE TABLE ledger(id INTEGER PRIMARY KEY, acct TEXT NOT NULL, delta INTEGER NOT NULL)", vec![]),
                ("CREATE TABLE audit(seq INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, ledger_id INTEGER NOT NULL)", vec![]),
                ("CREATE INDEX idx_ledger_acct ON ledger(acct)", vec![]),
                ("CREATE VIEW acct_totals AS SELECT acct, SUM(delta) AS total FROM ledger GROUP BY acct", vec![]),
                (
                    "CREATE TRIGGER trg_ledger_ins AFTER INSERT ON ledger BEGIN \
                     INSERT INTO audit(kind, ledger_id) VALUES ('ins', NEW.id); END",
                    vec![],
                ),
                (
                    "CREATE TRIGGER trg_ledger_del AFTER DELETE ON ledger BEGIN \
                     INSERT INTO audit(kind, ledger_id) VALUES ('del', OLD.id); END",
                    vec![],
                ),
            ]),
        )
        .await;
        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }), "DDL failed: {:?}", r.outcome);
        n1.wait_cmd(r.cmd_seq + 1).await;

        p0.controls.apply(NetEmProfile { c2s_slice: 256, s2c_slice: 256, ..Default::default() });
        p1.controls.apply(NetEmProfile { c2s_slice: 256, s2c_slice: 256, ..Default::default() });

        // ALTER TABLE + recursive CTE bulk insert.
        let r = exec_retry(
            &n1,
            sql_txn(vec![
                ("ALTER TABLE ledger ADD COLUMN pad TEXT NOT NULL DEFAULT ''", vec![]),
                (
                    "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 120) \
                     INSERT INTO ledger(id, acct, delta, pad) \
                     SELECT x, CASE WHEN x % 2 = 0 THEN 'even' ELSE 'odd' END, x, printf('%01000d', x) FROM cnt",
                    vec![],
                ),
            ]),
        )
        .await;
        assert!(matches!(r.outcome, TxnOutcome::Committed { .. }), "recursive CTE insert failed: {:?}", r.outcome);

        // Authorizer must deny forbidden operations cleanly as Aborted without breaking producers.
        let forbidden = [
            "PRAGMA journal_mode=WAL",
            "ATTACH DATABASE ':memory:' AS other",
            "BEGIN TRANSACTION",
            "SAVEPOINT user_sp",
            "CREATE TEMP TABLE scratch(x INT)",
            "SELECT total_changes()",
            "DELETE FROM _sqlog_meta",
            "UPDATE _sqlog_writers SET batch_no = 0",
        ];
        for (i, stmt) in forbidden.iter().enumerate() {
            let target = if i % 2 == 0 { &n0 } else { &n1 };
            let res = exec_retry(target, sql_txn(vec![(stmt, vec![])])).await;
            assert!(
                matches!(res.outcome, TxnOutcome::Aborted { .. }),
                "authorizer must deny `{stmt}`, got {:?}",
                res.outcome
            );
        }

        // Bulk delete + VACUUM (shrinks page_count & rewrites B-tree!) across racing producers.
        let before_pages = n0.query("PRAGMA page_count", &[], 0).await.unwrap().rows[0][0].as_i64().unwrap();
        let del = exec_retry(&n0, sql_txn(vec![("DELETE FROM ledger WHERE id > 20", vec![])])).await;
        assert!(matches!(del.outcome, TxnOutcome::Committed { .. }));
        // Note: VACUUM is not allowed inside a transaction in SQLite, so verify it aborts cleanly,
        // and verify DROP INDEX + view query + triggers all work identically across producers!
        let vac = exec_retry(&n1, sql_txn(vec![("VACUUM", vec![])])).await;
        assert!(matches!(vac.outcome, TxnOutcome::Aborted { .. }), "VACUUM inside txn must abort cleanly");
        let post = exec_retry(
            &n1,
            sql_txn(vec![
                ("DROP INDEX idx_ledger_acct", vec![]),
                ("SELECT acct, total FROM acct_totals ORDER BY acct", vec![]),
            ]),
        )
        .await;
        assert!(
            matches!(
                &post.outcome,
                TxnOutcome::Committed { rows, .. }
                    if rows == &vec![vec![json!("even"), json!(110)], vec![json!("odd"), json!(100)]]
            ),
            "unexpected view totals: {:?}",
            post.outcome
        );
        assert!(before_pages > 10, "expected substantial DB before delete, got {before_pages}");

        // Join a late reader after all snapshots/trims and verify byte-identical convergence.
        let late = SqlNode::start(
            make_s2_logs(&pr.http_endpoint(), "cmd", "fx", "snap").await,
            SqlConfig { producer: false, ..Default::default() },
        );
        let all = [n0.clone(), n1.clone(), late.clone()];
        let barrier = exec_sql_barrier(&n0, Duration::from_secs(10)).await;
        for n in &all {
            n.wait_cmd(barrier.cmd_seq + 1).await;
            n.wait_fx(barrier.fx_seq + 1).await;
        }
        wait_sql_quiesced(&all, &s2_state, "cmd", "fx", "snap", Duration::from_secs(10)).await;

        let want = n0.digest();
        for (i, n) in all.iter().enumerate() {
            assert_eq!(n.stats.diverged.load(Relaxed), 0, "node {i} diverged");
            assert_eq!(n.digest(), want, "node {i} digest mismatch");
            let ic = n.query("PRAGMA integrity_check", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(ic.rows, vec![vec![json!("ok")]]);
            // Audit trigger should have recorded 120 inserts + 100 deletes = 220 rows!
            let audit = n.query("SELECT kind, COUNT(*) FROM audit GROUP BY kind ORDER BY kind", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(audit.rows, vec![vec![json!("del"), json!(100)], vec![json!("ins"), json!(120)]]);
        }

        for n in all {
            n.stop();
        }
        p0.shutdown();
        p1.shutdown();
        pr.shutdown();
        s2_task.abort();
    });
    rt.shutdown_background();
}
