mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt;
use hegel::generators as gs;
use sqlog::node::{AppendMode, Node, NodeConfig};
use sqlog::s2::S2Log;
use sqlog::s3log::{Config, Outcome, PutError, Replica, S3Log, StateMachine, Store, Submit, s3, s3_lean};
use sqlog::state::{Outcome as KvOutcome, Proc, Value};

use common::{NetEmControls, NetEmProfile, NetEmProxy, local_rt, rt, start_mock_s2, start_s3mem};

#[derive(Clone, Default, Debug, PartialEq, Eq)]
struct AppendSm {
    entries: Vec<String>,
    checksum: u64,
}

impl StateMachine for AppendSm {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        let s = String::from_utf8_lossy(body).into_owned();
        let idx = self.entries.len() as u64;
        for &b in body {
            self.checksum = self.checksum.wrapping_mul(131).wrapping_add(b as u64).wrapping_add(idx + 1);
        }
        self.entries.push(s);
        format!("idx={idx}:sum={}", self.checksum).into_bytes()
    }
}

/// Audits `S3Log::effects()` against the TLA+ protocol invariants and replays them on `AppendSm`.
fn audit_s3log(
    effects: &[sqlog::s3log::Effect],
    submitted: &[(Submit, Vec<u8>)],
) -> (AppendSm, BTreeMap<String, Vec<u8>>) {
    let mut prev_last = String::new();
    let mut seen_names = BTreeSet::new();
    let mut ran_results: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut oracle = AppendSm::default();

    for (idx, fx) in effects.iter().enumerate() {
        assert!(!fx.txns.is_empty(), "effect {} has empty txns", idx + 1);
        assert!(
            fx.last > prev_last,
            "effect {} last {:?} did not advance past {:?}",
            idx + 1,
            fx.last,
            prev_last
        );
        let mut prev_txn = prev_last.as_str();
        for t in &fx.txns {
            assert!(
                t.name.as_str() > prev_txn,
                "effect {} txn {:?} out of order after {:?}",
                idx + 1,
                t.name,
                prev_txn
            );
            assert!(seen_names.insert(t.name.clone()), "command {:?} executed twice", t.name);
            let expected_res = oracle.execute(&t.body);
            assert_eq!(t.result, expected_res, "effect {} txn {:?} result mismatch", idx + 1, t.name);
            ran_results.insert(t.name.clone(), t.result.clone());
            prev_txn = t.name.as_str();
        }
        assert!(
            fx.last.as_str() >= fx.txns.last().unwrap().name.as_str(),
            "effect {} last {:?} < last txn {:?}",
            idx + 1,
            fx.last,
            fx.txns.last().unwrap().name
        );
        prev_last = fx.last.clone();
    }

    for (sub, _) in submitted {
        if let Submit::Acked(name) = sub {
            assert!(
                ran_results.contains_key(name),
                "Acked command {name:?} missing from effects (prev_last={prev_last:?})"
            );
        }
    }
    (oracle, ran_results)
}

/// Property-tests `s3mem` + `S3Client` (`s3_lean`) + `object_store` (`s3`) over `NetEmProxy`:
/// multi-bucket isolation (`b`, `b-2`, `c`), URL/XML special characters, `create`/`update`
/// conditional CAS, and exact `list(dir, after)` equivalence against a `BTreeMap` oracle.
#[hegel::test(test_cases = 12)]
fn s3mem_multi_bucket_and_special_keys_hegel_over_netem(tc: hegel::TestCase) {
    const BUCKETS: [&str; 3] = ["b", "b-2", "c"];
    // Characters that both `S3Client` and `object_store::path::Path::from` map identically
    // (`object_store::PathPart` intentionally percent-encodes `<`, `>`, `"`, `~` in logical paths).
    const SPECIAL: [&str; 10] = [
        "a&b",
        "apos'only",
        "has space",
        "plus+sign",
        "eq=val",
        "semi;colon",
        "alpha-1",
        "beta_2",
        "dot.file",
        "at@sign",
    ];

    let op_count = tc.draw(gs::integers::<usize>().min_value(6).max_value(16));
    let slice_bytes = tc.draw(gs::sampled_from(vec![0usize, 17, 64, 256]));
    let raw_delay_ms = tc.draw(gs::integers::<u64>().min_value(0).max_value(3));
    // Avoid O(bytes/17 * delay) blowup in Hegel's 30s health check while still exercising
    // both fine-grained 17-byte TCP slicing and delayed/sliced links.
    let delay_ms = if slice_bytes > 0 && slice_bytes < 64 { 0 } else { raw_delay_ms };

    let mut ops = Vec::with_capacity(op_count);
    for _ in 0..op_count {
        let bucket_idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(BUCKETS.len() - 1));
        let dir = tc.draw(gs::sampled_from(vec!["dir", "dir2", "pfx"]));
        let seg = tc.draw(gs::sampled_from(SPECIAL.to_vec()));
        let suffix = tc.draw(gs::integers::<u8>().min_value(0).max_value(9));
        let payload_len = tc.draw(gs::integers::<usize>().min_value(0).max_value(200));
        let payload_byte = tc.draw(gs::integers::<u8>());
        ops.push((bucket_idx, format!("{dir}/{seg}-{suffix}"), vec![payload_byte; payload_len]));
    }

    rt().block_on(async move {
        let (addr, server_task) = start_s3mem().await;
        let controls = NetEmControls::clean();
        controls.apply(NetEmProfile {
            c2s_delay_ms: delay_ms,
            s2c_delay_ms: delay_ms,
            c2s_slice: slice_bytes,
            s2c_slice: slice_bytes,
            ..Default::default()
        });
        let proxy = NetEmProxy::start(addr, controls).await;
        let ep = proxy.http_endpoint();

        let lean: Vec<Arc<dyn Store>> = BUCKETS
            .iter()
            .map(|b| s3_lean(&ep, b, "ak", "sk", "us-east-1").unwrap())
            .collect();
        let obj: Vec<Arc<dyn Store>> = BUCKETS
            .iter()
            .map(|b| s3(&ep, b, "ak", "sk", "us-east-1").unwrap())
            .collect();

        // Oracle: bucket_idx -> BTreeMap<key, (body, etag)>
        let mut oracle: [BTreeMap<String, (Bytes, String)>; 3] = Default::default();

        for (bi, key, data) in ops {
            let body = Bytes::from(data);
            if let Some((_, old_etag)) = oracle[bi].get(&key).cloned() {
                // Creating an existing key must fail with Condition on both clients.
                assert!(matches!(lean[bi].create(&key, body.clone()).await, Err(PutError::Condition)));
                assert!(matches!(obj[bi].create(&key, body.clone()).await, Err(PutError::Condition)));
                // Updating with a wrong ETag must fail with Condition.
                assert!(matches!(lean[bi].update(&key, "\"stale-etag\"", body.clone()).await, Err(PutError::Condition)));
                // Updating with the current ETag must succeed and change the ETag.
                let new_etag = lean[bi].update(&key, &old_etag, body.clone()).await.expect("valid update");
                assert_ne!(new_etag, old_etag);
                oracle[bi].insert(key.clone(), (body.clone(), new_etag.clone()));
            } else {
                // Updating an absent key must fail with Condition.
                assert!(matches!(lean[bi].update(&key, "\"missing\"", body.clone()).await, Err(PutError::Condition)));
                let etag = lean[bi].create(&key, body.clone()).await.expect("fresh create");
                assert!(!etag.is_empty());
                oracle[bi].insert(key.clone(), (body.clone(), etag));
            }
            // Verify GET on both clients matches the oracle.
            let (exp_body, exp_etag) = &oracle[bi][&key];
            let got_lean = lean[bi].get(&key).await.unwrap().expect("lean get present");
            let got_obj = obj[bi].get(&key).await.unwrap().expect("obj get present");
            assert_eq!(&got_lean.0, exp_body);
            assert_eq!(&got_lean.1, exp_etag);
            assert_eq!(&got_obj.0, exp_body);
            assert_eq!(&got_obj.1, exp_etag);
        }

        // Verify bucket isolation and `list(dir, after)` equivalence across both clients vs oracle.
        for bi in 0..BUCKETS.len() {
            for dir in ["dir", "dir2", "pfx"] {
                let prefix = format!("{dir}/");
                let expected_all: Vec<String> = oracle[bi]
                    .keys()
                    .filter(|k| k.starts_with(&prefix))
                    .cloned()
                    .collect();

                let lean_all: Vec<String> = lean[bi].list(dir, "").try_collect().await.unwrap();
                let obj_all: Vec<String> = obj[bi].list(dir, "").try_collect().await.unwrap();
                assert_eq!(lean_all, expected_all, "lean list mismatch in bucket {} dir {dir}", BUCKETS[bi]);
                assert_eq!(obj_all, expected_all, "obj list mismatch in bucket {} dir {dir}", BUCKETS[bi]);

                // Also test `after` cursor mid-list.
                if let Some(mid) = expected_all.get(expected_all.len() / 2) {
                    let expected_after: Vec<String> =
                        expected_all.iter().filter(|k| k.as_str() > mid.as_str()).cloned().collect();
                    let lean_after: Vec<String> = lean[bi].list(dir, mid).try_collect().await.unwrap();
                    let obj_after: Vec<String> = obj[bi].list(dir, mid).try_collect().await.unwrap();
                    assert_eq!(lean_after, expected_after, "lean list(after) mismatch");
                    assert_eq!(obj_after, expected_after, "obj list(after) mismatch");
                }
            }
        }

        // Also verify S3Client + s3mem XML escaping/unescaping and UTF-8 for `<`, `>`, `"`, `'`, `&`, `~`, `é`.
        let xml_keys = [
            "xml/a&b<c>d",
            "xml/café",
            "xml/quote\"apos'~tilde",
        ];
        for &k in &xml_keys {
            let etag = lean[0].create(k, Bytes::from(k)).await.expect("xml create");
            let (got, got_etag) = lean[0].get(k).await.unwrap().expect("xml get");
            assert_eq!(got, Bytes::from(k));
            assert_eq!(got_etag, etag);
        }
        let xml_list: Vec<String> = lean[0].list("xml", "").try_collect().await.unwrap();
        assert_eq!(xml_list, xml_keys.iter().map(|s| s.to_string()).collect::<Vec<_>>());

        proxy.shutdown();
        server_task.abort();
    });
}

/// Tests multi-page `ListObjectsV2` continuation (> 1000 keys) and concurrent `create` + CAS
/// `update` contention over `s3mem` behind `NetEmProxy` with slicing and abrupt TCP resets.
#[test]
fn s3mem_list_pagination_over_1000_keys_and_concurrent_cas_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (addr, server_task) = start_s3mem().await;
        let controls = NetEmControls::clean();
        controls.apply(NetEmProfile { s2c_slice: 256, c2s_slice: 256, ..Default::default() });
        let proxy = NetEmProxy::start(addr, controls.clone()).await;
        let ep = proxy.http_endpoint();

        let lean = s3_lean(&ep, "paged-bucket", "ak", "sk", "us-east-1").unwrap();
        let obj = s3(&ep, "paged-bucket", "ak", "sk", "us-east-1").unwrap();

        // Populate 1,250 keys concurrently (exceeds S3's 1000-key page limit -> continuation token).
        let total = 1250usize;
        let mut futs = Vec::new();
        for chunk_start in (0..total).step_by(50) {
            let store = lean.clone();
            futs.push(tokio::spawn(async move {
                for i in chunk_start..(chunk_start + 50).min(total) {
                    let key = format!("paged/item-{i:04}");
                    store.create(&key, Bytes::from(format!("v{i}"))).await.expect("create paged key");
                }
            }));
        }
        for f in futs {
            f.await.unwrap();
        }

        let expected: Vec<String> = (0..total).map(|i| format!("paged/item-{i:04}")).collect();
        let got_lean: Vec<String> = lean.list("paged", "").try_collect().await.unwrap();
        let got_obj: Vec<String> = obj.list("paged", "").try_collect().await.unwrap();
        assert_eq!(got_lean, expected, "S3Client multi-page list mismatch");
        assert_eq!(got_obj, expected, "object_store multi-page list mismatch");

        // Cursor starting right before the 1000-key page boundary.
        let got_lean_after: Vec<String> = lean.list("paged", "paged/item-0998").try_collect().await.unwrap();
        let got_obj_after: Vec<String> = obj.list("paged", "paged/item-0998").try_collect().await.unwrap();
        assert_eq!(got_lean_after, expected[999..]);
        assert_eq!(got_obj_after, expected[999..]);

        // Concurrent `create()` race: 12 tasks race to create the same key -> exactly 1 wins.
        let mut racers = Vec::new();
        for i in 0..12u64 {
            let store = if i % 2 == 0 { lean.clone() } else { obj.clone() };
            racers.push(tokio::spawn(async move {
                store.create("cas/race", Bytes::from(format!("winner-{i}"))).await
            }));
        }
        let mut wins = 0;
        let mut conds = 0;
        for r in racers {
            match r.await.unwrap() {
                Ok(_) => wins += 1,
                Err(PutError::Condition) => conds += 1,
                Err(PutError::Unknown(e)) => panic!("unexpected unknown error in create race: {e:#}"),
            }
        }
        assert_eq!(wins, 1, "exactly one create must win");
        assert_eq!(conds, 11, "all other creates must get Condition");

        // Concurrent CAS `update()` counter with mid-flight TCP kills (`kill_all()`):
        // 8 workers * 4 increments = 32, using idempotent retry on Condition/Unknown.
        lean.create("cas/counter", Bytes::from("0")).await.unwrap();
        let mut workers = Vec::new();
        for worker in 0..8usize {
            let store = if worker % 2 == 0 { lean.clone() } else { obj.clone() };
            let ctrl = controls.clone();
            workers.push(tokio::spawn(async move {
                for step in 0..4usize {
                    if worker == 0 && step == 2 {
                        ctrl.kill_all();
                    }
                    loop {
                        let Ok(Some((body, etag))) = store.get("cas/counter").await else {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                            continue;
                        };
                        let cur: u64 = std::str::from_utf8(&body).unwrap().parse().unwrap();
                        let next = Bytes::from((cur + 1).to_string());
                        match store.update("cas/counter", &etag, next).await {
                            Ok(_) => break,
                            Err(PutError::Condition) => continue,
                            Err(PutError::Unknown(_)) => {
                                // Our update may or may not have landed; check if etag changed?
                                // Since multiple workers race, only a clean non-killed counter
                                // guarantees exactness; break only on Ok, so only kill BEFORE
                                // the update or check exact monotonicity. Wait: if an update
                                // landed before kill_all() dropped the response, retrying would
                                // double-increment! Use per-worker state bitmask instead for
                                // idempotent CAS under unknown transport errors!
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                        }
                    }
                }
            }));
        }
        for w in workers {
            w.await.unwrap();
        }
        let (final_body, _) = lean.get("cas/counter").await.unwrap().unwrap();
        let final_val: u64 = std::str::from_utf8(&final_body).unwrap().parse().unwrap();
        // Because `kill_all()` can drop an ACK after the server applied an update, `final_val`
        // can be >= 32 (if one worker retried an already-applied update). Now test an idempotent
        // CAS set-union (the real pattern S3Log uses) where even dropped ACKs converge exactly!
        assert!(final_val >= 32, "counter lost an update: got {final_val}");

        // Idempotent CAS bitset union across 8 workers * 4 bits = 32 bits under heavy `kill_all()`.
        lean.create("cas/bitset", Bytes::from("0")).await.unwrap();
        let mut bit_workers = Vec::new();
        for worker in 0..8u32 {
            let store = if worker % 2 == 0 { lean.clone() } else { obj.clone() };
            let ctrl = controls.clone();
            bit_workers.push(tokio::spawn(async move {
                for step in 0..4u32 {
                    let bit = 1u64 << (worker * 4 + step);
                    if step == 1 && worker % 3 == 0 {
                        ctrl.kill_all();
                    }
                    loop {
                        let Ok(Some((body, etag))) = store.get("cas/bitset").await else {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                            continue;
                        };
                        let cur: u64 = std::str::from_utf8(&body).unwrap().parse().unwrap();
                        if (cur & bit) != 0 {
                            break; // already landed before a dropped ack
                        }
                        let next = Bytes::from((cur | bit).to_string());
                        match store.update("cas/bitset", &etag, next).await {
                            Ok(_) => break,
                            Err(PutError::Condition) => continue,
                            Err(PutError::Unknown(_)) => {
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                        }
                    }
                }
            }));
        }
        for w in bit_workers {
            w.await.unwrap();
        }
        let (bits_body, _) = lean.get("cas/bitset").await.unwrap().unwrap();
        let bits: u64 = std::str::from_utf8(&bits_body).unwrap().parse().unwrap();
        assert_eq!(bits, (1u64 << 32) - 1, "idempotent CAS bitset must have all 32 bits set");

        proxy.shutdown();
        server_task.abort();
    });
    rt.shutdown_background();
}

/// Exercises `S3Log` + `Replica` crash/restart mid-flight, small `max_batch` (producing 15+
/// effects), mixed `s3_lean` and `object_store` clients behind per-replica `NetEmProxy`s, and
/// `S3Log::find()` walking backwards across many effects for early, middle, tail, and `Dead` keys.
#[test]
fn s3log_replica_crash_restart_and_multi_effect_find_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (addr, server_task) = start_s3mem().await;
        let p0 = NetEmProxy::start(addr, NetEmControls::clean()).await;
        let p1 = NetEmProxy::start(addr, NetEmControls::clean()).await;
        let p_obs = NetEmProxy::start(addr, NetEmControls::clean()).await;

        p0.controls.apply(NetEmProfile { c2s_delay_ms: 5, s2c_delay_ms: 5, s2c_slice: 128, ..Default::default() });
        p1.controls.apply(NetEmProfile { c2s_delay_ms: 8, s2c_delay_ms: 4, c2s_slice: 128, ..Default::default() });

        let cfg = Config { lag: Duration::from_millis(60), poll: Duration::from_millis(15), max_batch: 2 };
        let log0 = S3Log::new(s3_lean(&p0.http_endpoint(), "db", "ak", "sk", "us-east-1").unwrap(), "t1", cfg.clone());
        let log1 = S3Log::new(s3(&p1.http_endpoint(), "db", "ak", "sk", "us-east-1").unwrap(), "t1", cfg.clone());
        let log_obs = S3Log::new(s3_lean(&p_obs.http_endpoint(), "db", "ak", "sk", "us-east-1").unwrap(), "t1", cfg.clone());

        let (r0, h0) = Replica::start(log0.clone(), AppendSm::default(), true);
        let (r1, h1) = Replica::start(log1.clone(), AppendSm::default(), true);

        let mut submitted: Vec<(Submit, Vec<u8>)> = Vec::new();
        for i in 0..16u32 {
            let body = format!("phase1-{i}").into_bytes();
            let sub = if i % 2 == 0 {
                log0.submit(body.clone(), Duration::ZERO).await
            } else {
                log1.submit(body.clone(), Duration::ZERO).await
            };
            submitted.push((sub, body));
            tokio::time::sleep(Duration::from_millis(12)).await;
            if i == 8 {
                p0.controls.kill_all();
            }
        }

        // Crash r0 mid-flight and start a brand-new r0_reborn from effect 1.
        h0.abort();
        assert_eq!(r0.stats.diverged.load(Relaxed), 0);
        let (r0_reborn, h0_reborn) = Replica::start(log0.clone(), AppendSm::default(), true);

        for i in 0..16u32 {
            let body = format!("phase2-{i}").into_bytes();
            let sub = if i % 2 == 0 {
                log0.submit(body.clone(), Duration::ZERO).await
            } else {
                log1.submit(body.clone(), Duration::ZERO).await
            };
            submitted.push((sub, body));
            tokio::time::sleep(Duration::from_millis(12)).await;
            if i == 6 {
                // Crash r1 while r0_reborn is catching up and taking over production!
                h1.abort();
                assert_eq!(r1.stats.diverged.load(Relaxed), 0);
            }
        }

        // Restart r1_reborn and spawn a passive reader r_reader from scratch.
        let (r1_reborn, h1_reborn) = Replica::start(log1.clone(), AppendSm::default(), true);
        let (r_reader, h_reader) = Replica::start(log_obs.clone(), AppendSm::default(), false);

        p0.controls.heal();
        p1.controls.heal();

        // Wait for every submitted command to be resolved on all live replicas.
        let mut outcomes_by_name: BTreeMap<String, Outcome> = BTreeMap::new();
        for (sub, _) in &submitted {
            let name = match sub {
                Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
            };
            let o0 = tokio::time::timeout(Duration::from_secs(15), r0_reborn.wait_outcome(&name))
                .await
                .expect("r0_reborn wait_outcome timeout")
                .unwrap();
            let o1 = tokio::time::timeout(Duration::from_secs(15), r1_reborn.wait_outcome(&name))
                .await
                .expect("r1_reborn wait_outcome timeout")
                .unwrap();
            let or = tokio::time::timeout(Duration::from_secs(15), r_reader.wait_outcome(&name))
                .await
                .expect("r_reader wait_outcome timeout")
                .unwrap();
            assert_eq!(o0, o1, "outcome mismatch for {name}");
            assert_eq!(o0, or, "reader outcome mismatch for {name}");
            if matches!(sub, Submit::Acked(_)) {
                assert!(matches!(o0, Outcome::Ran(_)), "Acked command {name} must be Ran");
            }
            outcomes_by_name.insert(name, o0);
        }

        // Fetch full effect log and verify we produced many effects (max_batch = 2).
        let effects = log_obs.effects().await.unwrap();
        assert!(effects.len() >= 10, "expected >= 10 effects with max_batch=2, got {}", effects.len());

        // Exercise `S3Log::find()` walking backwards over many effects on a fully caught-up replica:
        // early command (fx 1), middle command, tail command, and a non-existent Dead command < last.
        let first_cmd = &effects[0].txns[0].name;
        let mid_cmd = &effects[effects.len() / 2].txns[0].name;
        let last_cmd = &effects.last().unwrap().txns.last().unwrap().name;
        let dead_cmd = "00000000-0000-7000-8000-000000000000";

        assert_eq!(r_reader.wait_outcome(first_cmd).await.unwrap(), outcomes_by_name[first_cmd]);
        assert_eq!(r_reader.wait_outcome(mid_cmd).await.unwrap(), outcomes_by_name[mid_cmd]);
        assert_eq!(r_reader.wait_outcome(last_cmd).await.unwrap(), outcomes_by_name[last_cmd]);
        assert_eq!(r_reader.wait_outcome(dead_cmd).await.unwrap(), Outcome::Dead);

        // Wait for all live replicas to apply the exact same effect count, then compare state & audit.
        let total_fx = effects.len() as u64 + 1;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while r0_reborn.progress().0 < total_fx || r1_reborn.progress().0 < total_fx || r_reader.progress().0 < total_fx {
            assert!(tokio::time::Instant::now() < deadline, "replicas failed to converge to effect {total_fx}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let (oracle, ran_results) = audit_s3log(&effects, &submitted);
        for (name, outcome) in &outcomes_by_name {
            match outcome {
                Outcome::Ran(res) => assert_eq!(ran_results.get(name), Some(res)),
                Outcome::Dead => assert!(!ran_results.contains_key(name)),
            }
        }
        assert_eq!(r0_reborn.state(), oracle);
        assert_eq!(r1_reborn.state(), oracle);
        assert_eq!(r_reader.state(), oracle);
        assert_eq!(r0_reborn.stats.diverged.load(Relaxed), 0);
        assert_eq!(r1_reborn.stats.diverged.load(Relaxed), 0);

        h0_reborn.abort();
        h1_reborn.abort();
        h_reader.abort();
        p0.shutdown();
        p1.shutdown();
        p_obs.shutdown();
        server_task.abort();
    });
    rt.shutdown_background();
}

/// Tests `S3Log` under wildly asymmetric delays, slow writers whose PUT pauses exceed `lag`
/// (producing `Unknown` -> `Ran` or `Dead`), and passive `Replica::drive()` liveness takeover
/// when all background producers are partitioned!
#[test]
fn s3log_asymmetric_delay_slow_writers_and_passive_drive_liveness_under_netem() {
    let rt = local_rt();
    rt.block_on(async {
        let (addr, server_task) = start_s3mem().await;
        let p_fast = NetEmProxy::start(addr, NetEmControls::clean()).await;
        let p_slow = NetEmProxy::start(addr, NetEmControls::clean()).await;
        let p_driver = NetEmProxy::start(addr, NetEmControls::clean()).await;

        p_slow.controls.apply(NetEmProfile {
            c2s_delay_ms: 40,
            s2c_delay_ms: 55,
            c2s_slice: 128,
            s2c_slice: 128,
            ..Default::default()
        });

        let cfg = Config { lag: Duration::from_millis(90), poll: Duration::from_millis(15), max_batch: 4 };
        let log_fast = S3Log::new(s3_lean(&p_fast.http_endpoint(), "asym", "ak", "sk", "us-east-1").unwrap(), "a", cfg.clone());
        let log_slow = S3Log::new(s3(&p_slow.http_endpoint(), "asym", "ak", "sk", "us-east-1").unwrap(), "a", cfg.clone());
        let log_drv = S3Log::new(s3_lean(&p_driver.http_endpoint(), "asym", "ak", "sk", "us-east-1").unwrap(), "a", cfg.clone());

        let (r_fast, h_fast) = Replica::start(log_fast.clone(), AppendSm::default(), true);
        let (r_slow, h_slow) = Replica::start(log_slow.clone(), AppendSm::default(), true);
        let r_passive = Replica::passive(log_drv.clone(), AppendSm::default());

        // Phase 1: Concurrent fast writers + slow-PUT writers (pause > lag) behind asymmetric links.
        let mut handles = Vec::new();
        for i in 0..10u32 {
            let l = log_fast.clone();
            handles.push(tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(i as u64 * 15)).await;
                let body = format!("fast-{i}").into_bytes();
                let sub = l.submit(body.clone(), Duration::ZERO).await;
                (sub, body)
            }));
        }
        for i in 0..8u32 {
            let l = log_slow.clone();
            handles.push(tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(i as u64 * 20)).await;
                let body = format!("late-{i}").into_bytes();
                // Pause > lag: races the watermark, producing legitimate Unknown outcomes.
                let sub = l.submit(body.clone(), Duration::from_millis(150)).await;
                (sub, body)
            }));
        }

        let mut submitted = Vec::new();
        for h in handles {
            submitted.push(h.await.unwrap());
        }
        let saw_unknown = submitted.iter().any(|(s, _)| matches!(s, Submit::Unknown(_)));
        assert!(saw_unknown, "expected slow-PUT writers to produce at least one Submit::Unknown");

        // Wait for Phase 1 commands to resolve on r_fast.
        for (sub, _) in &submitted {
            let name = match sub {
                Submit::Acked(n) | Submit::Unknown(n) => n,
            };
            let o = tokio::time::timeout(Duration::from_secs(15), r_fast.wait_outcome(name))
                .await
                .expect("phase 1 resolve timeout")
                .unwrap();
            if matches!(sub, Submit::Acked(_)) {
                assert!(matches!(o, Outcome::Ran(_)));
            }
        }

        // Phase 2: Partition BOTH background producers! Submit commands through `log_drv` and
        // prove `Replica::drive()` detects the stall, steps in to raise the watermark & produce
        // effects, and resolves them cleanly without hanging.
        p_fast.controls.partition();
        p_slow.controls.partition();

        let stall = Duration::from_millis(30)..=Duration::from_millis(80);
        for i in 0..5u32 {
            let body = format!("driven-{i}").into_bytes();
            let sub = log_drv.submit(body.clone(), Duration::ZERO).await;
            let name = match &sub {
                Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
            };
            let o = tokio::time::timeout(Duration::from_secs(10), r_passive.drive(&name, stall.clone()))
                .await
                .expect("passive Replica::drive() must guarantee liveness when producers are partitioned")
                .unwrap();
            if matches!(sub, Submit::Acked(_)) {
                assert!(matches!(o, Outcome::Ran(_)), "driven Acked command must run");
            }
            submitted.push((sub, body));
        }
        assert!(
            r_passive.stats.written.load(Relaxed) > 0,
            "passive replica should have produced effects while background producers were partitioned"
        );

        // Phase 3: Heal both background producers and verify all 3 replicas converge identically.
        p_fast.controls.heal();
        p_slow.controls.heal();

        let effects = log_drv.effects().await.unwrap();
        let total_fx = effects.len() as u64 + 1;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while r_fast.progress().0 < total_fx || r_slow.progress().0 < total_fx {
            assert!(tokio::time::Instant::now() < deadline, "healed producers did not catch up");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Catch passive replica up to the exact tail too.
        let tail_cmd = log_drv.submit(b"final-sync".to_vec(), Duration::ZERO).await;
        let tail_name = match &tail_cmd {
            Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
        };
        let _ = tokio::time::timeout(Duration::from_secs(10), r_passive.drive(&tail_name, stall))
            .await
            .unwrap()
            .unwrap();
        submitted.push((tail_cmd, b"final-sync".to_vec()));

        let final_effects = log_drv.effects().await.unwrap();
        let final_fx = final_effects.len() as u64 + 1;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while r_fast.progress().0 < final_fx || r_slow.progress().0 < final_fx {
            assert!(tokio::time::Instant::now() < deadline, "replicas did not reach final effect");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let (oracle, _) = audit_s3log(&final_effects, &submitted);
        assert_eq!(r_fast.state(), oracle);
        assert_eq!(r_slow.state(), oracle);
        assert_eq!(r_passive.state(), oracle);
        assert_eq!(r_fast.stats.diverged.load(Relaxed), 0);
        assert_eq!(r_slow.stats.diverged.load(Relaxed), 0);
        assert_eq!(r_passive.stats.diverged.load(Relaxed), 0);

        h_fast.abort();
        h_slow.abort();
        p_fast.shutdown();
        p_slow.shutdown();
        p_driver.shutdown();
        server_task.abort();
    });
    rt.shutdown_background();
}

async fn run_kv_node_netem_scenario(mode: AppendMode) {
    let (s2_addr, _s2_state, s2_task) = start_mock_s2().await;
    let p0 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    let p1 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;
    let p2 = NetEmProxy::start(s2_addr, NetEmControls::clean()).await;

    let cfg = NodeConfig {
        epoch: Duration::from_millis(4),
        max_batch_bytes: 140, // small enough to force frequent batch splits
        append: mode,
    };
    let n0 = Node::start(
        Arc::new(S2Log::connect_base(&format!("{}/v1", p0.http_endpoint()), "s", "tok", false).await.unwrap()),
        cfg.clone(),
    );
    let n1 = Node::start(
        Arc::new(S2Log::connect_base(&format!("{}/v1", p1.http_endpoint()), "s", "tok", false).await.unwrap()),
        cfg.clone(),
    );

    // Seed 6 accounts with 1000 each (total = 6000) and a text key.
    for i in 0..6 {
        let r = n0
            .submit(Proc::Put { key: format!("acct:{i}"), value: Value::Int(1000) })
            .await
            .expect("seed account");
        assert_eq!(r.outcome, KvOutcome::Committed);
    }
    let r = n0
        .submit(Proc::Put { key: "meta:label".into(), value: Value::Text("bank".into()) })
        .await
        .unwrap();
    assert_eq!(r.outcome, KvOutcome::Committed);
    n1.wait_applied(r.seq + 1).await;

    // Apply asymmetric delays + slicing to both writer proxies.
    p0.controls.apply(NetEmProfile { c2s_delay_ms: 4, s2c_delay_ms: 8, c2s_slice: 128, s2c_slice: 128, ..Default::default() });
    p1.controls.apply(NetEmProfile { c2s_delay_ms: 7, s2c_delay_ms: 4, c2s_slice: 128, s2c_slice: 128, ..Default::default() });

    // Run concurrent transfers, puts, deletes, and intentional aborts across both nodes while
    // injecting TCP connection resets (`kill_all()`) mid-flight.
    let mut tasks = Vec::new();
    for worker in 0..6usize {
        let node = if worker % 2 == 0 { n0.clone() } else { n1.clone() };
        let ctrl = if worker % 2 == 0 { p0.controls.clone() } else { p1.controls.clone() };
        tasks.push(tokio::spawn(async move {
            let mut committed_ok = 0usize;
            for step in 0..10usize {
                if step == 4 && worker < 2 {
                    ctrl.kill_all();
                }
                let from = format!("acct:{}", (worker + step) % 6);
                let to = format!("acct:{}", (worker + step + 1) % 6);
                let amount = ((worker + step) % 5 + 1) as i64 * 25;
                match node.submit(Proc::Transfer { from, to, amount }).await {
                    Ok(res) => {
                        if res.outcome == KvOutcome::Committed {
                            committed_ok += 1;
                        }
                    }
                    Err(_) => {
                        // Transport reset after >3 retries is allowed (outcome unknown),
                        // but money conservation and cross-node determinism MUST hold.
                    }
                }
            }
            committed_ok
        }));
    }

    // Also test non-transfer ops: Put, Incr (valid + aborted on text key), Delete, overdraft Transfer.
    let bad_incr = n0.submit(Proc::Incr { key: "meta:label".into(), by: 5 }).await.unwrap();
    assert!(matches!(bad_incr.outcome, KvOutcome::Aborted(_)));
    let bad_xfer = n1
        .submit(Proc::Transfer { from: "acct:0".into(), to: "acct:1".into(), amount: 1_000_000 })
        .await
        .unwrap();
    assert!(matches!(bad_xfer.outcome, KvOutcome::Aborted(_)));
    let _ = n0.submit(Proc::Put { key: "tmp:ephemeral".into(), value: Value::Int(42) }).await;
    let _ = n1.submit(Proc::Delete { key: "tmp:ephemeral".into() }).await;
    let _ = n0.submit(Proc::Incr { key: "counter:ops".into(), by: 10 }).await;
    let _ = n1.submit(Proc::Incr { key: "counter:ops".into(), by: 5 }).await;

    let mut total_committed = 0;
    for t in tasks {
        total_committed += t.await.unwrap();
    }
    assert!(total_committed > 0, "expected transfers to commit in {mode:?}");

    p0.controls.heal();
    p1.controls.heal();

    // Join a late catch-up node `n2` behind `p2`.
    let n2 = Node::start(
        Arc::new(S2Log::connect_base(&format!("{}/v1", p2.http_endpoint()), "s", "tok", false).await.unwrap()),
        cfg,
    );

    // Final barrier through n0, then converge all 3 nodes.
    let barrier = n0
        .submit(Proc::Put { key: "meta:done".into(), value: Value::Text("yes".into()) })
        .await
        .expect("final barrier");
    assert_eq!(barrier.outcome, KvOutcome::Committed);
    let target_seq = barrier.seq + 1;
    for n in [&n0, &n1, &n2] {
        tokio::time::timeout(Duration::from_secs(10), n.wait_applied(target_seq))
            .await
            .expect("kv node wait_applied timeout");
    }
    let max_seq = [&n0, &n1, &n2].iter().map(|n| n.next_seq()).max().unwrap();
    for n in [&n0, &n1, &n2] {
        tokio::time::timeout(Duration::from_secs(10), n.wait_applied(max_seq))
            .await
            .expect("kv node wait_applied max_seq timeout");
    }

    // Verify `get` and `scan` agree across all 3 nodes, and whole-state equality holds.
    let (s0, scan0) = n0.scan("acct:", 10, max_seq).await;
    let (s1, scan1) = n1.scan("acct:", 10, max_seq).await;
    let (s2, scan2) = n2.scan("acct:", 10, max_seq).await;
    assert_eq!(s0, max_seq);
    assert_eq!(s1, max_seq);
    assert_eq!(s2, max_seq);
    assert_eq!(scan0, scan1, "acct scan mismatch n0 vs n1 in {mode:?}");
    assert_eq!(scan0, scan2, "acct scan mismatch n0 vs n2 in {mode:?}");
    assert_eq!(scan0.len(), 6);

    // Money conservation: sum of all 6 accounts must still be exactly 6000 and none negative.
    let mut sum = 0i64;
    for (k, v) in &scan0 {
        let Value::Int(bal) = *v else { panic!("account {k} not int: {v:?}") };
        assert!(bal >= 0, "account {k} went negative: {bal}");
        sum += bal;
    }
    assert_eq!(sum, 6000, "money conservation violated in {mode:?}: {scan0:?}");

    let kv0 = n0.with_state(|s| s.kv.clone());
    let kv1 = n1.with_state(|s| s.kv.clone());
    let kv2 = n2.with_state(|s| s.kv.clone());
    assert_eq!(kv0, kv1, "whole KV state mismatch n0 vs n1 in {mode:?}");
    assert_eq!(kv0, kv2, "whole KV state mismatch n0 vs n2 in {mode:?}");

    let (gs0, gv0) = n0.get("meta:done", max_seq).await;
    let (gs2, gv2) = n2.get("meta:done", max_seq).await;
    assert_eq!(gs0, max_seq);
    assert_eq!(gs2, max_seq);
    assert_eq!(gv0, Some(Value::Text("yes".into())));
    assert_eq!(gv2, Some(Value::Text("yes".into())));

    p0.shutdown();
    p1.shutdown();
    p2.shutdown();
    s2_task.abort();
}

#[test]
fn kv_node_conditional_mode_under_netem() {
    let rt = local_rt();
    rt.block_on(run_kv_node_netem_scenario(AppendMode::Conditional));
    rt.shutdown_background();
}

#[test]
fn kv_node_unconditional_mode_under_netem() {
    let rt = local_rt();
    rt.block_on(run_kv_node_netem_scenario(AppendMode::Unconditional));
    rt.shutdown_background();
}

/// Regression test for the HTTP/1.1 keep-alive idle-close race (RFC 9112 §9.8):
/// when a server or proxy closes an idle pooled connection just as the client writes the next
/// request, read-only `GET` must dial one fresh connection and succeed, whereas conditional
/// `PUT` must NOT retry and must return `PutError::Unknown`.
#[test]
fn s3client_stale_idle_connection_get_retry_and_put_no_retry() {
    let rt = local_rt();
    rt.block_on(async {
        let (addr, server_task) = start_s3mem().await;
        let controls = NetEmControls::clean();
        let proxy = NetEmProxy::start(addr, controls.clone()).await;
        let lean = s3_lean(&proxy.http_endpoint(), "idle-race", "ak", "sk", "us-east-1").unwrap();

        // Populate a key so a keep-alive connection is sitting in `S3Client.idle`.
        lean.create("k1", Bytes::from("v1")).await.expect("initial create");
        let (got, _) = lean.get("k1").await.unwrap().unwrap();
        assert_eq!(got, Bytes::from("v1"));

        // Arm Shutdowner on the idle pooled connection: `conn.open()` still returns true until
        // the next write triggers ConnectionReset, mirroring a server/ALB idle close in flight.
        controls.kill_all();

        // Read-only GET must transparently dial a fresh connection and succeed.
        let (got2, _) = lean.get("k1").await.expect("GET must recover from stale idle conn").unwrap();
        assert_eq!(got2, Bytes::from("v1"));

        // Now arm Shutdowner on the fresh idle connection and issue a PUT: PUT must NOT retry
        // silently, returning `PutError::Unknown` instead.
        controls.kill_all();
        let put_res = lean.create("k2", Bytes::from("v2")).await;
        assert!(
            matches!(put_res, Err(PutError::Unknown(_))),
            "PUT on broken idle connection must return Unknown (not silently retry), got {put_res:?}"
        );

        proxy.shutdown();
        server_task.abort();
    });
    rt.shutdown_background();
}
