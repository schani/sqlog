mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use hegel::TestCase;
use hegel::generators as gs;
use serde::{Deserialize, Serialize};
use sqlog::s3log::{Client, Config, Outcome, Replica, S3Log, StateMachine, Submit, s3_with};
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep, timeout};

use common::{NetEmControls, NetEmProfile, NetEmProxy, rt, start_s3mem};

#[derive(Clone, Default, PartialEq, Eq, Debug)]
struct Counters(std::collections::BTreeMap<String, i64>);

#[derive(Serialize, Deserialize)]
struct Add {
    key: String,
    add: i64,
}

impl StateMachine for Counters {
    fn execute(&mut self, body: &[u8]) -> Vec<u8> {
        let Ok(c) = serde_json::from_slice::<Add>(body) else {
            return b"bad".to_vec();
        };
        let v = self.0.entry(c.key).or_default();
        *v += c.add;
        v.to_string().into_bytes()
    }
}

struct RecordedOp {
    submit: Submit,
    observed: Option<Outcome>,
}

/// Audits every TLA+ safety invariant of `tla/S3Log.tla` on `log`, `ops`, and `replicas`.
async fn audit_s3log(
    direct_log: &S3Log,
    ops: &[RecordedOp],
    replicas: &[Arc<Replica<Counters>>],
    drained: bool,
) {
    let effects = direct_log.effects().await.expect("read effects directly");
    let (wm, _) = direct_log.watermark().await.expect("read watermark directly");
    let last = effects.last().map_or("", |fx| fx.last.as_str());

    // 1. Strict effect & txn ordering + AtMostOnce.
    let mut ran: HashMap<&str, &sqlog::s3log::Txn> = HashMap::new();
    let (mut prev_last, mut prev_name) = ("", "");
    for (i, fx) in effects.iter().enumerate() {
        assert!(
            fx.last.as_str() > prev_last,
            "effect {}: last {:?} not strictly above prev_last {:?}",
            i + 1,
            fx.last,
            prev_last
        );
        assert!(!fx.txns.is_empty(), "effect {} has empty txns", i + 1);
        for t in &fx.txns {
            assert!(
                t.name.as_str() > prev_name && t.name.as_str() <= fx.last.as_str(),
                "effect {}: txn {:?} out of order (prev={:?}, last={:?})",
                i + 1,
                t.name,
                prev_name,
                fx.last
            );
            assert!(ran.insert(t.name.as_str(), t).is_none(), "AtMostOnce violated: {:?} effected twice", t.name);
            prev_name = &t.name;
        }
        prev_last = &fx.last;
    }

    // 2. Deterministic replay of all effects.
    let mut replay = Counters::default();
    let mut expected_sum = 0i64;
    for t in effects.iter().flat_map(|fx| &fx.txns) {
        let res = replay.execute(&t.body);
        assert_eq!(res, t.result, "non-deterministic execution for {:?}", t.name);
        if let Ok(a) = serde_json::from_slice::<Add>(&t.body) {
            expected_sum += a.add;
        }
    }
    assert_eq!(
        replay.0.values().sum::<i64>(),
        expected_sum,
        "counter conservation violated"
    );

    // 3. NoSkip (Acked => Effected once covered/drained) and outcome truth.
    for op in ops {
        let (name, is_acked) = match &op.submit {
            Submit::Acked(n) => (n.as_str(), true),
            Submit::Unknown(n) => (n.as_str(), false),
        };
        if is_acked && (drained || name <= last) {
            assert!(
                ran.contains_key(name),
                "NoSkip violated: Acked command {name:?} skipped (last={last:?}, wm={wm:?}, drained={drained})"
            );
        }
        if drained && !is_acked && !ran.contains_key(name) {
            assert!(name <= last, "drained but Unknown command {name:?} still undecided (last={last:?})");
        }
        if let Some(obs) = &op.observed {
            assert!(
                drained || name <= last || ran.contains_key(name),
                "client observed outcome {obs:?} for {name:?} before effect log covered it (last={last:?})"
            );
            let truth = ran
                .get(name)
                .map_or(Outcome::Dead, |t| Outcome::Ran(t.result.clone()));
            assert_eq!(obs, &truth, "outcome mismatch for {name:?}");
        }
    }

    // 4. Every live replica has zero divergence; if drained, must hold exact replayed state.
    for (i, r) in replicas.iter().enumerate() {
        assert_eq!(r.stats.diverged.load(Relaxed), 0, "replica {i} diverged!");
        if drained {
            assert_eq!(
                r.state(),
                replay,
                "replica {i} state mismatch after catch-up (next={})",
                r.progress().0
            );
        }
    }

    // 5. After drain, no Acked or covered-and-unexecuted command left behind.
    if drained {
        let acked_set: std::collections::HashSet<&str> = ops
            .iter()
            .filter_map(|o| match &o.submit {
                Submit::Acked(n) => Some(n.as_str()),
                Submit::Unknown(_) => None,
            })
            .collect();
        let all_cmds = direct_log.commands("", "~", usize::MAX).await.unwrap();
        for name in all_cmds {
            if !ran.contains_key(name.as_str()) {
                assert!(
                    !acked_set.contains(name.as_str()),
                    "acked command {name:?} left unexecuted in bucket"
                );
                assert!(
                    !(name.as_str() > last && name.as_str() <= wm.as_str()),
                    "command {name:?} between last={last:?} and wm={wm:?} left behind"
                );
            }
        }
    }
}

/// Submits a drain barrier command and waits until it runs, guaranteeing every earlier command is decided.
async fn drain_cluster(
    log: &S3Log,
    follower: &Arc<Replica<Counters>>,
    drive_stall: Option<std::ops::RangeInclusive<Duration>>,
    max_wait: Duration,
) {
    let deadline = Instant::now() + max_wait;
    let fin = loop {
        if let Submit::Acked(name) = log
            .submit(serde_json::to_vec(&Add { key: "k0".into(), add: 0 }).unwrap(), Duration::ZERO)
            .await
        {
            break name;
        }
        assert!(Instant::now() < deadline, "drain: timed out waiting for barrier command Ack");
        sleep(Duration::from_millis(10)).await;
    };
    let rem = deadline.saturating_duration_since(Instant::now());
    let outcome = timeout(rem, async {
        match drive_stall {
            Some(stall) => follower.drive(&fin, stall).await,
            None => follower.wait_outcome(&fin).await,
        }
    })
    .await
    .expect("drain: timed out waiting for barrier outcome")
    .expect("drain: barrier wait returned error");
    assert!(matches!(outcome, Outcome::Ran(_)), "drain: barrier did not run: {outcome:?}");
}

#[hegel::test(test_cases = 15)]
fn s3log_dedicated_producers_under_netem(tc: TestCase) {
    let n_producers = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
    let n_readers = tc.draw(gs::integers::<usize>().min_value(1).max_value(2));
    let n_writers = tc.draw(gs::integers::<usize>().min_value(2).max_value(5));
    let ops_per_writer = tc.draw(gs::integers::<usize>().min_value(3).max_value(8));
    let lag_ms = tc.draw(gs::integers::<u64>().min_value(30).max_value(90));
    let max_batch = tc.draw(gs::integers::<usize>().min_value(1).max_value(8));

    // NetEm parameters drawn by Hegel:
    let c2s_delay_ms = tc.draw(gs::integers::<u64>().min_value(0).max_value(6));
    let s2c_delay_ms = tc.draw(gs::integers::<u64>().min_value(0).max_value(6));
    let slice = tc.draw(gs::sampled_from(vec![0usize, 16, 48, 128]));
    let max_term = if slice > 0 && slice < 64 { 0.005 } else { 0.08 };
    let c2s_term = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(max_term));
    let s2c_term = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(max_term));
    let do_partition = tc.draw(gs::booleans());
    let kill_one_producer = n_producers > 1 && tc.draw(gs::booleans());

    let mut workload = Vec::with_capacity(n_writers);
    for _ in 0..n_writers {
        let mut w_ops = Vec::with_capacity(ops_per_writer);
        for _ in 0..ops_per_writer {
            let key = format!("k{}", tc.draw(gs::integers::<u8>().min_value(0).max_value(5)));
            let add = tc.draw(gs::integers::<i64>().min_value(-5).max_value(10));
            let late = tc.draw(gs::weighted_booleans(0.25));
            let pause_ms = if late {
                tc.draw(gs::integers::<u64>().min_value(lag_ms / 2).max_value(lag_ms * 2))
            } else {
                0
            };
            w_ops.push((key, add, pause_ms));
        }
        workload.push(w_ops);
    }

    tc.note(&format!(
        "producers={n_producers} readers={n_readers} writers={n_writers} lag={lag_ms}ms batch={max_batch} delay=({c2s_delay_ms},{s2c_delay_ms}) slice={slice} term=({c2s_term:.3},{s2c_term:.3}) partition={do_partition} kill_prod={kill_one_producer}"
    ));

    rt().block_on(async {
        let (upstream, server_task) = start_s3mem().await;
        let controls = NetEmControls::clean();
        // Avoid combining tiny slicing with per-chunk sleep.
        let eff_c2s_delay = if slice > 0 && slice < 64 { 0 } else { c2s_delay_ms };
        let eff_s2c_delay = if slice > 0 && slice < 64 { 0 } else { s2c_delay_ms };
        controls.apply(NetEmProfile {
            c2s_delay_ms: eff_c2s_delay,
            s2c_delay_ms: eff_s2c_delay,
            c2s_slice: slice,
            s2c_slice: slice,
            c2s_terminate: c2s_term,
            s2c_terminate: s2c_term,
            ..Default::default()
        });
        let proxy = NetEmProxy::start(upstream, controls.clone()).await;

        let cfg = Config {
            lag: Duration::from_millis(lag_ms),
            poll: Duration::from_millis(10),
            max_batch,
        };
        let store = s3_with(Client::Lean, &proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let direct_store = s3_with(Client::Lean, &format!("http://{upstream}"), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let log = S3Log::new(store, "t", cfg.clone());
        let direct_log = S3Log::new(direct_store, "t", cfg);

        let producers: Vec<_> = (0..n_producers)
            .map(|_| Replica::start(log.clone(), Counters::default(), true))
            .collect();
        let readers: Vec<_> = (0..n_readers)
            .map(|_| Replica::start(log.clone(), Counters::default(), false))
            .collect();

        // Mid-run chaos task: optional network partition + optional producer kill.
        let chaos = {
            let controls = controls.clone();
            let kill_handle = if kill_one_producer { Some(producers[0].1.clone()) } else { None };
            tokio::spawn(async move {
                sleep(Duration::from_millis(35)).await;
                if let Some(h) = kill_handle {
                    h.abort();
                }
                if do_partition {
                    controls.partition();
                    sleep(Duration::from_millis(55)).await;
                    controls.heal();
                }
            })
        };

        let writer_tasks: Vec<_> = workload
            .into_iter()
            .enumerate()
            .map(|(w_idx, w_ops)| {
                let log = log.clone();
                let reader = readers[w_idx % readers.len()].0.clone();
                tokio::spawn(async move {
                    let mut ops = Vec::with_capacity(w_ops.len());
                    for (key, add, pause_ms) in w_ops {
                        let body = serde_json::to_vec(&Add { key, add }).unwrap();
                        let submit = log.submit(body, Duration::from_millis(pause_ms)).await;
                        let name = match &submit {
                            Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
                        };
                        let observed = timeout(Duration::from_secs(2), reader.wait_outcome(&name))
                            .await
                            .ok()
                            .and_then(Result::ok);
                        ops.push(RecordedOp { submit, observed });
                    }
                    ops
                })
            })
            .collect();

        let _ = chaos.await;
        let mut all_ops = Vec::new();
        for t in writer_tasks {
            all_ops.extend(t.await.unwrap());
        }

        // Heal network completely, then drain & check convergence + all TLA+ invariants!
        controls.heal();
        drain_cluster(&log, &readers[0].0, None, Duration::from_secs(10)).await;

        let effects = direct_log.effects().await.unwrap();
        let mut live_replicas: Vec<Arc<Replica<Counters>>> = Vec::new();
        for (r, h) in &producers {
            if !h.is_finished() {
                live_replicas.push(r.clone());
            }
        }
        for (r, _) in &readers {
            live_replicas.push(r.clone());
        }
        for r in &live_replicas {
            let deadline = Instant::now() + Duration::from_secs(5);
            while r.progress().0 <= effects.len() as u64 {
                assert!(Instant::now() < deadline, "live replica failed to catch up after heal");
                sleep(Duration::from_millis(10)).await;
            }
        }

        audit_s3log(&direct_log, &all_ops, &live_replicas, true).await;

        for (_, h) in producers {
            h.abort();
        }
        for (_, h) in readers {
            h.abort();
        }
        proxy.shutdown();
        server_task.abort();
    });
}

#[hegel::test(test_cases = 15)]
fn s3log_writers_produce_drive_under_netem(tc: TestCase) {
    let n_writers = tc.draw(gs::integers::<usize>().min_value(2).max_value(5));
    let ops_per_writer = tc.draw(gs::integers::<usize>().min_value(2).max_value(6));
    let lag_ms = tc.draw(gs::integers::<u64>().min_value(25).max_value(80));
    let max_batch = tc.draw(gs::integers::<usize>().min_value(1).max_value(6));
    let stall_lo = tc.draw(gs::integers::<u64>().min_value(10).max_value(25));
    let stall_hi = stall_lo + tc.draw(gs::integers::<u64>().min_value(5).max_value(30));

    let slice = tc.draw(gs::sampled_from(vec![0usize, 16, 64]));
    let max_term = if slice > 0 && slice < 64 { 0.005 } else { 0.07 };
    let c2s_term = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(max_term));
    let s2c_term = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(max_term));
    let do_partition = tc.draw(gs::booleans());

    let mut workload = Vec::with_capacity(n_writers);
    for _ in 0..n_writers {
        let mut w_ops = Vec::with_capacity(ops_per_writer);
        for _ in 0..ops_per_writer {
            let key = format!("k{}", tc.draw(gs::integers::<u8>().min_value(0).max_value(4)));
            let add = tc.draw(gs::integers::<i64>().min_value(-3).max_value(8));
            let pause_ms = if tc.draw(gs::weighted_booleans(0.2)) {
                tc.draw(gs::integers::<u64>().min_value(lag_ms / 2).max_value(lag_ms * 2))
            } else {
                0
            };
            w_ops.push((key, add, pause_ms));
        }
        workload.push(w_ops);
    }

    tc.note(&format!(
        "writers={n_writers} lag={lag_ms}ms stall={stall_lo}..={stall_hi}ms slice={slice} term=({c2s_term:.3},{s2c_term:.3}) partition={do_partition}"
    ));

    rt().block_on(async {
        let (upstream, server_task) = start_s3mem().await;
        let controls = NetEmControls::clean();
        controls.apply(NetEmProfile {
            c2s_slice: slice,
            s2c_slice: slice,
            c2s_terminate: c2s_term,
            s2c_terminate: s2c_term,
            ..Default::default()
        });
        let proxy = NetEmProxy::start(upstream, controls.clone()).await;

        let cfg = Config {
            lag: Duration::from_millis(lag_ms),
            poll: Duration::from_millis(10),
            max_batch,
        };
        let store = s3_with(Client::Lean, &proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let direct_store = s3_with(Client::Lean, &format!("http://{upstream}"), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let log = S3Log::new(store, "wp", cfg.clone());
        let direct_log = S3Log::new(direct_store, "wp", cfg);

        let drivers: Vec<_> = (0..n_writers)
            .map(|_| Replica::passive(log.clone(), Counters::default()))
            .collect();
        let stall = Duration::from_millis(stall_lo)..=Duration::from_millis(stall_hi);

        let chaos = {
            let controls = controls.clone();
            tokio::spawn(async move {
                if do_partition {
                    sleep(Duration::from_millis(30)).await;
                    controls.partition();
                    sleep(Duration::from_millis(50)).await;
                    controls.heal();
                }
            })
        };

        let tasks: Vec<_> = workload
            .into_iter()
            .enumerate()
            .map(|(i, w_ops)| {
                let log = log.clone();
                let driver = drivers[i].clone();
                let stall = stall.clone();
                tokio::spawn(async move {
                    let mut ops = Vec::with_capacity(w_ops.len());
                    for (key, add, pause_ms) in w_ops {
                        let body = serde_json::to_vec(&Add { key, add }).unwrap();
                        let submit = log.submit(body, Duration::from_millis(pause_ms)).await;
                        let name = match &submit {
                            Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
                        };
                        let observed = timeout(Duration::from_secs(3), driver.drive(&name, stall.clone()))
                            .await
                            .ok()
                            .and_then(Result::ok);
                        ops.push(RecordedOp { submit, observed });
                    }
                    ops
                })
            })
            .collect();

        let _ = chaos.await;
        let mut all_ops = Vec::new();
        for t in tasks {
            all_ops.extend(t.await.unwrap());
        }

        controls.heal();
        drain_cluster(&log, &drivers[0], Some(stall), Duration::from_secs(10)).await;
        for d in &drivers {
            d.catch_up().await.unwrap();
        }
        audit_s3log(&direct_log, &all_ops, &drivers, true).await;

        proxy.shutdown();
        server_task.abort();
    });
}

#[hegel::test(test_cases = 15)]
fn s3log_shared_replica_concurrent_drive_and_catch_up(tc: TestCase) {
    // Multiple concurrent writers sharing the SAME Replica instance over a netem-delayed link.
    let n_clients = tc.draw(gs::integers::<usize>().min_value(2).max_value(6));
    let delay_ms = tc.draw(gs::integers::<u64>().min_value(1).max_value(6));
    let lag_ms = tc.draw(gs::integers::<u64>().min_value(20).max_value(50));

    rt().block_on(async {
        let (upstream, server_task) = start_s3mem().await;
        let controls = NetEmControls::clean();
        controls.apply(NetEmProfile {
            c2s_delay_ms: delay_ms,
            s2c_delay_ms: delay_ms,
            ..Default::default()
        });
        let proxy = NetEmProxy::start(upstream, controls.clone()).await;

        let cfg = Config {
            lag: Duration::from_millis(lag_ms),
            poll: Duration::from_millis(10),
            max_batch: 2,
        };
        let store = s3_with(Client::Lean, &proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let direct_store = s3_with(Client::Lean, &format!("http://{upstream}"), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let log = S3Log::new(store, "shared", cfg.clone());
        let direct_log = S3Log::new(direct_store, "shared", cfg);

        // One shared passive replica driven by N concurrent tasks!
        let shared = Replica::passive(log.clone(), Counters::default());
        let stall = Duration::from_millis(10)..=Duration::from_millis(25);

        let tasks: Vec<_> = (0..n_clients)
            .map(|c| {
                let log = log.clone();
                let shared = shared.clone();
                let stall = stall.clone();
                tokio::spawn(async move {
                    let mut ops = Vec::new();
                    for j in 0..3 {
                        let body = serde_json::to_vec(&Add {
                            key: format!("k{}", (c + j) % 3),
                            add: 1,
                        })
                        .unwrap();
                        let submit = log.submit(body, Duration::ZERO).await;
                        let name = match &submit {
                            Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
                        };
                        let outcome = timeout(Duration::from_secs(5), shared.drive(&name, stall.clone()))
                            .await
                            .expect("drive timed out")
                            .expect("drive failed");
                        ops.push(RecordedOp { submit, observed: Some(outcome) });
                    }
                    ops
                })
            })
            .collect();

        let mut all_ops = Vec::new();
        for t in tasks {
            all_ops.extend(t.await.unwrap());
        }

        controls.heal();
        drain_cluster(&log, &shared, Some(stall), Duration::from_secs(10)).await;
        shared.catch_up().await.unwrap();
        audit_s3log(&direct_log, &all_ops, &[shared], true).await;

        proxy.shutdown();
        server_task.abort();
    });
}

#[hegel::test(test_cases = 10)]
fn s3log_lean_and_object_store_interop_under_netem(tc: TestCase) {
    let slice = tc.draw(gs::sampled_from(vec![0usize, 32, 96]));
    let max_term = if slice > 0 && slice < 64 { 0.005 } else { 0.05 };
    let term_prob = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(max_term));
    let n_ops = tc.draw(gs::integers::<usize>().min_value(4).max_value(10));

    rt().block_on(async {
        let (upstream, server_task) = start_s3mem().await;
        let controls = NetEmControls::clean();
        controls.apply(NetEmProfile {
            c2s_slice: slice,
            s2c_slice: slice,
            c2s_terminate: term_prob,
            s2c_terminate: term_prob,
            ..Default::default()
        });
        let proxy = NetEmProxy::start(upstream, controls.clone()).await;

        let cfg = Config {
            lag: Duration::from_millis(40),
            poll: Duration::from_millis(10),
            max_batch: 4,
        };
        let lean_store = s3_with(Client::Lean, &proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let obj_store = s3_with(Client::ObjectStore, &proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let direct_store = s3_with(Client::Lean, &format!("http://{upstream}"), "sqlog", "ak", "sk", "us-east-1").unwrap();

        let lean_log = S3Log::new(lean_store, "interop", cfg.clone());
        let obj_log = S3Log::new(obj_store, "interop", cfg.clone());
        let direct_log = S3Log::new(direct_store, "interop", cfg);

        let (p_lean, h1) = Replica::start(lean_log.clone(), Counters::default(), true);
        let (p_obj, h2) = Replica::start(obj_log.clone(), Counters::default(), true);
        let (r_lean, h3) = Replica::start(lean_log.clone(), Counters::default(), false);
        let (r_obj, h4) = Replica::start(obj_log.clone(), Counters::default(), false);

        let mut ops = Vec::new();
        for i in 0..n_ops {
            let writer = if i % 2 == 0 { &lean_log } else { &obj_log };
            let reader = if i % 2 == 0 { &r_obj } else { &r_lean };
            let body = serde_json::to_vec(&Add { key: format!("k{}", i % 3), add: (i as i64) + 1 }).unwrap();
            let submit = writer.submit(body, Duration::ZERO).await;
            let name = match &submit {
                Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
            };
            let observed = timeout(Duration::from_secs(3), reader.wait_outcome(&name))
                .await
                .ok()
                .and_then(Result::ok);
            ops.push(RecordedOp { submit, observed });
        }

        controls.heal();
        drain_cluster(&lean_log, &r_obj, None, Duration::from_secs(10)).await;
        let effects = direct_log.effects().await.unwrap();
        let replicas = vec![p_lean, p_obj, r_lean, r_obj];
        for r in &replicas {
            let deadline = Instant::now() + Duration::from_secs(5);
            while r.progress().0 <= effects.len() as u64 {
                assert!(Instant::now() < deadline, "interop replica failed to catch up");
                sleep(Duration::from_millis(10)).await;
            }
        }
        audit_s3log(&direct_log, &ops, &replicas, true).await;

        for h in [h1, h2, h3, h4] {
            h.abort();
        }
        proxy.shutdown();
        server_task.abort();
    });
}

// --- Stateful Hegel Chaos Machine for S3Log over live NetEmProxy ---

struct S3LogChaosInner {
    server_task: AbortHandle,
    proxy: NetEmProxy,
    controls: NetEmControls,
    log: S3Log,
    direct_log: S3Log,
    producers: Vec<(Arc<Replica<Counters>>, AbortHandle)>,
    readers: Vec<(Arc<Replica<Counters>>, AbortHandle)>,
    driver: Arc<Replica<Counters>>,
    ops: Vec<RecordedOp>,
}

impl S3LogChaosInner {
    fn new() -> Self {
        rt().block_on(async {
            let (upstream, server_task) = start_s3mem().await;
            let controls = NetEmControls::clean();
            let proxy = NetEmProxy::start(upstream, controls.clone()).await;
            let cfg = Config {
                lag: Duration::from_millis(35),
                poll: Duration::from_millis(10),
                max_batch: 4,
            };
            let store = s3_with(Client::Lean, &proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();
            let direct_store = s3_with(Client::Lean, &format!("http://{upstream}"), "sqlog", "ak", "sk", "us-east-1").unwrap();
            let log = S3Log::new(store, "sm", cfg.clone());
            let direct_log = S3Log::new(direct_store, "sm", cfg);
            let p1 = Replica::start(log.clone(), Counters::default(), true);
            let r1 = Replica::start(log.clone(), Counters::default(), false);
            let driver = Replica::passive(log.clone(), Counters::default());
            Self {
                server_task,
                proxy,
                controls,
                log,
                direct_log,
                producers: vec![p1],
                readers: vec![r1],
                driver,
                ops: Vec::new(),
            }
        })
    }

    fn final_drain_and_audit(&mut self) {
        rt().block_on(async {
            self.controls.heal();
            if self.producers.is_empty() {
                self.producers.push(Replica::start(self.log.clone(), Counters::default(), true));
            }
            drain_cluster(&self.log, &self.readers[0].0, None, Duration::from_secs(10)).await;
            self.driver.catch_up().await.unwrap();
            let effects = self.direct_log.effects().await.unwrap();
            let mut live: Vec<Arc<Replica<Counters>>> = self
                .producers
                .iter()
                .map(|(r, _)| r.clone())
                .chain(self.readers.iter().map(|(r, _)| r.clone()))
                .collect();
            live.push(self.driver.clone());
            for r in &live {
                let deadline = Instant::now() + Duration::from_secs(5);
                while r.progress().0 <= effects.len() as u64 {
                    assert!(Instant::now() < deadline, "stateful replica failed to catch up");
                    sleep(Duration::from_millis(10)).await;
                }
            }
            audit_s3log(&self.direct_log, &self.ops, &live, true).await;
        });
    }
}

impl Drop for S3LogChaosInner {
    fn drop(&mut self) {
        for (_, h) in self.producers.drain(..) {
            h.abort();
        }
        for (_, h) in self.readers.drain(..) {
            h.abort();
        }
        self.proxy.shutdown();
        self.server_task.abort();
    }
}

struct S3LogChaosMachine(Arc<std::sync::Mutex<S3LogChaosInner>>);

#[hegel::state_machine]
impl S3LogChaosMachine {
    #[rule(weight = 4)]
    fn submit_fast(&mut self, tc: TestCase) {
        let key = format!("k{}", tc.draw(gs::integers::<u8>().min_value(0).max_value(3)));
        let add = tc.draw(gs::integers::<i64>().min_value(-5).max_value(10));
        let body = serde_json::to_vec(&Add { key, add }).unwrap();
        let mut s = self.0.lock().unwrap();
        let log = s.log.clone();
        let submit = rt().block_on(log.submit(body, Duration::ZERO));
        s.ops.push(RecordedOp { submit, observed: None });
    }

    #[rule(weight = 2)]
    fn submit_late(&mut self, tc: TestCase) {
        let key = format!("k{}", tc.draw(gs::integers::<u8>().min_value(0).max_value(3)));
        let add = tc.draw(gs::integers::<i64>().min_value(1).max_value(5));
        let pause_ms = tc.draw(gs::integers::<u64>().min_value(20).max_value(65));
        let body = serde_json::to_vec(&Add { key, add }).unwrap();
        let mut s = self.0.lock().unwrap();
        let log = s.log.clone();
        let submit = rt().block_on(log.submit(body, Duration::from_millis(pause_ms)));
        s.ops.push(RecordedOp { submit, observed: None });
    }

    #[rule(weight = 2)]
    fn set_netem_profile(&mut self, tc: TestCase) {
        let slice = tc.draw(gs::sampled_from(vec![0usize, 16, 64]));
        let delay = if slice == 0 {
            tc.draw(gs::integers::<u64>().min_value(0).max_value(5))
        } else {
            0
        };
        let max_term = if slice > 0 && slice < 64 { 0.005 } else { 0.08 };
        let term = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(max_term));
        let s = self.0.lock().unwrap();
        s.controls.apply(NetEmProfile {
            c2s_delay_ms: delay,
            s2c_delay_ms: delay,
            c2s_slice: slice,
            s2c_slice: slice,
            c2s_terminate: term,
            s2c_terminate: term,
            ..Default::default()
        });
    }

    #[rule(weight = 1)]
    fn partition_network(&mut self, _: TestCase) {
        let s = self.0.lock().unwrap();
        s.controls.partition();
        rt().block_on(async { sleep(Duration::from_millis(20)).await });
    }

    #[rule(weight = 2)]
    fn heal_network(&mut self, _: TestCase) {
        let s = self.0.lock().unwrap();
        s.controls.heal();
        rt().block_on(async { sleep(Duration::from_millis(20)).await });
    }

    #[rule(weight = 2)]
    fn drive_random_submitted(&mut self, tc: TestCase) {
        let len = self.0.lock().unwrap().ops.len();
        tc.assume(len > 0);
        let idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(len - 1));
        let (name, driver) = {
            let s = self.0.lock().unwrap();
            let name = match &s.ops[idx].submit {
                Submit::Acked(n) | Submit::Unknown(n) => n.clone(),
            };
            (name, s.driver.clone())
        };
        let res = rt().block_on(async {
            timeout(
                Duration::from_millis(120),
                driver.drive(&name, Duration::from_millis(10)..=Duration::from_millis(25)),
            )
            .await
        });
        if let Ok(Ok(outcome)) = res {
            let mut s = self.0.lock().unwrap();
            if let Some(prev) = &s.ops[idx].observed {
                assert_eq!(prev, &outcome, "conflicting outcomes observed for {name}");
            }
            s.ops[idx].observed = Some(outcome);
        }
    }

    #[rule(weight = 1)]
    fn churn_producer(&mut self, tc: TestCase) {
        let mut s = self.0.lock().unwrap();
        let add_one = s.producers.len() < 3 && (s.producers.is_empty() || tc.draw(gs::booleans()));
        if add_one {
            let log = s.log.clone();
            let p = rt().block_on(async move { Replica::start(log, Counters::default(), true) });
            s.producers.push(p);
        } else if let Some((_, h)) = s.producers.pop() {
            h.abort();
        }
    }

    #[rule(weight = 1)]
    fn spawn_late_reader(&mut self, _: TestCase) {
        let mut s = self.0.lock().unwrap();
        if s.readers.len() < 4 {
            let log = s.log.clone();
            let r = rt().block_on(async move { Replica::start(log, Counters::default(), false) });
            s.readers.push(r);
        }
    }

    #[invariant]
    fn tlaplus_safety_holds(&self, _: TestCase) {
        let s = self.0.lock().unwrap();
        let live: Vec<_> = s
            .producers
            .iter()
            .map(|(r, _)| r.clone())
            .chain(s.readers.iter().map(|(r, _)| r.clone()))
            .chain(std::iter::once(s.driver.clone()))
            .collect();
        rt().block_on(audit_s3log(&s.direct_log, &s.ops, &live, false));
    }
}

#[hegel::test(test_cases = 10)]
fn s3log_stateful_chaos_machine(tc: TestCase) {
    let inner = Arc::new(std::sync::Mutex::new(S3LogChaosInner::new()));
    hegel::stateful::machine(S3LogChaosMachine(inner.clone())).steps(16).run(tc);
    inner.lock().unwrap().final_drain_and_audit();
}
