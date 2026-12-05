mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt;
use hegel::TestCase;
use hegel::generators as gs;
use sqlog::s3log::client::S3Client;
use sqlog::s3log::{PutError, Store, bound, fx_name};
use sqlog::state::{Batch, Outcome, Proc, State, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_netem::io::NetEmWriteExt;
use uuid::Uuid;

use common::{NetEmControls, NetEmProfile, NetEmProxy, rt, start_s3mem};

fn parse_fx_name(s: &str) -> u64 {
    s[1..].bytes().fold(0u64, |n, d| {
        let d = match d {
            b'0'..=b'9' => d - b'0',
            b'A'..=b'Z' => d - b'A' + 10,
            b'a'..=b'z' => d - b'a' + 36,
            other => panic!("unexpected fx_name byte {other} in {s:?}"),
        };
        n * 62 + d as u64
    })
}

#[hegel::test(test_cases = 200)]
fn fx_name_monotonic_and_bijective(tc: TestCase) {
    let a = tc.draw(gs::integers::<u64>());
    let b = tc.draw(gs::integers::<u64>());
    let fa = fx_name(a);
    let fb = fx_name(b);
    assert_eq!(a.cmp(&b), fa.cmp(&fb), "order mismatch for {a} ({fa}) vs {b} ({fb})");
    assert_eq!(parse_fx_name(&fa), a);
    assert_eq!(parse_fx_name(&fb), b);
    assert!(fa.is_ascii());
    assert_eq!(fa.as_bytes()[0], b'a' + (fa.len() as u8 - 2));
}

#[hegel::test(test_cases = 200)]
fn bound_brackets_uuidv7_timestamps(tc: TestCase) {
    // Valid 48-bit millisecond timestamp range (with room for ms-1 and ms+1).
    let ms = tc.draw(gs::integers::<u64>().min_value(1).max_value((1u64 << 48) - 2));
    let at = |m: u64| {
        Uuid::new_v7(uuid::Timestamp::from_unix(
            uuid::NoContext,
            m / 1000,
            (m % 1000) as u32 * 1_000_000,
        ))
        .to_string()
    };
    let u_prev = at(ms - 1);
    let u_curr = at(ms);
    let b_curr = bound(ms);
    let b_next = bound(ms + 1);
    assert!(u_prev < b_curr, "{u_prev} !< {b_curr}");
    assert!(b_curr < u_curr, "{b_curr} !< {u_curr}");
    assert!(u_curr < b_next, "{u_curr} !< {b_next}");
}

/// Generates tricky S3 key suffixes containing URL/XML/UTF-8 edge cases.
fn tricky_suffix(tc: &TestCase) -> String {
    const ALPHABET: &[char] = &[
        'a', 'b', '0', '9', '/', ' ', '+', '%', '&', '<', '>', '"', '\'', '~', '*', '-', '_', '.',
        '(', ')', '=', '!', 'ü', '日',
    ];
    let len = tc.draw(gs::integers::<usize>().min_value(0).max_value(16));
    let mut s = String::with_capacity(len);
    for _ in 0..len {
        let idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(ALPHABET.len() - 1));
        s.push(ALPHABET[idx]);
    }
    s
}

#[hegel::test(test_cases = 40)]
fn s3_keys_and_listing_match_model_over_netem(tc: TestCase) {
    let dir_choices = ["p", "dir/sub", "a+b", "x%20y"];
    let dir_idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(dir_choices.len() - 1));
    let dir = dir_choices[dir_idx];

    let n_keys = tc.draw(gs::integers::<usize>().min_value(1).max_value(12));
    let mut entries = Vec::with_capacity(n_keys);
    for _ in 0..n_keys {
        let in_dir = tc.draw(gs::weighted_booleans(0.75));
        let suffix = tricky_suffix(&tc);
        let key = if in_dir {
            format!("{dir}/{suffix}")
        } else {
            // Keys outside `dir/` that share a prefix without slash.
            format!("{dir}0/{suffix}")
        };
        let body = tc.draw(gs::binary().max_size(128));
        entries.push((key, body));
    }

    // Choose a `start-after` cursor: empty, equal to `dir/`, or one of the keys / prefixes.
    let after_mode = tc.draw(gs::integers::<u8>().min_value(0).max_value(3));
    let after = match after_mode {
        0 => String::new(),
        1 => format!("{dir}/"),
        2 => entries[0].0.clone(),
        _ => format!("{dir}/{}", tricky_suffix(&tc)),
    };

    // Network impairment: either fragment writes down to 1-byte TCP segments, or inject latency.
    let c2s_slice = tc.draw(gs::integers::<usize>().min_value(0).max_value(32));
    let s2c_slice = tc.draw(gs::integers::<usize>().min_value(0).max_value(32));
    let delay_ms = if c2s_slice == 0 && s2c_slice == 0 {
        tc.draw(gs::integers::<u64>().min_value(0).max_value(5))
    } else {
        0
    };

    tc.note(&format!("dir={dir:?} after={after:?} slices=({c2s_slice},{s2c_slice}) keys={:?}", entries.iter().map(|(k, _)| k).collect::<Vec<_>>()));

    rt().block_on(async {
        let (upstream, server_task) = start_s3mem().await;
        let controls = NetEmControls::clean();
        controls.apply(NetEmProfile {
            c2s_delay_ms: delay_ms,
            s2c_delay_ms: delay_ms,
            c2s_slice,
            s2c_slice,
            ..Default::default()
        });
        let proxy = NetEmProxy::start(upstream, controls).await;
        let client = S3Client::new(&proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();

        let mut model: BTreeMap<String, (Vec<u8>, String)> = BTreeMap::new();
        for (key, body) in &entries {
            match client.create(key, Bytes::from(body.clone())).await {
                Ok(etag) => {
                    assert!(!model.contains_key(key), "create succeeded for already-existing key {key:?}");
                    model.insert(key.clone(), (body.clone(), etag));
                }
                Err(PutError::Condition) => {
                    assert!(model.contains_key(key), "create returned Condition for absent key {key:?}");
                }
                Err(PutError::Unknown(e)) => panic!("unexpected error creating {key:?}: {e:#}"),
            }
        }

        // Verify GET + CAS update + stale ETag rejection for every stored key.
        for (key, (want_body, etag)) in model.clone() {
            let got = client.get(&key).await.unwrap().expect("created key missing");
            assert_eq!(got.0.as_ref(), want_body.as_slice(), "body mismatch for {key:?}");
            assert_eq!(got.1, etag, "etag mismatch for {key:?}");

            // Stale ETag must fail with PutError::Condition.
            let stale = client.update(&key, "\"definitely-stale\"", Bytes::from_static(b"nope")).await;
            assert!(matches!(stale, Err(PutError::Condition)), "stale update succeeded for {key:?}: {stale:?}");

            // Valid ETag must succeed and change the body and ETag.
            let new_body = b"updated-payload".to_vec();
            let new_etag = client.update(&key, &etag, Bytes::from(new_body.clone())).await.unwrap();
            assert_ne!(new_etag, etag);
            model.insert(key.clone(), (new_body, new_etag));
        }

        // Verify ListObjectsV2 matches the BTreeMap model strictly!
        let prefix = format!("{dir}/");
        let want_list: Vec<String> = model
            .keys()
            .filter(|k| k.starts_with(&prefix) && (after.is_empty() || k.as_str() > after.as_str()))
            .cloned()
            .collect();

        let got_list: Vec<String> = client.list(dir, &after).try_collect().await.unwrap();
        assert_eq!(got_list, want_list, "list({dir:?}, {after:?}) diverged from model");

        proxy.shutdown();
        server_task.abort();
    });
}

#[derive(Clone, Debug)]
enum BodyFraming {
    ContentLength,
    Chunked { chunk_sizes: Vec<usize>, trailers: Vec<(String, String)> },
    CloseDelimited,
}

#[hegel::test(test_cases = 50)]
fn s3client_http11_framing_under_netem_slicing(tc: TestCase) {
    let body = tc.draw(gs::binary().max_size(4096));
    let send_100 = tc.draw(gs::booleans());
    let close_header_kind = tc.draw(gs::integers::<u8>().min_value(0).max_value(3));
    let framing_kind = tc.draw(gs::integers::<u8>().min_value(0).max_value(2));
    let framing = match framing_kind {
        0 => BodyFraming::ContentLength,
        1 => {
            let chunks = tc.draw(gs::vecs(gs::integers::<usize>().min_value(1).max_value(512)).min_size(1).max_size(12));
            let n_trailers = tc.draw(gs::integers::<usize>().min_value(0).max_value(3));
            let mut trailers = Vec::new();
            for i in 0..n_trailers {
                trailers.push((format!("X-Trailer-{i}"), format!("val-{i}")));
            }
            BodyFraming::Chunked { chunk_sizes: chunks, trailers }
        }
        _ => BodyFraming::CloseDelimited,
    };
    let trailing_garbage = tc.draw(gs::weighted_booleans(0.25));
    let slice_size = tc.draw(gs::integers::<usize>().min_value(1).max_value(24));
    let delay_ms = if slice_size >= 16 {
        tc.draw(gs::integers::<u64>().min_value(0).max_value(1))
    } else {
        0
    };

    tc.note(&format!(
        "body_len={} send_100={send_100} close_kind={close_header_kind} framing={framing:?} trailing={trailing_garbage} slice={slice_size}",
        body.len()
    ));

    rt().block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let body_clone = body.clone();
        let framing_clone = framing.clone();

        let server = tokio::spawn(async move {
            // Serve up to 2 requests so we also verify connection reuse vs non-reuse!
            let mut served = 0usize;
            while served < 2 {
                let Ok((stream, _)) = listener.accept().await else { break };
                let (mut r, w) = stream.into_split();
                let mut w = w
                    .slice_writes(slice_size)
                    .delay_writes(Duration::from_millis(delay_ms));

                loop {
                    // Drain one HTTP/1.1 GET request header block.
                    let mut req_buf = Vec::new();
                    let mut tmp = [0u8; 512];
                    let mut eof = false;
                    while !req_buf.windows(4).any(|win| win == b"\r\n\r\n") {
                        match r.read(&mut tmp).await {
                            Ok(0) | Err(_) => {
                                eof = true;
                                break;
                            }
                            Ok(n) => req_buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    if eof {
                        break;
                    }
                    served += 1;

                    let mut resp = Vec::new();
                    if send_100 {
                        resp.extend_from_slice(b"HTTP/1.1 100 Continue\r\n\r\n");
                    }
                    resp.extend_from_slice(b"HTTP/1.1 200 OK\r\nETag: \"abc123\"\r\n");
                    match close_header_kind {
                        1 => resp.extend_from_slice(b"Connection: close\r\n"),
                        2 => resp.extend_from_slice(b"Connection: keep-alive, close\r\n"),
                        3 => resp.extend_from_slice(b"Connection:  Close \r\n"),
                        _ => {}
                    }

                    let mut must_close = close_header_kind != 0;
                    match &framing_clone {
                        BodyFraming::ContentLength => {
                            resp.extend_from_slice(format!("Content-Length: {}\r\n\r\n", body_clone.len()).as_bytes());
                            resp.extend_from_slice(&body_clone);
                        }
                        BodyFraming::Chunked { chunk_sizes, trailers } => {
                            resp.extend_from_slice(b"Transfer-Encoding: chunked\r\n\r\n");
                            let mut off = 0;
                            let mut ci = 0;
                            while off < body_clone.len() {
                                let sz = chunk_sizes[ci % chunk_sizes.len()].min(body_clone.len() - off);
                                ci += 1;
                                resp.extend_from_slice(format!("{sz:x}\r\n").as_bytes());
                                resp.extend_from_slice(&body_clone[off..off + sz]);
                                resp.extend_from_slice(b"\r\n");
                                off += sz;
                            }
                            resp.extend_from_slice(b"0\r\n");
                            for (k, v) in trailers {
                                resp.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
                            }
                            resp.extend_from_slice(b"\r\n");
                        }
                        BodyFraming::CloseDelimited => {
                            must_close = true;
                            resp.extend_from_slice(b"\r\n");
                            resp.extend_from_slice(&body_clone);
                        }
                    }

                    if trailing_garbage && !matches!(framing_clone, BodyFraming::CloseDelimited) {
                        resp.extend_from_slice(b"EXTRA_TRAILING_BYTES");
                        must_close = true;
                    }

                    let _ = w.write_all(&resp).await;
                    let _ = w.flush().await;
                    if must_close {
                        if !matches!(framing_clone, BodyFraming::CloseDelimited) {
                            // Delay FIN slightly in a background task so the client must honor
                            // `Connection: close` (or trailing bytes) rather than relying on immediate EOF.
                            tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_millis(50)).await;
                                let _ = w.shutdown().await;
                                drop(r);
                            });
                        } else {
                            let _ = w.shutdown().await;
                        }
                        break;
                    }
                    if served >= 2 {
                        break;
                    }
                }
            }
        });

        let client = S3Client::new(&format!("http://{addr}"), "sqlog", "ak", "sk", "us-east-1").unwrap();
        for req_i in 0..2 {
            let got = client.get(&format!("k/{req_i}")).await.unwrap_or_else(|e| {
                panic!("request {req_i} failed: {e:#}");
            });
            let (got_body, got_etag) = got.expect("expected 200 Some");
            assert_eq!(got_body.as_ref(), body.as_slice(), "body mismatch on req {req_i}");
            assert_eq!(got_etag, "\"abc123\"", "etag mismatch on req {req_i}");
        }

        server.abort();
    });
}

#[hegel::test(test_cases = 25)]
fn s3client_malformed_chunked_frames_rejected_not_accepted_or_panicking(tc: TestCase) {
    let bad_kind = tc.draw(gs::integers::<u8>().min_value(0).max_value(3));
    let slice_size = tc.draw(gs::integers::<usize>().min_value(1).max_value(8));

    let raw_response: Vec<u8> = match bad_kind {
        // Chunk data NOT terminated by CRLF (e.g. wire corruption flipped \r\n to XX).
        0 => b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nabcdXX0\r\n\r\n".to_vec(),
        // Huge hex chunk size that would overflow `n + size + 2`.
        1 => b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffff\r\nabcd\r\n".to_vec(),
        // Truncated chunked body (EOF before 0\r\n\r\n).
        2 => b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n".to_vec(),
        // Truncated Content-Length body.
        _ => b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort".to_vec(),
    };

    rt().block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let Ok((stream, _)) = listener.accept().await else { return };
            let (mut r, w) = stream.into_split();
            let mut buf = [0u8; 1024];
            let _ = r.read(&mut buf).await;
            let mut w = w.slice_writes(slice_size);
            let _ = w.write_all(&raw_response).await;
            let _ = w.flush().await;
            let _ = w.shutdown().await;
        });

        let client = S3Client::new(&format!("http://{addr}"), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let res = client.get("corrupt-key").await;
        assert!(res.is_err(), "malformed HTTP response kind={bad_kind} was silently accepted: {res:?}");
        server.abort();
    });
}

#[hegel::test(test_cases = 25)]
fn s3client_wire_corruption_and_termination_recovers_cleanly(tc: TestCase) {
    let corrupt_prob = tc.draw(gs::floats::<f64>().min_value(0.0).max_value(0.15));
    let term_prob = tc.draw(gs::floats::<f64>().min_value(0.05).max_value(0.35));
    let slice_size = tc.draw(gs::integers::<usize>().min_value(1).max_value(32));
    let n_ops = tc.draw(gs::integers::<usize>().min_value(5).max_value(20));

    rt().block_on(async {
        let (upstream, server_task) = start_s3mem().await;
        let controls = NetEmControls::clean();
        let proxy = NetEmProxy::start(upstream, controls.clone()).await;
        let direct = S3Client::new(&format!("http://{upstream}"), "sqlog", "ak", "sk", "us-east-1").unwrap();
        let impaired = S3Client::new(&proxy.http_endpoint(), "sqlog", "ak", "sk", "us-east-1").unwrap();

        // Seed known ground-truth keys directly before chaos begins.
        let mut truth: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for i in 0..8 {
            let key = format!("seed/k{i}");
            let val = format!("value-for-key-{i}-{}", "x".repeat(i * 17)).into_bytes();
            direct.create(&key, Bytes::from(val.clone())).await.unwrap();
            truth.insert(key, val);
        }

        // Enable netem chaos: slicing + termination + corruption.
        controls.apply(NetEmProfile {
            c2s_slice: slice_size,
            s2c_slice: slice_size,
            c2s_terminate: term_prob,
            s2c_terminate: term_prob,
            c2s_corrupt: corrupt_prob,
            s2c_corrupt: corrupt_prob,
            ..Default::default()
        });

        for i in 0..n_ops {
            let key = format!("seed/k{}", i % 8);
            // Under corruption/termination, errors are expected — panics are NEVER allowed.
            let _ = impaired.get(&key).await;
            let dyn_key = format!("chaos/k{i}");
            let _ = impaired.create(&dyn_key, Bytes::from(format!("payload-{i}"))).await;
            if i % 5 == 0 {
                controls.kill_all();
            }
        }

        // Heal the network completely. The connection pool MUST NOT be poisoned!
        controls.heal();
        controls.kill_all();

        for (key, want) in &truth {
            // At most one stale idle conn might fail once if FIN raced with kill_all; retry once on transport err.
            let got = match impaired.get(key).await {
                Ok(v) => v,
                Err(_) => impaired.get(key).await.unwrap(),
            };
            let (body, _) = got.expect("seeded key disappeared");
            assert_eq!(body.as_ref(), want.as_slice(), "pool desync/wrong body after heal for {key}");
        }

        proxy.shutdown();
        server_task.abort();
    });
}

// --- Stateful Hegel test for `sqlog::state::State` (KV stored procedures, dedup, conservation) ---

struct KvStateMachine {
    replica_a: State,
    replica_b: State,
    next_seq: u64,
    total_funds: i64,
    writer_batch: [u64; 3],
    history_batches: Vec<Vec<u8>>,
    accounts: Vec<String>,
    text_keys: BTreeSet<String>,
}

impl KvStateMachine {
    fn new() -> Self {
        let accounts = (0..5).map(|i| format!("acct/{i}")).collect::<Vec<_>>();
        let mut replica_a = State::default();
        let mut replica_b = State::default();
        // Seed initial balances: 100 each = 500 total.
        let init_txns: Vec<Proc> = accounts
            .iter()
            .map(|k| Proc::Put { key: k.clone(), value: Value::Int(100) })
            .collect();
        let init_batch = Batch { writer: 999, batch_no: 1, txns: init_txns }.encode();
        replica_a.apply(0, &init_batch).unwrap();
        replica_b.apply(0, &init_batch).unwrap();
        Self {
            replica_a,
            replica_b,
            next_seq: 1,
            total_funds: 500,
            writer_batch: [0; 3],
            history_batches: vec![init_batch],
            accounts,
            text_keys: BTreeSet::new(),
        }
    }

    fn apply_raw(&mut self, bytes: &[u8]) {
        let a = self.replica_a.apply(self.next_seq, bytes);
        let b = self.replica_b.apply(self.next_seq, bytes);
        assert_eq!(a.as_ref().map(|x| &x.outcomes), b.as_ref().map(|x| &x.outcomes));
        self.next_seq += 1;
    }
}

#[hegel::state_machine]
impl KvStateMachine {
    #[rule]
    fn transfer_batch(&mut self, tc: TestCase) {
        let writer_idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(2));
        let n = tc.draw(gs::integers::<usize>().min_value(1).max_value(5));
        let mut txns = Vec::with_capacity(n);
        for _ in 0..n {
            let from = tc.draw(gs::integers::<usize>().min_value(0).max_value(self.accounts.len() - 1));
            let to = tc.draw(gs::integers::<usize>().min_value(0).max_value(self.accounts.len() - 1));
            let amount = tc.draw(gs::integers::<i64>().min_value(-10).max_value(150));
            txns.push(Proc::Transfer {
                from: self.accounts[from].clone(),
                to: self.accounts[to].clone(),
                amount,
            });
        }
        self.writer_batch[writer_idx] += 1;
        let bytes = Batch {
            writer: writer_idx as u64 + 1,
            batch_no: self.writer_batch[writer_idx],
            txns,
        }
        .encode();
        self.history_batches.push(bytes.clone());
        self.apply_raw(&bytes);
    }

    #[rule]
    fn replay_duplicate_batch(&mut self, tc: TestCase) {
        tc.assume(!self.history_batches.is_empty());
        let idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(self.history_batches.len() - 1));
        let bytes = self.history_batches[idx].clone();
        let before_hash = self.replica_a.kv.clone();
        let before_dups = self.replica_a.duplicates_skipped;
        self.apply_raw(&bytes);
        assert_eq!(self.replica_a.kv, before_hash, "duplicate batch mutated state!");
        assert_eq!(self.replica_a.duplicates_skipped, before_dups + 1);
    }

    #[rule]
    fn inject_corrupt_record(&mut self, tc: TestCase) {
        let garbage = tc.draw(gs::binary().min_size(1).max_size(32));
        // Only test genuinely undecodable records (skip accidental valid msgpack).
        tc.assume(Batch::decode(&garbage).is_none());
        let before_kv = self.replica_a.kv.clone();
        self.apply_raw(&garbage);
        assert_eq!(self.replica_a.kv, before_kv);
    }

    #[rule]
    fn put_or_delete_text_key(&mut self, tc: TestCase) {
        let writer_idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(2));
        let k = format!("meta/{}", tc.draw(gs::integers::<u8>().min_value(0).max_value(4)));
        let delete = tc.draw(gs::booleans());
        let proc = if delete {
            self.text_keys.remove(&k);
            Proc::Delete { key: k }
        } else {
            self.text_keys.insert(k.clone());
            Proc::Put { key: k, value: Value::Text(tc.draw(gs::text().max_size(16))) }
        };
        self.writer_batch[writer_idx] += 1;
        let bytes = Batch {
            writer: writer_idx as u64 + 1,
            batch_no: self.writer_batch[writer_idx],
            txns: vec![proc],
        }
        .encode();
        self.history_batches.push(bytes.clone());
        self.apply_raw(&bytes);
    }

    #[rule]
    fn incr_text_key_aborts(&mut self, tc: TestCase) {
        tc.assume(!self.text_keys.is_empty());
        let keys: Vec<_> = self.text_keys.iter().cloned().collect();
        let k = keys[tc.draw(gs::integers::<usize>().min_value(0).max_value(keys.len() - 1))].clone();
        let writer_idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(2));
        self.writer_batch[writer_idx] += 1;
        let bytes = Batch {
            writer: writer_idx as u64 + 1,
            batch_no: self.writer_batch[writer_idx],
            txns: vec![Proc::Incr { key: k, by: 5 }],
        }
        .encode();
        let applied = self.replica_a.apply(self.next_seq, &bytes).unwrap();
        let applied_b = self.replica_b.apply(self.next_seq, &bytes).unwrap();
        self.next_seq += 1;
        assert!(matches!(applied.outcomes[0], Outcome::Aborted(_)));
        assert_eq!(applied.outcomes, applied_b.outcomes);
        self.history_batches.push(bytes);
    }

    #[invariant]
    fn replicas_identical_and_money_conserved(&self, _: TestCase) {
        assert_eq!(self.replica_a.hash(), self.replica_b.hash(), "replica state hashes diverged");
        assert_eq!(self.replica_a.kv, self.replica_b.kv);
        let mut sum = 0i64;
        for acct in &self.accounts {
            match self.replica_a.kv.get(acct) {
                Some(Value::Int(v)) => {
                    assert!(*v >= 0, "negative balance on {acct}: {v}");
                    sum += *v;
                }
                other => panic!("unexpected account value on {acct}: {other:?}"),
            }
        }
        assert_eq!(sum, self.total_funds, "money not conserved: got {sum}, expected {}", self.total_funds);
    }
}

#[hegel::test(test_cases = 100)]
fn kv_state_machine_hegel_stateful(tc: TestCase) {
    hegel::stateful::machine(KvStateMachine::new()).steps(30).run(tc);
}
