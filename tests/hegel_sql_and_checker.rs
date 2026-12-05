use std::collections::{BTreeMap, BTreeSet};

use hegel::TestCase;
use hegel::generators as gs;
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value as Json, json};
use sqlog::sim::checker::{Mop, Op, Order, Status, check};
use sqlog::sql::js;
use sqlog::sql::model::{self, PageDelta};
use sqlog::sql::vfs::{self, PAGE_SIZE, Page, PageStore};

// =========================================================================
// 1. PageDelta / zstd+msgpack codec properties
// =========================================================================

#[hegel::test(test_cases = 60)]
fn sql_page_delta_roundtrip_and_invalid_rejected(tc: TestCase) {
    let pgno = tc.draw(gs::integers::<u32>().min_value(1).max_value(10_000));
    let has_base = tc.draw(gs::booleans());
    let base_fill = tc.draw(gs::integers::<u8>());
    let mutate_count = tc.draw(gs::integers::<usize>().min_value(0).max_value(PAGE_SIZE));

    let base: Option<Page> = has_base.then(|| vec![base_fill; PAGE_SIZE].into());
    let mut next_vec = base.as_ref().map(|b| b.to_vec()).unwrap_or_else(|| vec![0u8; PAGE_SIZE]);

    // Apply sparse or dense mutations so both XOR and full-page branches are exercised.
    let stride = PAGE_SIZE.checked_div(mutate_count).unwrap_or(1).max(1);
    let delta_byte = tc.draw(gs::integers::<u8>().min_value(1).max_value(255));
    for i in (0..PAGE_SIZE).step_by(stride).take(mutate_count) {
        next_vec[i] ^= delta_byte;
    }
    let next: Page = next_vec.into();

    let d = model::delta(pgno, &next, base.as_ref());
    assert_eq!(d.pgno, pgno);
    assert_eq!(d.data.len(), PAGE_SIZE);

    // Check XOR heuristic matches expectation.
    if let Some(ref b) = base {
        let diff_bytes = next.iter().zip(b.iter()).filter(|(x, y)| x != y).count();
        assert_eq!(d.xor, diff_bytes < PAGE_SIZE / 2);
    } else {
        assert!(!d.xor);
    }

    // Encode -> decode -> undelta must reproduce `next` bit-for-bit.
    let wire = model::encode(&d);
    let d2: PageDelta = model::decode(&wire).expect("delta decode");
    let reconstructed = model::undelta(&d2, base.as_ref()).expect("undelta");
    assert_eq!(reconstructed.as_ref(), next.as_ref());

    // Malformed deltas must return Err, never panic.
    let bad_len = PageDelta { pgno, xor: false, data: vec![0u8; PAGE_SIZE - 1] };
    assert!(model::undelta(&bad_len, base.as_ref()).is_err());

    let xor_no_base = PageDelta { pgno, xor: true, data: vec![0u8; PAGE_SIZE] };
    assert!(model::undelta(&xor_no_base, None).is_err());
}

// =========================================================================
// 2. PageStore stateful model (including shrink/grow & pinned snapshots!)
// =========================================================================

struct PageStoreModel {
    store: std::sync::Arc<PageStore>,
    /// Exact committed snapshots by version: version -> (db_pages, pgno -> page)
    history: BTreeMap<u64, (u32, BTreeMap<u32, Vec<u8>>)>,
    /// Open SQLite snapshot connections pinned at specific versions, via the VFS.
    vfs_name: String,
    next_version: u64,
}

impl PageStoreModel {
    fn new() -> Self {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let vfs_name = format!("hegel-vfs-{id}");
        let store = PageStore::new();
        vfs::register_store(&vfs_name, store.clone());
        let mut history = BTreeMap::new();
        history.insert(0, (0, BTreeMap::new()));
        Self {
            store,
            history,
            vfs_name,
            next_version: 1,
        }
    }

    fn expected_pages(&self, v: u64) -> Vec<Vec<u8>> {
        let (size, map) = &self.history[&v];
        (1..=*size)
            .map(|p| map.get(&p).cloned().unwrap_or_else(|| vec![0u8; PAGE_SIZE]))
            .collect()
    }
}

#[hegel::state_machine]
impl PageStoreModel {
    #[rule(weight = 4)]
    fn install_next_version(&mut self, tc: TestCase) {
        let new_size = tc.draw(gs::integers::<u32>().min_value(0).max_value(8));
        let n_writes = tc.draw(gs::integers::<usize>().min_value(0).max_value(4));
        let prev_v = self.next_version - 1;
        let (_, prev_map) = &self.history[&prev_v];
        // Truncating to `new_size` MUST logically drop all pages > new_size.
        let mut next_map: BTreeMap<u32, Vec<u8>> = prev_map
            .iter()
            .filter(|&(&pgno, _)| pgno <= new_size)
            .map(|(&k, v)| (k, v.clone()))
            .collect();

        let mut pages_to_install = Vec::new();
        let mut written = BTreeSet::new();
        for _ in 0..n_writes {
            if new_size == 0 {
                break;
            }
            let pgno = tc.draw(gs::integers::<u32>().min_value(1).max_value(new_size));
            if !written.insert(pgno) {
                continue;
            }
            let fill = tc.draw(gs::integers::<u8>().min_value(1).max_value(255));
            let mut data = vec![0u8; PAGE_SIZE];
            data[0] = fill;
            data[PAGE_SIZE - 1] = fill ^ 0x55;
            next_map.insert(pgno, data.clone());
            pages_to_install.push((pgno, Page::from(data)));
        }
        pages_to_install.sort_by_key(|(p, _)| *p);

        let v = self.next_version;
        let jump = tc.draw(gs::sampled_from(vec![0u64, 0, 0, 5]));
        let target_v = v + jump;
        self.store.install_at(target_v, pages_to_install, new_size);
        self.history.insert(target_v, (new_size, next_map));
        self.next_version = target_v + 1;
    }

    #[rule(weight = 2)]
    fn shrink_then_regrow_sparse(&mut self, tc: TestCase) {
        // Explicit targeted shrink -> sparse regrow transition!
        let prev_v = self.next_version - 1;
        let (prev_size, prev_map) = &self.history[&prev_v];
        let shrink_to = if *prev_size > 1 {
            tc.draw(gs::integers::<u32>().min_value(0).max_value(*prev_size - 1))
        } else {
            0
        };
        let v1 = self.next_version;
        self.store.install_at(v1, vec![], shrink_to);
        let shrunk_map: BTreeMap<u32, Vec<u8>> = prev_map
            .iter()
            .filter(|&(&p, _)| p <= shrink_to)
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        self.history.insert(v1, (shrink_to, shrunk_map.clone()));

        let grow_to = shrink_to + tc.draw(gs::integers::<u32>().min_value(1).max_value(4));
        let v2 = v1 + 1;
        // Grow without writing the intermediate pages between shrink_to+1 and grow_to!
        let top_fill = tc.draw(gs::integers::<u8>().min_value(1).max_value(255));
        let mut top_page = vec![0u8; PAGE_SIZE];
        top_page[0] = top_fill;
        let mut grown_map = shrunk_map;
        grown_map.insert(grow_to, top_page.clone());
        self.store.install_at(v2, vec![(grow_to, Page::from(top_page))], grow_to);
        self.history.insert(v2, (grow_to, grown_map));
        self.next_version = v2 + 1;
    }

    #[invariant]
    fn latest_matches_model(&self, _tc: TestCase) {
        let v = self.next_version - 1;
        assert_eq!(self.store.latest(), v);
        let expected = self.expected_pages(v);
        assert_eq!(self.store.latest_size() as usize, expected.len());
        let actual = self.store.capture();
        assert_eq!(actual.len(), expected.len());
        for (i, (got, want)) in actual.iter().zip(expected.iter()).enumerate() {
            assert_eq!(
                got.as_ref(),
                want.as_slice(),
                "PageStore page {} at version {v} diverged from model (possible zombie page after truncate!)",
                i + 1
            );
        }
        let want_pages: Vec<Page> = expected.into_iter().map(Page::from).collect();
        assert_eq!(self.store.digest(), vfs::digest(&want_pages));
        // Also verify `latest_page(pgno)` for pages beyond `latest_size` returns None!
        let sz = self.store.latest_size();
        for p in (sz + 1)..=(sz + 4) {
            assert!(
                self.store.latest_page(p).is_none(),
                "latest_page({p}) returned stale data past latest_size={sz} at version {v}"
            );
        }
        // Keep vfs_name live
        assert!(!self.vfs_name.is_empty());
    }
}

#[hegel::test(test_cases = 35)]
fn page_store_stateful_model_shrink_and_regrow(tc: TestCase) {
    hegel::stateful::machine(PageStoreModel::new()).steps(18).run(tc);
}

#[hegel::test(test_cases = 15)]
fn sqlite_vfs_vacuum_shrink_and_snapshot_isolation(tc: TestCase) {
    static ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let name = format!("hegel-sqlvfs-{}", ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
    let store = PageStore::new();
    vfs::register_store(&name, store.clone());

    let n_rows = tc.draw(gs::integers::<usize>().min_value(30).max_value(120));
    let payload_len = tc.draw(gs::integers::<usize>().min_value(100).max_value(600));
    let keep_mod = tc.draw(gs::integers::<usize>().min_value(3).max_value(10));

    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let exec = Connection::open_with_flags_and_vfs(vfs::path(&name, true), flags, vfs::VFS_NAME).unwrap();
    exec.execute_batch(&format!(
        "PRAGMA page_size={PAGE_SIZE}; PRAGMA journal_mode=MEMORY; PRAGMA synchronous=OFF; \
         PRAGMA auto_vacuum=FULL; CREATE TABLE items(id INTEGER PRIMARY KEY, body TEXT);"
    ))
    .unwrap();
    store.commit_pending();

    // Insert enough data to span many pages.
    exec.execute_batch("BEGIN").unwrap();
    let pad = "x".repeat(payload_len);
    for i in 0..n_rows {
        exec.execute("INSERT INTO items VALUES (?1, ?2)", (i as i64, format!("{i}-{pad}"))).unwrap();
    }
    exec.execute_batch("COMMIT").unwrap();
    let v_full = store.commit_pending();
    let size_full = store.latest_size();

    // Open a snapshot reader pinned at `v_full` BEFORE shrinking!
    let rflags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let snap = Connection::open_with_flags_and_vfs(vfs::path(&name, false), rflags, vfs::VFS_NAME).unwrap();
    snap.execute_batch("BEGIN").unwrap();
    let snap_count_before: i64 = snap.query_row("SELECT count(*) FROM items", [], |r| r.get(0)).unwrap();
    assert_eq!(snap_count_before, n_rows as i64);

    // Delete most rows so auto_vacuum=FULL truncates the database file!
    exec.execute("DELETE FROM items WHERE id % ?1 != 0", [keep_mod as i64]).unwrap();
    let v_shrunk = store.commit_pending();
    assert!(v_shrunk > v_full);
    let size_shrunk = store.latest_size();

    // Now regrow the database past its old size.
    exec.execute_batch("BEGIN").unwrap();
    for i in n_rows..(n_rows * 2) {
        exec.execute("INSERT INTO items VALUES (?1, ?2)", (i as i64, format!("new-{i}-{pad}"))).unwrap();
    }
    exec.execute_batch("COMMIT").unwrap();
    store.commit_pending();

    // The pinned snapshot must STILL see the exact v_full row count and pass integrity_check!
    let snap_count_after: i64 = snap.query_row("SELECT count(*) FROM items", [], |r| r.get(0)).unwrap();
    assert_eq!(snap_count_after, n_rows as i64);
    let snap_ic: String = snap.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(snap_ic, "ok");
    snap.execute_batch("COMMIT").unwrap();

    // Latest snapshot must also pass integrity_check and reflect shrunk + regrown rows.
    let ic: String = exec.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ic, "ok");
    let expected_kept = (0..n_rows).filter(|i| i % keep_mod == 0).count() + n_rows;
    let final_count: i64 = exec.query_row("SELECT count(*) FROM items", [], |r| r.get(0)).unwrap();
    assert_eq!(final_count, expected_kept as i64);
    tc.note(&format!("pages: full={size_full} shrunk={size_shrunk} final={}", store.latest_size()));
}

// =========================================================================
// 3. QuickJS sandbox isolation, prototype freeze, & rollback fuzzing
// =========================================================================

#[hegel::test(test_cases = 40)]
fn quickjs_sandbox_isolation_and_adversarial_scripts(tc: TestCase) {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE kv(k TEXT PRIMARY KEY, v INTEGER); INSERT INTO kv VALUES ('a', 10);").unwrap();

    let attacks = vec![
        // Escape / prototype pollution attempts across exotic intrinsics:
        "globalThis.pwn = 1; return 1;",
        "Object.prototype.pwn = 1; return 1;",
        "Array.prototype.pwn = 1; return 1;",
        "Object.getPrototypeOf(async function(){}).pwn = 1; return 1;",
        "Object.getPrototypeOf(async function*(){}).pwn = 1; return 1;",
        "Object.getPrototypeOf((async function*(){})()).pwn = 1; return 1;",
        "Object.getPrototypeOf(new Int32Array(0)).pwn = 1; return 1;",
        "Object.getPrototypeOf(Uint8Array.prototype).pwn = 1; return 1;",
        "Promise.prototype.pwn = 1; return 1;",
        "Error.prototype.pwn = 1; return 1;",
        "TypeError.prototype.pwn = 1; return 1;",
        "RegExp.prototype.pwn = 1; return 1;",
        "Map.prototype.pwn = 1; return 1;",
        "Set.prototype.pwn = 1; return 1;",
        "Date.prototype.pwn = 1; return 1;",
        "db.exec = () => 999; return 1;",
        // Wrapper breakout attempts:
        "return 1; }); globalThis.escaped = 1; (function() {",
        "return 1; }) + (function() { return 2;",
        // Non-JSON / tricky return values:
        "const o = {}; o.self = o; return o;",
        "return undefined;",
        "return NaN;",
        "return Infinity;",
        "return () => 1;",
        "return Symbol('s');",
        // Resource exhaustion:
        "for (;;) {}",
        "function f() { return f() + 1; } return f();",
        // Bad db API calls:
        "return db.query('SELECT * FROM nonexistent_table');",
        "return db.query('SELECT ?1', 12345);",
        "return db.exec('INVALID SQL SYNTAX');",
        // Uncaught promise rejection after returning:
        "Promise.resolve().then(() => { throw new Error('async boom'); }); return 'ok';",
        // Promise mutating DB after main throws:
        "Promise.resolve().then(() => db.exec(\"INSERT INTO kv VALUES ('ghost', 1)\")); throw new Error('sync boom');",
    ];

    let n_steps = tc.draw(gs::integers::<usize>().min_value(3).max_value(10));
    for _ in 0..n_steps {
        let code = tc.draw(gs::sampled_from(attacks.clone()));
        let arg = tc.draw(gs::sampled_from(vec![json!(null), json!(42), json!({"x": "hello"})]));
        conn.execute_batch("SAVEPOINT sp").unwrap();
        let res = js::run(&conn, code, &arg);
        match res {
            Ok(_) => conn.execute_batch("RELEASE sp").unwrap(),
            Err(_) => conn.execute_batch("ROLLBACK TO sp; RELEASE sp").unwrap(),
        }

        // Verify NO state leaked onto any intrinsic or prototype!
        let probe = r#"
            const af = async function(){};
            const ag = async function*(){};
            const checks = [
                typeof pwn,
                ({}).pwn ?? null,
                [].pwn ?? null,
                Object.getPrototypeOf(af).pwn ?? null,
                Object.getPrototypeOf(ag).pwn ?? null,
                Object.getPrototypeOf(ag()).pwn ?? null,
                Object.getPrototypeOf(new Int32Array(0)).pwn ?? null,
                Object.getPrototypeOf(Uint8Array.prototype).pwn ?? null,
                Promise.prototype.pwn ?? null,
                Error.prototype.pwn ?? null,
                TypeError.prototype.pwn ?? null,
                RegExp.prototype.pwn ?? null,
                Map.prototype.pwn ?? null,
                Set.prototype.pwn ?? null,
                Date.prototype.pwn ?? null,
                globalThis.escaped ?? null,
            ];
            return checks;
        "#;
        let probe_res = js::run(&conn, probe, &Json::Null).expect("probe after attack failed");
        let expected = json!([
            "undefined", null, null, null, null, null, null, null,
            null, null, null, null, null, null, null, null
        ]);
        assert_eq!(probe_res, expected, "STATE LEAKED after running JS snippet: {code}");

        // Verify failed transaction rolled back any ghost inserts!
        let ghosts: i64 = conn.query_row("SELECT count(*) FROM kv WHERE k = 'ghost'", [], |r| r.get(0)).unwrap();
        assert_eq!(ghosts, 0, "aborted JS promise left ghost row in DB after: {code}");
    }
}

// =========================================================================
// 4. Elle strict serializability checker soundness & completeness props
// =========================================================================

#[hegel::test(test_cases = 60)]
fn elle_checker_accepts_all_valid_serial_and_stale_histories(tc: TestCase) {
    let n_keys = tc.draw(gs::integers::<u64>().min_value(1).max_value(4));
    let n_ops = tc.draw(gs::integers::<usize>().min_value(3).max_value(18));

    // Simulate a strictly serializable execution with snapshots so we can generate
    // Strict, Session, and Stale queries alongside Ok, Aborted, and Unknown txns!
    let mut state: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let mut snapshots: Vec<BTreeMap<u64, Vec<u64>>> = vec![state.clone()]; // index = version
    let mut node_ver: BTreeMap<u64, usize> = BTreeMap::new();
    let mut client_last_ver: BTreeMap<u64, usize> = BTreeMap::new();
    let mut ops: Vec<Op> = Vec::new();
    let mut next_val = 1u64;
    let mut tick = 0u64;

    for _ in 0..n_ops {
        let client = tc.draw(gs::integers::<u64>().min_value(0).max_value(2));
        let node = tc.draw(gs::integers::<u64>().min_value(0).max_value(2));
        let is_txn = tc.draw(gs::booleans());
        let n_mops = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));

        // Non-overlapping serial invocation times (strictly ordered in real time).
        tick += 1;
        let invoke = tick;
        tick += 1;
        let complete = tick;

        if is_txn {
            let status = tc.draw(gs::sampled_from(vec![Status::Ok, Status::Ok, Status::Aborted, Status::Unknown]));
            let unknown_took_effect = status == Status::Unknown && tc.draw(gs::booleans());
            let applied = status == Status::Ok || unknown_took_effect;

            let mut mops = Vec::new();
            let mut local = state.clone();
            for _ in 0..n_mops {
                let key = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
                if tc.draw(gs::booleans()) {
                    let val = next_val;
                    next_val += 1;
                    local.entry(key).or_default().push(val);
                    mops.push(Mop::Append { key, val });
                } else {
                    let list = if status == Status::Ok {
                        Some(local.get(&key).cloned().unwrap_or_default())
                    } else {
                        None
                    };
                    mops.push(Mop::Read { key, list });
                }
            }
            if applied {
                state = local;
                snapshots.push(state.clone());
                let cur_v = snapshots.len() - 1;
                if status == Status::Ok {
                    client_last_ver.insert(client, cur_v);
                    // Advance node_ver at least to cur_v if this node served it.
                    let nv = node_ver.entry(node).or_insert(0);
                    *nv = (*nv).max(cur_v);
                }
            }
            ops.push(Op {
                client,
                node,
                txn: true,
                order: Order::Strict,
                invoke,
                complete,
                status,
                mops,
            });
        } else {
            let order = tc.draw(gs::sampled_from(vec![Order::Strict, Order::Session, Order::Stale]));
            let latest = snapshots.len() - 1;
            let min_v = match order {
                Order::Strict => latest,
                Order::Session => (*client_last_ver.get(&client).unwrap_or(&0)).max(*node_ver.get(&node).unwrap_or(&0)),
                Order::Stale => *node_ver.get(&node).unwrap_or(&0),
            };
            let chosen_v = if min_v >= latest {
                latest
            } else {
                tc.draw(gs::integers::<usize>().min_value(min_v).max_value(latest))
            };
            node_ver.insert(node, chosen_v);

            let snap = &snapshots[chosen_v];
            let mut mops = Vec::new();
            for _ in 0..n_mops {
                let key = tc.draw(gs::integers::<u64>().min_value(0).max_value(n_keys - 1));
                let list = snap.get(&key).cloned().unwrap_or_default();
                mops.push(Mop::Read { key, list: Some(list) });
            }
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

    // Final strict read of all keys so acknowledged writes are observed.
    tick += 1;
    let final_mops = (0..n_keys)
        .map(|k| Mop::Read { key: k, list: Some(state.get(&k).cloned().unwrap_or_default()) })
        .collect();
    ops.push(Op {
        client: 99,
        node: 99,
        txn: false,
        order: Order::Strict,
        invoke: tick,
        complete: tick + 1,
        status: Status::Ok,
        mops: final_mops,
    });

    let anomalies = check(&ops);
    assert!(anomalies.is_empty(), "valid serial history reported false anomalies: {anomalies:#?}\nops={ops:#?}");
}

#[hegel::test(test_cases = 50)]
fn elle_checker_catches_injected_anomalies(tc: TestCase) {
    let kind = tc.draw(gs::integers::<u8>().min_value(0).max_value(6));
    let k0 = tc.draw(gs::integers::<u64>().min_value(0).max_value(5));
    let k1 = k0 + 1;
    let v1 = tc.draw(gs::integers::<u64>().min_value(1).max_value(100));
    let v2 = v1 + 1;
    let v3 = v1 + 2;

    let ops = match kind {
        // 0: G0 write cycle (T1 appends v1 to k0, v2 to k1; T2 appends v3 to k0 before v1, but after v2 on k1? Wait: use v4)
        0 => {
            let v4 = v1 + 3;
            vec![
                Op { client: 0, node: 0, txn: true, order: Order::Strict, invoke: 1, complete: 10, status: Status::Ok, mops: vec![Mop::Append { key: k0, val: v1 }, Mop::Append { key: k1, val: v2 }] },
                Op { client: 1, node: 0, txn: true, order: Order::Strict, invoke: 1, complete: 10, status: Status::Ok, mops: vec![Mop::Append { key: k0, val: v3 }, Mop::Append { key: k1, val: v4 }] },
                Op { client: 2, node: 0, txn: false, order: Order::Strict, invoke: 11, complete: 12, status: Status::Ok, mops: vec![Mop::Read { key: k0, list: Some(vec![v1, v3]) }, Mop::Read { key: k1, list: Some(vec![v4, v2]) }] },
            ]
        }
        // 1: G1a aborted read
        1 => vec![
            Op { client: 0, node: 0, txn: true, order: Order::Strict, invoke: 1, complete: 2, status: Status::Aborted, mops: vec![Mop::Append { key: k0, val: v1 }] },
            Op { client: 1, node: 0, txn: false, order: Order::Strict, invoke: 3, complete: 4, status: Status::Ok, mops: vec![Mop::Read { key: k0, list: Some(vec![v1]) }] },
        ],
        // 2: G1b intermediate read
        2 => vec![
            Op { client: 0, node: 0, txn: true, order: Order::Strict, invoke: 1, complete: 10, status: Status::Ok, mops: vec![Mop::Append { key: k0, val: v1 }, Mop::Append { key: k0, val: v2 }] },
            Op { client: 1, node: 0, txn: false, order: Order::Stale, invoke: 2, complete: 3, status: Status::Ok, mops: vec![Mop::Read { key: k0, list: Some(vec![v1]) }] },
            Op { client: 2, node: 0, txn: false, order: Order::Strict, invoke: 11, complete: 12, status: Status::Ok, mops: vec![Mop::Read { key: k0, list: Some(vec![v1, v2]) }] },
        ],
        // 3: G2 write skew
        3 => vec![
            Op { client: 0, node: 0, txn: true, order: Order::Strict, invoke: 1, complete: 10, status: Status::Ok, mops: vec![Mop::Read { key: k0, list: Some(vec![]) }, Mop::Append { key: k1, val: v1 }] },
            Op { client: 1, node: 0, txn: true, order: Order::Strict, invoke: 1, complete: 10, status: Status::Ok, mops: vec![Mop::Read { key: k1, list: Some(vec![]) }, Mop::Append { key: k0, val: v2 }] },
            Op { client: 2, node: 0, txn: false, order: Order::Strict, invoke: 11, complete: 12, status: Status::Ok, mops: vec![Mop::Read { key: k0, list: Some(vec![v2]) }, Mop::Read { key: k1, list: Some(vec![v1]) }] },
        ],
        // 4: Lost acknowledged write
        4 => vec![
            Op { client: 0, node: 0, txn: true, order: Order::Strict, invoke: 1, complete: 2, status: Status::Ok, mops: vec![Mop::Append { key: k0, val: v1 }] },
            Op { client: 1, node: 0, txn: false, order: Order::Strict, invoke: 3, complete: 4, status: Status::Ok, mops: vec![Mop::Read { key: k0, list: Some(vec![]) }] },
        ],
        // 5: Partial effect of Unknown transaction
        5 => vec![
            Op { client: 0, node: 0, txn: true, order: Order::Strict, invoke: 1, complete: 2, status: Status::Unknown, mops: vec![Mop::Append { key: k0, val: v1 }, Mop::Append { key: k1, val: v2 }] },
            Op { client: 1, node: 0, txn: false, order: Order::Strict, invoke: 3, complete: 4, status: Status::Ok, mops: vec![Mop::Read { key: k0, list: Some(vec![v1]) }, Mop::Read { key: k1, list: Some(vec![]) }] },
        ],
        // 6: Real-time violation on Strict read (read starts after T1 completed, yet misses T1)
        _ => vec![
            Op { client: 0, node: 0, txn: true, order: Order::Strict, invoke: 1, complete: 2, status: Status::Ok, mops: vec![Mop::Append { key: k0, val: v1 }] },
            Op { client: 1, node: 0, txn: false, order: Order::Strict, invoke: 3, complete: 4, status: Status::Ok, mops: vec![Mop::Read { key: k0, list: Some(vec![]) }] },
            Op { client: 2, node: 0, txn: false, order: Order::Strict, invoke: 5, complete: 6, status: Status::Ok, mops: vec![Mop::Read { key: k0, list: Some(vec![v1]) }] },
        ],
    };

    let _ = v3;
    let anomalies = check(&ops);
    assert!(!anomalies.is_empty(), "checker missed injected anomaly kind={kind}!");
}

// =========================================================================
// 5. SqlNode authorizer, FrameLost (ON CONFLICT ROLLBACK), & oversized effect races
// =========================================================================

#[hegel::test(test_cases = 10)]
fn sql_authorizer_frame_lost_and_oversized_batch_under_races(tc: TestCase) {
    use std::sync::Arc;
    use std::sync::atomic::Ordering::Relaxed;
    use std::time::Duration;
    use sqlog::log::{Log, MemLog};
    use sqlog::sql::model::{SqlTxn, Stmt, TxnOutcome};
    use sqlog::sql::node::{Logs, SqlConfig, SqlNode};

    let forbidden = vec![
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT evil",
        "PRAGMA page_size=1024",
        "ATTACH DATABASE ':memory:' AS aux",
        "CREATE TEMP TABLE tmp(x INT)",
        "SELECT total_changes()",
        "DELETE FROM _sqlog_meta",
        "UPDATE _sqlog_writers SET batch_no = 0",
        "DROP TABLE _sqlog_meta",
        "CREATE TABLE _sqlog_evil(x INT)",
        "VACUUM",
    ];
    let n_attacks = tc.draw(gs::integers::<usize>().min_value(2).max_value(5));
    let mut picked_attacks = Vec::with_capacity(n_attacks);
    for _ in 0..n_attacks {
        picked_attacks.push((
            tc.draw(gs::sampled_from(forbidden.clone())),
            tc.draw(gs::booleans()), // via JS vs SQL
        ));
    }
    let do_frame_lost = tc.draw(gs::booleans());
    let do_oversized = tc.draw(gs::booleans());

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let cmd: Arc<dyn Log> = Arc::new(MemLog::new(Duration::from_millis(2), 0.05));
        let fx: Arc<dyn Log> = Arc::new(MemLog::new(Duration::from_millis(2), 0.05));
        let snap: Arc<dyn Log> = Arc::new(MemLog::new(Duration::from_millis(2), 0.05));
        let logs = || Logs { cmd: cmd.clone(), fx: fx.clone(), snap: snap.clone() };

        // Two racing producers with a tight effect_target_bytes so multi-command splitting triggers!
        let p0 = SqlNode::start(
            logs(),
            SqlConfig { producer: true, epoch: Duration::from_millis(3), effect_target_bytes: 16 * 1024, id: Some(1), ..Default::default() },
        );
        let p1 = SqlNode::start(
            logs(),
            SqlConfig { producer: true, epoch: Duration::from_millis(3), effect_target_bytes: 16 * 1024, id: Some(2), ..Default::default() },
        );
        let reader = SqlNode::start(logs(), SqlConfig { producer: false, id: Some(3), ..Default::default() });

        let init = p0
            .execute(SqlTxn {
                stmts: vec![
                    Stmt { sql: "CREATE TABLE u(id INTEGER PRIMARY KEY, note TEXT)".into(), params: vec![] },
                    Stmt { sql: "INSERT INTO u VALUES (1, 'seed')".into(), params: vec![] },
                ],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(matches!(init.outcome, TxnOutcome::Committed { .. }));

        // 1) Every forbidden SQL statement must abort, whether run directly or through QuickJS!
        for (sql, via_js) in picked_attacks {
            let txn = if via_js {
                SqlTxn {
                    js: Some("db.exec(args.sql); return 1;".into()),
                    args: json!({ "sql": sql }),
                    ..Default::default()
                }
            } else {
                SqlTxn { stmts: vec![Stmt { sql: sql.into(), params: vec![] }], ..Default::default() }
            };
            let res = p0.execute(txn).await.unwrap();
            assert!(
                matches!(res.outcome, TxnOutcome::Aborted { .. }),
                "forbidden SQL `{sql}` (via_js={via_js}) was NOT rejected: {:?}",
                res.outcome
            );
        }

        // 2) Batch ON CONFLICT ROLLBACK (FrameLost) concurrently with valid writes!
        if do_frame_lost {
            let f1 = p0.execute(SqlTxn {
                stmts: vec![Stmt { sql: "INSERT INTO u VALUES (10, 'before')".into(), params: vec![] }],
                ..Default::default()
            });
            let f2 = p0.execute(SqlTxn {
                stmts: vec![Stmt { sql: "INSERT OR ROLLBACK INTO u VALUES (1, 'dup')".into(), params: vec![] }],
                ..Default::default()
            });
            let f3 = p0.execute(SqlTxn {
                stmts: vec![Stmt { sql: "INSERT INTO u VALUES (11, 'after')".into(), params: vec![] }],
                ..Default::default()
            });
            let (r1, r2, r3) = tokio::join!(f1, f2, f3);
            assert!(matches!(r1.unwrap().outcome, TxnOutcome::Committed { .. }));
            assert!(matches!(r2.unwrap().outcome, TxnOutcome::Aborted { .. }));
            assert!(matches!(r3.unwrap().outcome, TxnOutcome::Committed { .. }));
        }

        // 3) Oversized incompressible deterministic transaction (>1MB after zstd) must abort cleanly without stalling or breaking peers!
        if do_oversized {
            let mut prng = 0x1234_5678_9abc_def0u64;
            let mut blob = String::with_capacity(1_600_000);
            for _ in 0..1_600_000 {
                prng ^= prng << 13;
                prng ^= prng >> 7;
                prng ^= prng << 17;
                blob.push((b'!' + (prng % 90) as u8) as char);
            }
            let f_big = p0.execute(SqlTxn {
                stmts: vec![Stmt { sql: "INSERT INTO u VALUES (999, ?1)".into(), params: vec![json!(blob)] }],
                ..Default::default()
            });
            let f_ok = p0.execute(SqlTxn {
                stmts: vec![Stmt { sql: "INSERT INTO u VALUES (20, 'small')".into(), params: vec![] }],
                ..Default::default()
            });
            let (r_big, r_ok) = tokio::join!(f_big, f_ok);
            assert!(matches!(r_big.unwrap().outcome, TxnOutcome::Aborted { .. }), "oversized txn must abort");
            assert!(matches!(r_ok.unwrap().outcome, TxnOutcome::Committed { .. }), "sibling txn must commit");
        }

        let barrier = p0
            .execute(SqlTxn { stmts: vec![Stmt { sql: "SELECT count(*) FROM u".into(), params: vec![] }], ..Default::default() })
            .await
            .unwrap();
        assert!(matches!(barrier.outcome, TxnOutcome::Committed { .. }));

        for n in [&p0, &p1, &reader] {
            tokio::time::timeout(Duration::from_secs(10), n.wait_cmd(barrier.cmd_seq + 1))
                .await
                .expect("catch up");
        }
        let max_fx = [&p0, &p1, &reader].iter().map(|n| n.progress().fx_next).max().unwrap();
        for n in [&p0, &p1, &reader] {
            tokio::time::timeout(Duration::from_secs(5), n.wait_fx(max_fx))
                .await
                .expect("final fx sync");
        }

        let want = reader.digest();
        for (i, n) in [&p0, &p1, &reader].into_iter().enumerate() {
            assert_eq!(n.stats.diverged.load(Relaxed), 0, "node {i} diverged");
            assert_eq!(n.digest(), want, "node {i} digest mismatch");
            let ic = n.query("PRAGMA integrity_check", &[], barrier.cmd_seq + 1).await.unwrap();
            assert_eq!(ic.rows, vec![vec![json!("ok")]]);
        }

        p0.stop();
        p1.stop();
        reader.stop();
    });
    rt.shutdown_background();
}

