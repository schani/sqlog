//! A versioned in-memory page store, exposed to SQLite as a VFS.
//!
//! Version `v` of a store is the database after its first `v` effects. The executor
//! connection (`exec` view) reads the latest version and writes into a pending overlay;
//! committing the overlay creates the next version. Query connections (`snap` view) pin the
//! latest version when SQLite takes its shared lock, so a read transaction sees one version
//! even while new ones are installed.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::ptr;
use std::sync::{Arc, LazyLock, Mutex, Once, Weak};

use rusqlite::ffi;
use xxhash_rust::xxh3::Xxh3;

pub const PAGE_SIZE: usize = 4096;
pub const VFS_NAME: &str = "sqlog";

pub type Page = Arc<[u8]>;

struct Inner {
    /// Page number (1-based) to versions, ascending. `None` is a tombstone written when a
    /// page is truncated, so regrowing never resurrects pre-truncate bytes.
    versions: HashMap<u32, Vec<(u64, Option<Page>)>>,
    /// Pages whose `versions` entry currently holds a tombstone; empty unless a shrink occurred.
    tombstones: HashSet<u32>,
    /// Database size in pages per version, ascending.
    sizes: Vec<(u64, u32)>,
    latest: u64,
    pending: HashMap<u32, Page>,
    pending_size: Option<u32>,
    /// Lowest size reached via `truncate` in the current pending overlay.
    pending_min_size: Option<u32>,
    /// Pinned version to number of pins.
    pins: BTreeMap<u64, usize>,
}

pub struct PageStore {
    inner: Mutex<Inner>,
}

#[derive(Clone, Copy)]
enum View {
    Exec,
    Pin(u64),
    Latest,
}

impl Inner {
    fn page_at(&self, pgno: u32, v: u64) -> Option<&Page> {
        let vs = self.versions.get(&pgno)?;
        let i = vs.partition_point(|(s, _)| *s <= v);
        (i > 0).then(|| vs[i - 1].1.as_ref()).flatten()
    }

    fn size_at(&self, v: u64) -> u32 {
        let i = self.sizes.partition_point(|(s, _)| *s <= v);
        self.sizes[i - 1].1
    }

    fn page(&self, pgno: u32, view: View) -> Option<&Page> {
        match view {
            View::Exec => self.pending.get(&pgno).or_else(|| {
                if self.pending_min_size.is_some_and(|m| pgno > m) {
                    None
                } else {
                    self.page_at(pgno, self.latest)
                }
            }),
            View::Pin(v) => self.page_at(pgno, v),
            View::Latest => self.page_at(pgno, self.latest),
        }
    }

    fn size(&self, view: View) -> u32 {
        match view {
            View::Exec => self.pending_size.unwrap_or_else(|| self.size_at(self.latest)),
            View::Pin(v) => self.size_at(v),
            View::Latest => self.size_at(self.latest),
        }
    }
}

impl PageStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                versions: HashMap::new(),
                tombstones: HashSet::new(),
                sizes: vec![(0, 0)],
                latest: 0,
                pending: HashMap::new(),
                pending_size: None,
                pending_min_size: None,
                pins: BTreeMap::new(),
            }),
        })
    }

    pub fn latest(&self) -> u64 {
        self.inner.lock().unwrap().latest
    }

    /// The database's size in pages at the latest version.
    pub fn latest_size(&self) -> u32 {
        let s = self.inner.lock().unwrap();
        s.size_at(s.latest)
    }

    /// The latest version's pages, in order, with zeros for pages never written.
    pub fn capture(&self) -> Vec<Page> {
        let s = self.inner.lock().unwrap();
        let zero: Page = vec![0; PAGE_SIZE].into();
        (1..=s.size_at(s.latest)).map(|pgno| s.page_at(pgno, s.latest).unwrap_or(&zero).clone()).collect()
    }

    /// The latest committed version of a page.
    pub fn latest_page(&self, pgno: u32) -> Option<Page> {
        let s = self.inner.lock().unwrap();
        s.page_at(pgno, s.latest).cloned()
    }

    /// Reads `out.len()` bytes at `offset`. Returns false if the read extends past the end
    /// of the database; missing bytes are zero.
    fn read(&self, view: View, offset: usize, out: &mut [u8]) -> bool {
        let s = self.inner.lock().unwrap();
        let size_bytes = s.size(view) as usize * PAGE_SIZE;
        let mut pos = 0;
        while pos < out.len() {
            let at = offset + pos;
            let pgno = (at / PAGE_SIZE) as u32 + 1;
            let within = at % PAGE_SIZE;
            let n = (PAGE_SIZE - within).min(out.len() - pos);
            match s.page(pgno, view).filter(|_| at < size_bytes) {
                Some(p) => out[pos..pos + n].copy_from_slice(&p[within..within + n]),
                None => out[pos..pos + n].fill(0),
            }
            pos += n;
        }
        offset + out.len() <= size_bytes
    }

    fn write(&self, offset: usize, data: &[u8]) {
        let mut s = self.inner.lock().unwrap();
        let mut size = s.size(View::Exec);
        let mut pos = 0;
        while pos < data.len() {
            let at = offset + pos;
            let pgno = (at / PAGE_SIZE) as u32 + 1;
            let within = at % PAGE_SIZE;
            let n = (PAGE_SIZE - within).min(data.len() - pos);
            let mut page = if within == 0 && n == PAGE_SIZE {
                vec![0; PAGE_SIZE]
            } else {
                s.page(pgno, View::Exec).map(|p| p.to_vec()).unwrap_or_else(|| vec![0; PAGE_SIZE])
            };
            page[within..within + n].copy_from_slice(&data[pos..pos + n]);
            s.pending.insert(pgno, page.into());
            size = size.max(pgno);
            pos += n;
        }
        s.pending_size = Some(size);
    }

    fn truncate(&self, pages: u32) {
        let mut s = self.inner.lock().unwrap();
        s.pending.retain(|&p, _| p <= pages);
        let base_size = s.size_at(s.latest);
        s.pending_min_size = Some(s.pending_min_size.unwrap_or(base_size).min(pages));
        s.pending_size = Some(pages);
    }

    fn file_size(&self, view: View) -> u64 {
        self.inner.lock().unwrap().size(view) as u64 * PAGE_SIZE as u64
    }

    fn pin(&self) -> u64 {
        let mut s = self.inner.lock().unwrap();
        let v = s.latest;
        *s.pins.entry(v).or_default() += 1;
        v
    }

    fn unpin(&self, v: u64) {
        let mut s = self.inner.lock().unwrap();
        if let Some(n) = s.pins.get_mut(&v) {
            *n -= 1;
            if *n == 0 {
                s.pins.remove(&v);
            }
        }
    }

    /// The executor's uncommitted pages, sorted, and the resulting database size.
    pub fn pending(&self) -> (Vec<(u32, Page)>, u32) {
        let s = self.inner.lock().unwrap();
        let size = s.size(View::Exec);
        let mut pages: Vec<_> = s.pending.iter().map(|(&p, d)| (p, d.clone())).collect();
        // If the overlay truncated below `size` and later regrew sparsely without rewriting
        // an intermediate page that existed in `latest`, include a zero page so followers
        // installing this effect agree with `commit_pending()`.
        if let Some(min_size) = s.pending_min_size
            && size > min_size
        {
            let zero: Page = vec![0; PAGE_SIZE].into();
            for pgno in (min_size + 1)..=size {
                if !s.pending.contains_key(&pgno) && s.page_at(pgno, s.latest).is_some() {
                    pages.push((pgno, zero.clone()));
                }
            }
        }
        pages.sort_by_key(|(p, _)| *p);
        (pages, size)
    }

    pub fn pending_bytes(&self) -> usize {
        self.inner.lock().unwrap().pending.len() * PAGE_SIZE
    }

    pub fn discard_pending(&self) {
        let mut s = self.inner.lock().unwrap();
        s.pending.clear();
        s.pending_size = None;
        s.pending_min_size = None;
    }

    /// Commits the pending overlay as the next version.
    pub fn commit_pending(&self) -> u64 {
        let mut s = self.inner.lock().unwrap();
        let pages: Vec<_> = s.pending.drain().collect();
        let size = s.pending_size.take().unwrap_or_else(|| s.size_at(s.latest));
        let min_size = s.pending_min_size.take();
        let v = s.latest + 1;
        Self::install_locked(&mut s, v, pages, size, min_size)
    }

    /// Installs `pages` as the next version and drops versions no snapshot can see.
    pub fn install(&self, pages: Vec<(u32, Page)>, size: u32) -> u64 {
        let mut s = self.inner.lock().unwrap();
        let v = s.latest + 1;
        Self::install_locked(&mut s, v, pages, size, None)
    }

    /// Installs `pages` as version `v`, which must be past the latest.
    pub fn install_at(&self, v: u64, pages: Vec<(u32, Page)>, size: u32) -> u64 {
        let mut s = self.inner.lock().unwrap();
        Self::install_locked(&mut s, v, pages, size, None)
    }

    fn install_locked(s: &mut Inner, v: u64, pages: Vec<(u32, Page)>, size: u32, min_size: Option<u32>) -> u64 {
        assert!(v > s.latest, "version {v} is not past {}", s.latest);
        let prev_size = s.size_at(s.latest);
        s.latest = v;
        s.sizes.push((v, size));
        let floor = s.pins.keys().next().copied().unwrap_or(v).min(v);
        let truncate_above = min_size.map_or(size, |m| m.min(size));
        for (pgno, page) in pages {
            if pgno <= size {
                let vs = s.versions.entry(pgno).or_default();
                vs.push((v, Some(page)));
                let keep_from = vs.partition_point(|(ver, _)| *ver <= floor).saturating_sub(1);
                vs.drain(..keep_from);
            }
        }
        // Only scan the truncated tail when the database actually shrank.
        if truncate_above < prev_size {
            for pgno in (truncate_above + 1)..=prev_size {
                if let Some(vs) = s.versions.get_mut(&pgno)
                    && vs.last().is_some_and(|(ver, p)| *ver < v && p.is_some())
                {
                    vs.push((v, None));
                    s.tombstones.insert(pgno);
                }
            }
        }
        // Reclaim tombstoned pages once no pinned snapshot can see older versions.
        if !s.tombstones.is_empty() {
            s.tombstones.retain(|&pgno| {
                let Some(vs) = s.versions.get_mut(&pgno) else { return false };
                let keep_from = vs.partition_point(|(ver, _)| *ver <= floor).saturating_sub(1);
                vs.drain(..keep_from);
                if vs.len() == 1 && vs[0].1.is_none() {
                    s.versions.remove(&pgno);
                    return false;
                }
                vs.iter().any(|(_, p)| p.is_none())
            });
        }
        let keep_from = s.sizes.partition_point(|(ver, _)| *ver <= floor).saturating_sub(1);
        s.sizes.drain(..keep_from);
        v
    }

    /// Digest of the whole database at the latest version.
    pub fn digest(&self) -> u64 {
        digest(&self.capture())
    }
}

/// Digest of a whole database, given its pages in order.
pub fn digest(pages: &[Page]) -> u64 {
    let mut h = Xxh3::new();
    h.update(&(pages.len() as u32).to_le_bytes());
    for p in pages {
        h.update(p);
    }
    h.digest()
}

// --- VFS -------------------------------------------------------------------------------

static STORES: LazyLock<Mutex<HashMap<String, Weak<PageStore>>>> = LazyLock::new(Default::default);
static REGISTER: Once = Once::new();
const PREFIX: &str = "sqlog:";

/// Makes `store` openable as `path(name, exec)` through the `sqlog` VFS.
pub fn register_store(name: &str, store: Arc<PageStore>) {
    register_vfs();
    STORES.lock().unwrap().insert(name.to_string(), Arc::downgrade(&store));
}

/// Removes `name` from the VFS registry.
pub fn unregister_store(name: &str) {
    STORES.lock().unwrap().remove(name);
}

pub fn path(name: &str, exec: bool) -> String {
    format!("{PREFIX}{name}:{}", if exec { "exec" } else { "snap" })
}

fn register_vfs() {
    REGISTER.call_once(|| unsafe {
        let default = ffi::sqlite3_vfs_find(ptr::null());
        assert!(!default.is_null(), "no default VFS");
        let mut vfs = *default;
        vfs.zName = CString::new(VFS_NAME).unwrap().into_raw();
        vfs.szOsFile = (*default).szOsFile.max(size_of::<File>() as c_int);
        vfs.pAppData = default as *mut c_void;
        vfs.pNext = ptr::null_mut();
        vfs.xOpen = Some(x_open);
        vfs.xDelete = Some(x_delete);
        vfs.xAccess = Some(x_access);
        vfs.xFullPathname = Some(x_full_pathname);
        let rc = ffi::sqlite3_vfs_register(Box::into_raw(Box::new(vfs)), 0);
        assert_eq!(rc, ffi::SQLITE_OK, "registering VFS");
    });
}

#[repr(C)]
struct File {
    base: ffi::sqlite3_file,
    store: *const PageStore,
    exec: bool,
    pin: Option<u64>,
    lock: c_int,
}

static IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 1,
    xClose: Some(x_close),
    xRead: Some(x_read),
    xWrite: Some(x_write),
    xTruncate: Some(x_truncate),
    xSync: Some(x_sync),
    xFileSize: Some(x_file_size),
    xLock: Some(x_lock),
    xUnlock: Some(x_unlock),
    xCheckReservedLock: Some(x_check_reserved_lock),
    xFileControl: Some(x_file_control),
    xSectorSize: Some(x_sector_size),
    xDeviceCharacteristics: Some(x_device_characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

unsafe fn ours(name: *const c_char) -> Option<&'static str> {
    if name.is_null() {
        return None;
    }
    unsafe { CStr::from_ptr(name) }.to_str().ok().filter(|n| n.starts_with(PREFIX)).map(|n| unsafe { &*(n as *const str) })
}

unsafe fn default_vfs(vfs: *mut ffi::sqlite3_vfs) -> *mut ffi::sqlite3_vfs {
    unsafe { (*vfs).pAppData as *mut ffi::sqlite3_vfs }
}

unsafe extern "C" fn x_open(
    vfs: *mut ffi::sqlite3_vfs,
    name: *const c_char,
    file: *mut ffi::sqlite3_file,
    flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    unsafe {
        if let Some(n) = ours(name).filter(|_| flags & ffi::SQLITE_OPEN_MAIN_DB != 0) {
            let rest = &n[PREFIX.len()..];
            let Some((store_name, view)) = rest.rsplit_once(':') else { return ffi::SQLITE_CANTOPEN };
            let Some(store) = STORES.lock().unwrap().get(store_name).and_then(Weak::upgrade) else { return ffi::SQLITE_CANTOPEN };
            ptr::write(
                file as *mut File,
                File {
                    base: ffi::sqlite3_file { pMethods: &IO_METHODS },
                    store: Arc::into_raw(store),
                    exec: view == "exec",
                    pin: None,
                    lock: ffi::SQLITE_LOCK_NONE,
                },
            );
            if !out_flags.is_null() {
                *out_flags = flags;
            }
            return ffi::SQLITE_OK;
        }
        let d = default_vfs(vfs);
        ((*d).xOpen.unwrap())(d, name, file, flags, out_flags)
    }
}

unsafe extern "C" fn x_delete(vfs: *mut ffi::sqlite3_vfs, name: *const c_char, sync_dir: c_int) -> c_int {
    unsafe {
        if ours(name).is_some() {
            return ffi::SQLITE_OK;
        }
        let d = default_vfs(vfs);
        ((*d).xDelete.unwrap())(d, name, sync_dir)
    }
}

unsafe extern "C" fn x_access(vfs: *mut ffi::sqlite3_vfs, name: *const c_char, flags: c_int, res: *mut c_int) -> c_int {
    unsafe {
        if ours(name).is_some() {
            // Journals and WAL files of our databases never exist.
            *res = 0;
            return ffi::SQLITE_OK;
        }
        let d = default_vfs(vfs);
        ((*d).xAccess.unwrap())(d, name, flags, res)
    }
}

unsafe extern "C" fn x_full_pathname(vfs: *mut ffi::sqlite3_vfs, name: *const c_char, n_out: c_int, out: *mut c_char) -> c_int {
    unsafe {
        if ours(name).is_some() {
            let bytes = CStr::from_ptr(name).to_bytes_with_nul();
            if bytes.len() > n_out as usize {
                return ffi::SQLITE_CANTOPEN;
            }
            ptr::copy_nonoverlapping(bytes.as_ptr() as *const c_char, out, bytes.len());
            return ffi::SQLITE_OK;
        }
        let d = default_vfs(vfs);
        ((*d).xFullPathname.unwrap())(d, name, n_out, out)
    }
}

unsafe fn file<'a>(f: *mut ffi::sqlite3_file) -> &'a mut File {
    unsafe { &mut *(f as *mut File) }
}

unsafe fn store<'a>(f: &File) -> &'a PageStore {
    unsafe { &*f.store }
}

fn view(f: &File) -> View {
    if f.exec {
        View::Exec
    } else if let Some(v) = f.pin {
        View::Pin(v)
    } else {
        View::Latest
    }
}

unsafe extern "C" fn x_close(f: *mut ffi::sqlite3_file) -> c_int {
    unsafe {
        let f = file(f);
        if let Some(v) = f.pin.take() {
            store(f).unpin(v);
        }
        drop(Arc::from_raw(f.store));
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_read(f: *mut ffi::sqlite3_file, buf: *mut c_void, amt: c_int, off: i64) -> c_int {
    unsafe {
        let f = file(f);
        let out = std::slice::from_raw_parts_mut(buf as *mut u8, amt as usize);
        if store(f).read(view(f), off as usize, out) { ffi::SQLITE_OK } else { ffi::SQLITE_IOERR_SHORT_READ }
    }
}

unsafe extern "C" fn x_write(f: *mut ffi::sqlite3_file, buf: *const c_void, amt: c_int, off: i64) -> c_int {
    unsafe {
        let f = file(f);
        if !f.exec {
            return ffi::SQLITE_READONLY;
        }
        store(f).write(off as usize, std::slice::from_raw_parts(buf as *const u8, amt as usize));
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_truncate(f: *mut ffi::sqlite3_file, size: i64) -> c_int {
    unsafe {
        let f = file(f);
        if !f.exec {
            return ffi::SQLITE_READONLY;
        }
        store(f).truncate((size as usize).div_ceil(PAGE_SIZE) as u32);
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_sync(_: *mut ffi::sqlite3_file, _: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_file_size(f: *mut ffi::sqlite3_file, size: *mut i64) -> c_int {
    unsafe {
        let f = file(f);
        *size = store(f).file_size(view(f)) as i64;
    }
    ffi::SQLITE_OK
}

/// Taking the shared lock starts a read transaction: pin the snapshot it will see.
unsafe extern "C" fn x_lock(f: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    unsafe {
        let f = file(f);
        if !f.exec && f.lock == ffi::SQLITE_LOCK_NONE && level >= ffi::SQLITE_LOCK_SHARED {
            f.pin = Some(store(f).pin());
        }
        f.lock = f.lock.max(level);
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_unlock(f: *mut ffi::sqlite3_file, level: c_int) -> c_int {
    unsafe {
        let f = file(f);
        if level == ffi::SQLITE_LOCK_NONE
            && let Some(v) = f.pin.take()
        {
            store(f).unpin(v);
        }
        f.lock = level;
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_check_reserved_lock(_: *mut ffi::sqlite3_file, res: *mut c_int) -> c_int {
    unsafe { *res = 0 };
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_file_control(_: *mut ffi::sqlite3_file, _: c_int, _: *mut c_void) -> c_int {
    ffi::SQLITE_NOTFOUND
}

unsafe extern "C" fn x_sector_size(_: *mut ffi::sqlite3_file) -> c_int {
    PAGE_SIZE as c_int
}

unsafe extern "C" fn x_device_characteristics(_: *mut ffi::sqlite3_file) -> c_int {
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::{Connection, OpenFlags};

    fn exec(name: &str) -> Connection {
        let c = Connection::open_with_flags_and_vfs(path(name, true), OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE, VFS_NAME).unwrap();
        c.execute_batch("PRAGMA page_size=4096; PRAGMA journal_mode=MEMORY;").unwrap();
        c
    }

    fn snap(name: &str) -> Connection {
        Connection::open_with_flags_and_vfs(path(name, false), OpenFlags::SQLITE_OPEN_READ_ONLY, VFS_NAME).unwrap()
    }

    #[test]
    fn snapshots_see_committed_versions_only() {
        let store = PageStore::new();
        register_store("t1", store.clone());
        let w = exec("t1");
        w.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1);").unwrap();
        assert_eq!(store.commit_pending(), 1);

        let r = snap("t1");
        let count = |c: &Connection| c.query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0)).unwrap();
        assert_eq!(count(&r), 1);

        w.execute_batch("INSERT INTO t VALUES (2);").unwrap();
        assert_eq!(count(&r), 1, "pending pages are invisible to snapshots");
        store.commit_pending();
        assert_eq!(count(&r), 2, "next read transaction sees the new version");

        // A read transaction keeps its snapshot while new versions are installed.
        r.execute_batch("BEGIN").unwrap();
        assert_eq!(count(&r), 2);
        w.execute_batch("INSERT INTO t VALUES (3);").unwrap();
        store.commit_pending();
        assert_eq!(count(&r), 2);
        r.execute_batch("COMMIT").unwrap();
        assert_eq!(count(&r), 3);
    }

    #[test]
    fn discarded_pending_disappears() {
        let store = PageStore::new();
        register_store("t2", store.clone());
        let w = exec("t2");
        w.execute_batch("CREATE TABLE t(x);").unwrap();
        store.commit_pending();
        w.execute_batch("INSERT INTO t VALUES (1);").unwrap();
        store.discard_pending();
        drop(w);
        let w = exec("t2");
        assert_eq!(w.query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0)).unwrap(), 0);
    }

    #[test]
    fn truncate_and_sparse_regrow_pending_matches_commit_pending() {
        let primary = PageStore::new();
        let follower = PageStore::new();

        // Populate 5 distinct pages at version 1.
        for pg in 1..=5u32 {
            primary.write((pg as usize - 1) * PAGE_SIZE, &vec![pg as u8; PAGE_SIZE]);
        }
        let (p1, s1) = primary.pending();
        primary.commit_pending();
        follower.install(p1, s1);
        assert_eq!(primary.digest(), follower.digest());

        // Truncate down to 2 pages, then sparsely write page 5 (leaving 3 and 4 unwritten).
        primary.truncate(2);
        primary.write(4 * PAGE_SIZE, &vec![0xAB; PAGE_SIZE]);

        let (p2, s2) = primary.pending();
        primary.commit_pending();
        follower.install(p2, s2);

        assert_eq!(primary.latest_size(), 5);
        assert_eq!(follower.latest_size(), 5);
        assert_eq!(primary.capture(), follower.capture(), "follower must match primary after truncate + sparse regrow");
        assert_eq!(primary.digest(), follower.digest());
        // Pages 3 and 4 must be all zeros, not pre-truncate data.
        assert_eq!(primary.capture()[2].as_ref(), &[0u8; PAGE_SIZE]);
        assert_eq!(primary.capture()[3].as_ref(), &[0u8; PAGE_SIZE]);
    }

    #[test]
    fn concurrent_unpinned_reads_and_installs_do_not_panic() {
        let store = PageStore::new();
        register_store("t_concurrent_unpinned", store.clone());
        let w = exec("t_concurrent_unpinned");
        w.execute_batch("CREATE TABLE t(x INTEGER); INSERT INTO t VALUES (0);").unwrap();
        store.commit_pending();

        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer_done = done.clone();
        let writer_store = store.clone();
        let writer = std::thread::spawn(move || {
            for i in 1..=2000i64 {
                w.execute("UPDATE t SET x = ?1", [i]).unwrap();
                writer_store.commit_pending();
            }
            writer_done.store(true, std::sync::atomic::Ordering::Release);
        });

        let mut reads = 0u64;
        while !done.load(std::sync::atomic::Ordering::Acquire) || reads < 50 {
            let r = snap("t_concurrent_unpinned");
            let v: i64 = r.query_row("SELECT x FROM t", [], |row| row.get(0)).unwrap();
            assert!((0..=2000).contains(&v));
            reads += 1;
        }
        writer.join().unwrap();
    }

    #[test]
    fn tombstones_reclaimed_after_pin_release() {
        let store = PageStore::new();
        let page = |b: u8| -> Page { vec![b; PAGE_SIZE].into() };

        // Version 1: 4 pages.
        store.install((1..=4).map(|p| (p, page(p as u8))).collect(), 4);
        assert!(store.inner.lock().unwrap().tombstones.is_empty());

        // Pin version 1, then shrink to 1 page at version 2.
        let pin = store.pin();
        assert_eq!(pin, 1);
        store.install(vec![], 1);
        {
            let s = store.inner.lock().unwrap();
            assert_eq!(s.tombstones.len(), 3);
            // Pinned snapshot at v1 still sees all 4 pages; latest v2 sees only page 1.
            assert_eq!(s.page_at(3, 1).unwrap()[0], 3);
            assert!(s.page_at(3, 2).is_none());
        }

        // Regrow to 2 pages at version 3, rewriting page 2; page 3 and 4 stay tombstoned.
        store.install(vec![(2, page(0x22))], 2);
        assert_eq!(store.latest_page(2).unwrap()[0], 0x22);
        assert!(store.latest_page(3).is_none());

        // Unpin v1 and install version 4 (touching only page 1); all tombstones must reclaim.
        store.unpin(pin);
        store.install(vec![(1, page(0x11))], 2);
        {
            let s = store.inner.lock().unwrap();
            assert!(s.tombstones.is_empty(), "tombstones were not reclaimed: {:?}", s.tombstones);
            assert_eq!(s.versions.len(), 2, "stale truncated pages remained in versions map");
            assert_eq!(s.page_at(1, 4).unwrap()[0], 0x11);
            assert_eq!(s.page_at(2, 4).unwrap()[0], 0x22);
        }
    }

    #[test]
    fn page_store_mvcc_and_tombstone_gc_props() {
        use hegel::generators as gs;

        hegel::Hegel::new(|tc| {
            let primary = PageStore::new();
            let follower = PageStore::new();
            let mut ref_committed: Vec<u8> = Vec::new();
            let mut ref_pending: Vec<u8> = Vec::new();
            let mut history: BTreeMap<u64, Vec<u8>> = BTreeMap::from([(0, Vec::new())]);
            let mut pins: Vec<u64> = Vec::new();

            let flatten = |pages: &[Page]| -> Vec<u8> {
                let mut out = Vec::with_capacity(pages.len() * PAGE_SIZE);
                for p in pages {
                    out.extend_from_slice(p);
                }
                out
            };

            let steps = tc.draw(gs::integers::<usize>().min_value(1).max_value(35));
            for step in 0..steps {
                let op = tc.draw(gs::integers::<u8>().min_value(0).max_value(6));
                match op {
                    0 | 1 => {
                        // Aligned or unaligned write, potentially crossing multiple page boundaries.
                        let offset = tc.draw(gs::integers::<usize>().min_value(0).max_value(7 * PAGE_SIZE + 123));
                        let len = tc.draw(gs::integers::<usize>().min_value(1).max_value(2 * PAGE_SIZE + 37));
                        let fill = tc.draw(gs::integers::<u8>().min_value(1).max_value(255));
                        let data: Vec<u8> = (0..len).map(|i| fill.wrapping_add((i % 251) as u8)).collect();

                        primary.write(offset, &data);
                        let end_pages = (offset + len).div_ceil(PAGE_SIZE);
                        let new_byte_len = ref_pending.len().max(end_pages * PAGE_SIZE);
                        ref_pending.resize(new_byte_len, 0);
                        ref_pending[offset..offset + len].copy_from_slice(&data);

                        // Verify Exec view sees pending bytes while Latest still sees committed.
                        let mut got_exec = vec![0xAA; ref_pending.len()];
                        assert!(primary.read(View::Exec, 0, &mut got_exec));
                        assert_eq!(got_exec, ref_pending, "step {step}: Exec read mismatch after write");
                        let mut got_latest = vec![0xBB; ref_committed.len()];
                        assert!(primary.read(View::Latest, 0, &mut got_latest));
                        assert_eq!(got_latest, ref_committed, "step {step}: Latest leaked pending write");
                    }
                    2 => {
                        // Truncate (shrink or grow) in the pending overlay.
                        let pages = tc.draw(gs::integers::<u32>().min_value(0).max_value(8));
                        primary.truncate(pages);
                        ref_pending.resize(pages as usize * PAGE_SIZE, 0);

                        assert_eq!(primary.file_size(View::Exec), ref_pending.len() as u64);
                        let mut got = vec![0xCC; ref_pending.len()];
                        assert!(primary.read(View::Exec, 0, &mut got));
                        assert_eq!(got, ref_pending, "step {step}: Exec read mismatch after truncate({pages})");
                    }
                    3 => {
                        // Discard pending overlay.
                        primary.discard_pending();
                        ref_pending = ref_committed.clone();
                        assert_eq!(primary.file_size(View::Exec), ref_committed.len() as u64);
                    }
                    4 => {
                        // Commit pending on primary, install exported pending diff on follower.
                        let (diff, size) = primary.pending();
                        let v1 = primary.commit_pending();
                        let v2 = follower.install(diff, size);
                        assert_eq!(v1, v2);
                        ref_committed = ref_pending.clone();
                        history.insert(v1, ref_committed.clone());

                        assert_eq!(primary.digest(), follower.digest(), "step {step}: primary/follower digest mismatch");
                        assert_eq!(flatten(&primary.capture()), ref_committed, "step {step}: primary capture mismatch");
                        assert_eq!(flatten(&follower.capture()), ref_committed, "step {step}: follower capture mismatch");
                    }
                    5 => {
                        // Pin or unpin a snapshot version.
                        if pins.is_empty() || tc.draw(gs::booleans()) {
                            let vp = primary.pin();
                            let vf = follower.pin();
                            assert_eq!(vp, vf);
                            pins.push(vp);
                        } else {
                            let idx = tc.draw(gs::integers::<usize>().min_value(0).max_value(pins.len() - 1));
                            let v = pins.swap_remove(idx);
                            primary.unpin(v);
                            follower.unpin(v);
                        }
                    }
                    _ => {
                        // Snapshot jump via install_at (discarding pending overlay first, matching SqlNode::restore).
                        primary.discard_pending();
                        let snap_pages_n = tc.draw(gs::integers::<u32>().min_value(0).max_value(6));
                        let jump = tc.draw(gs::integers::<u64>().min_value(1).max_value(5));
                        let target_v = primary.latest() + jump;
                        let mut snap_pages = Vec::with_capacity(snap_pages_n as usize);
                        let mut snap_bytes = Vec::with_capacity(snap_pages_n as usize * PAGE_SIZE);
                        for pg in 1..=snap_pages_n {
                            let b = tc.draw(gs::integers::<u8>());
                            let page: Page = vec![b; PAGE_SIZE].into();
                            snap_bytes.extend_from_slice(&page);
                            snap_pages.push((pg, page));
                        }
                        assert_eq!(primary.install_at(target_v, snap_pages.clone(), snap_pages_n), target_v);
                        assert_eq!(follower.install_at(target_v, snap_pages, snap_pages_n), target_v);
                        ref_committed = snap_bytes;
                        ref_pending = ref_committed.clone();
                        history.insert(target_v, ref_committed.clone());

                        assert_eq!(primary.digest(), follower.digest());
                        assert_eq!(flatten(&primary.capture()), ref_committed);
                    }
                }

                // Every active pinned snapshot must continue reading its exact historical bytes,
                // and an out-of-bounds read must return false with zero-filled tail.
                for &pv in &pins {
                    let expected = &history[&pv];
                    let mut pbuf = vec![0x55; expected.len() + 64];
                    let mut fbuf = vec![0x55; expected.len() + 64];
                    assert!(!primary.read(View::Pin(pv), 0, &mut pbuf));
                    assert!(!follower.read(View::Pin(pv), 0, &mut fbuf));
                    assert_eq!(&pbuf[..expected.len()], expected.as_slice(), "step {step}: primary pin {pv} corrupted");
                    assert_eq!(&fbuf[..expected.len()], expected.as_slice(), "step {step}: follower pin {pv} corrupted");
                    assert!(pbuf[expected.len()..].iter().all(|&b| b == 0));
                    assert!(fbuf[expected.len()..].iter().all(|&b| b == 0));
                }
            }

            // Drop all pins, commit one final version, and assert full tombstone reclamation.
            for pv in pins.drain(..) {
                primary.unpin(pv);
                follower.unpin(pv);
            }
            let (diff, size) = primary.pending();
            primary.commit_pending();
            follower.install(diff, size);
            for (label, store) in [("primary", &primary), ("follower", &follower)] {
                let s = store.inner.lock().unwrap();
                assert!(s.tombstones.is_empty(), "{label}: tombstones leaked after unpin: {:?}", s.tombstones);
                assert!(
                    s.versions.len() <= s.size_at(s.latest) as usize,
                    "{label}: versions map ({}) exceeds latest size ({})",
                    s.versions.len(),
                    s.size_at(s.latest),
                );
            }
        })
        .settings(hegel::Settings::new().test_cases(80))
        .run();
    }
}
