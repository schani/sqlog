#![allow(dead_code)]

use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncWriteExt, copy};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::AbortHandle;
use tokio_netem::delayer::DynamicDuration;
use tokio_netem::io::NetEmWriteExt;
use tokio_netem::probability::DynamicProbability;
use tokio_netem::shutdowner::Shutdowner;
use tokio_netem::slicer::DynamicSize;
use tokio_netem::terminator::Terminator;
use tokio_netem::throttler::DynamicRate;

/// Live-mutable network impairment profile backed by `tokio-netem` dynamic handles.
#[derive(Clone)]
pub struct NetEmControls {
    pub c2s_delay: Arc<DynamicDuration>,
    pub s2c_delay: Arc<DynamicDuration>,
    pub c2s_slice: Arc<DynamicSize>,
    pub s2c_slice: Arc<DynamicSize>,
    pub c2s_rate: Arc<DynamicRate>,
    pub s2c_rate: Arc<DynamicRate>,
    pub c2s_terminate: Arc<DynamicProbability>,
    pub s2c_terminate: Arc<DynamicProbability>,
    pub partitioned: Arc<AtomicBool>,
    killers: Arc<Mutex<Vec<KillTx>>>,
    pub stats: Arc<NetEmStats>,
}

type KillTx = oneshot::Sender<Box<dyn std::error::Error + Send + Sync>>;

#[derive(Default)]
pub struct NetEmStats {
    pub accepted: AtomicU64,
    pub rejected_partition: AtomicU64,
    pub bytes_c2s: AtomicU64,
    pub bytes_s2c: AtomicU64,
    pub errors_c2s: AtomicU64,
    pub errors_s2c: AtomicU64,
    pub killed: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct NetEmProfile {
    pub c2s_delay_ms: u64,
    pub s2c_delay_ms: u64,
    pub c2s_slice: usize,
    pub s2c_slice: usize,
    pub c2s_rate: usize,
    pub s2c_rate: usize,
    pub c2s_terminate: f64,
    pub s2c_terminate: f64,
}

impl NetEmControls {
    pub fn clean() -> Self {
        Self {
            c2s_delay: DynamicDuration::new(Duration::ZERO),
            s2c_delay: DynamicDuration::new(Duration::ZERO),
            c2s_slice: DynamicSize::new(0),
            s2c_slice: DynamicSize::new(0),
            c2s_rate: DynamicRate::new(0),
            s2c_rate: DynamicRate::new(0),
            c2s_terminate: DynamicProbability::new(0.0).unwrap(),
            s2c_terminate: DynamicProbability::new(0.0).unwrap(),
            partitioned: Arc::new(AtomicBool::new(false)),
            killers: Arc::new(Mutex::new(Vec::new())),
            stats: Arc::new(NetEmStats::default()),
        }
    }

    pub fn apply(&self, p: NetEmProfile) {
        self.c2s_delay.set(Duration::from_millis(p.c2s_delay_ms));
        self.s2c_delay.set(Duration::from_millis(p.s2c_delay_ms));
        self.c2s_slice.set(p.c2s_slice);
        self.s2c_slice.set(p.s2c_slice);
        self.c2s_rate.set(p.c2s_rate);
        self.s2c_rate.set(p.s2c_rate);
        self.c2s_terminate.set(p.c2s_terminate.clamp(0.0, 1.0)).unwrap();
        self.s2c_terminate.set(p.s2c_terminate.clamp(0.0, 1.0)).unwrap();
    }

    /// Abruptly terminates every active proxied connection via `tokio_netem::Shutdowner`.
    pub fn kill_all(&self) {
        let killers = std::mem::take(&mut *self.killers.lock().unwrap());
        for tx in killers {
            let err: Box<dyn std::error::Error + Send + Sync> =
                Box::new(io::Error::new(io::ErrorKind::ConnectionReset, "netem kill_all"));
            if tx.send(err).is_ok() {
                self.stats.killed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Cuts all live connections and drops new connections until `heal()` is called.
    pub fn partition(&self) {
        self.partitioned.store(true, Ordering::SeqCst);
        self.kill_all();
    }

    /// Restores a clean, unimpaired network.
    pub fn heal(&self) {
        self.partitioned.store(false, Ordering::SeqCst);
        self.apply(NetEmProfile::default());
    }

    fn register_killer(&self, tx: oneshot::Sender<Box<dyn std::error::Error + Send + Sync>>) {
        let mut ks = self.killers.lock().unwrap();
        ks.retain(|k| !k.is_closed());
        ks.push(tx);
    }
}

/// Bidirectional TCP proxy injecting `tokio-netem` impairments in both directions.
pub struct NetEmProxy {
    pub addr: SocketAddr,
    pub controls: NetEmControls,
    accept_task: AbortHandle,
    conns: Arc<Mutex<Vec<AbortHandle>>>,
}

impl NetEmProxy {
    pub async fn start(upstream: SocketAddr, controls: NetEmControls) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind netem proxy");
        let addr = listener.local_addr().unwrap();
        let conns: Arc<Mutex<Vec<AbortHandle>>> = Arc::new(Mutex::new(Vec::new()));
        let accept_conns = conns.clone();
        let accept_controls = controls.clone();
        let accept_task = tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else { break };
                let _ = client.set_nodelay(true);
                accept_controls.stats.accepted.fetch_add(1, Ordering::Relaxed);
                if accept_controls.partitioned.load(Ordering::SeqCst) {
                    accept_controls.stats.rejected_partition.fetch_add(1, Ordering::Relaxed);
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        drop(client);
                    });
                    continue;
                }
                let ctrl = accept_controls.clone();
                let handle = tokio::spawn(proxy_conn(client, upstream, ctrl)).abort_handle();
                let mut list = accept_conns.lock().unwrap();
                list.retain(|h| !h.is_finished());
                list.push(handle);
            }
        })
        .abort_handle();
        Self { addr, controls, accept_task, conns }
    }

    pub fn http_endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn shutdown(&self) {
        self.accept_task.abort();
        self.controls.kill_all();
        for h in self.conns.lock().unwrap().drain(..) {
            h.abort();
        }
    }
}

impl Drop for NetEmProxy {
    fn drop(&mut self) {
        self.shutdown();
    }
}

async fn proxy_conn(client: TcpStream, upstream_addr: SocketAddr, ctrl: NetEmControls) {
    let Ok(upstream) = TcpStream::connect(upstream_addr).await else { return };
    let _ = upstream.set_nodelay(true);
    let (mut c_read, c_write) = client.into_split();
    let (mut u_read, u_write) = upstream.into_split();

    let (kill_c2s_tx, kill_c2s_rx) = oneshot::channel();
    let (kill_s2c_tx, kill_s2c_rx) = oneshot::channel();
    ctrl.register_killer(kill_c2s_tx);
    ctrl.register_killer(kill_s2c_tx);

    let mut u_impaired = Shutdowner::new(
        Terminator::new(
            u_write
                .throttle_writes_dyn(ctrl.c2s_rate.clone())
                .slice_writes_dyn(ctrl.c2s_slice.clone())
                .delay_writes_dyn(ctrl.c2s_delay.clone()),
            ctrl.c2s_terminate.clone(),
        ),
        kill_c2s_rx,
    );

    let mut c_impaired = Shutdowner::new(
        Terminator::new(
            c_write
                .throttle_writes_dyn(ctrl.s2c_rate.clone())
                .slice_writes_dyn(ctrl.s2c_slice.clone())
                .delay_writes_dyn(ctrl.s2c_delay.clone()),
            ctrl.s2c_terminate.clone(),
        ),
        kill_s2c_rx,
    );

    let stats_c2s = ctrl.stats.clone();
    let stats_s2c = ctrl.stats.clone();

    let c2s = async move {
        match copy(&mut c_read, &mut u_impaired).await {
            Ok(n) => {
                stats_c2s.bytes_c2s.fetch_add(n, Ordering::Relaxed);
                let _ = u_impaired.shutdown().await;
                Ok(())
            }
            Err(e) => {
                stats_c2s.errors_c2s.fetch_add(1, Ordering::Relaxed);
                Err(e)
            }
        }
    };

    let s2c = async move {
        match copy(&mut u_read, &mut c_impaired).await {
            Ok(n) => {
                stats_s2c.bytes_s2c.fetch_add(n, Ordering::Relaxed);
                let _ = c_impaired.shutdown().await;
                Ok(())
            }
            Err(e) => {
                stats_s2c.errors_s2c.fetch_add(1, Ordering::Relaxed);
                Err(e)
            }
        }
    };

    // If either half fails (e.g. Terminator or Shutdowner), abort both so the peer sees EOF/RST immediately.
    tokio::pin!(c2s);
    tokio::pin!(s2c);
    tokio::select! {
        r = &mut c2s => {
            if r.is_ok() {
                let _ = s2c.await;
            }
        }
        r = &mut s2c => {
            if r.is_ok() {
                let _ = c2s.await;
            }
        }
    }
}

/// Spawns `sqlog::s3mem::serve` on an ephemeral port and returns `(addr, abort_handle)`.
pub async fn start_s3mem() -> (SocketAddr, AbortHandle) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind s3mem");
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = sqlog::s3mem::serve(listener).await;
    })
    .abort_handle();
    (addr, handle)
}

/// Shared multi-threaded Tokio runtime for synchronous `#[hegel::test]` functions.
pub fn rt() -> &'static tokio::runtime::Runtime {
    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("build tokio runtime")
    })
}

/// Isolated multi-threaded Tokio runtime for tests that spawn `SqlNode` / `Node` background loops.
pub fn local_rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build local tokio runtime")
}

// --- In-memory mock S2 REST server with full `trim()` and CAS support ---

#[derive(Default)]
pub struct MockS2State {
    streams: Mutex<std::collections::HashMap<String, MockStream>>,
    notify: tokio::sync::Notify,
}

#[derive(Default)]
struct MockStream {
    records: Vec<MockRecord>,
    trim_point: u64,
}

struct MockRecord {
    seq_num: u64,
    body: String,
    headers: Vec<(String, String)>,
}

impl MockS2State {
    pub fn trim_point(&self, stream: &str) -> u64 {
        self.streams.lock().unwrap().get(stream).map_or(0, |s| s.trim_point)
    }

    pub fn len(&self, stream: &str) -> u64 {
        self.streams.lock().unwrap().get(stream).map_or(0, |s| s.records.len() as u64)
    }
}

#[derive(serde::Deserialize)]
struct CreateStreamReq {
    stream: String,
}

#[derive(serde::Deserialize)]
struct AppendReq {
    records: Vec<AppendRec>,
    match_seq_num: Option<u64>,
}

#[derive(serde::Deserialize)]
struct AppendRec {
    body: String,
    #[serde(default)]
    headers: Vec<(String, String)>,
}

#[derive(serde::Deserialize)]
struct ReadQuery {
    seq_num: u64,
    #[serde(default = "default_count")]
    count: usize,
    #[serde(default)]
    wait: u64,
}

fn default_count() -> usize {
    1000
}

async fn s2_create_stream(
    axum::extract::State(st): axum::extract::State<Arc<MockS2State>>,
    axum::Json(req): axum::Json<CreateStreamReq>,
) -> axum::http::StatusCode {
    let mut map = st.streams.lock().unwrap();
    if let std::collections::hash_map::Entry::Vacant(e) = map.entry(req.stream) {
        e.insert(MockStream::default());
        axum::http::StatusCode::CREATED
    } else {
        axum::http::StatusCode::CONFLICT
    }
}

async fn s2_patch_stream() -> axum::http::StatusCode {
    axum::http::StatusCode::OK
}

async fn s2_append(
    axum::extract::State(st): axum::extract::State<Arc<MockS2State>>,
    axum::extract::Path(stream): axum::extract::Path<String>,
    axum::Json(req): axum::Json<AppendReq>,
) -> (axum::http::StatusCode, axum::Json<serde_json::Value>) {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD as B64;

    let mut map = st.streams.lock().unwrap();
    let s = map.entry(stream).or_default();
    let tail = s.records.len() as u64;
    if let Some(exp) = req.match_seq_num
        && exp != tail
    {
        return (
            axum::http::StatusCode::PRECONDITION_FAILED,
            axum::Json(serde_json::json!({ "seq_num_mismatch": tail })),
        );
    }
    let start = tail;
    for rec in req.records {
        let seq = s.records.len() as u64;
        if let [(k, v)] = rec.headers.as_slice()
            && k.is_empty()
            && B64.decode(v).ok().as_deref() == Some(b"trim")
            && let Ok(bytes) = B64.decode(&rec.body)
            && bytes.len() == 8
        {
            let target = u64::from_be_bytes(bytes.try_into().unwrap());
            s.trim_point = s.trim_point.max(target.min(seq + 1));
        }
        s.records.push(MockRecord { seq_num: seq, body: rec.body, headers: rec.headers });
    }
    drop(map);
    st.notify.notify_waiters();
    (axum::http::StatusCode::OK, axum::Json(serde_json::json!({ "start": { "seq_num": start } })))
}

async fn s2_read(
    axum::extract::State(st): axum::extract::State<Arc<MockS2State>>,
    axum::extract::Path(stream): axum::extract::Path<String>,
    axum::extract::Query(q): axum::extract::Query<ReadQuery>,
) -> (axum::http::StatusCode, axum::Json<serde_json::Value>) {
    let wait_dur = Duration::from_secs(q.wait).min(Duration::from_millis(200));
    let deadline = tokio::time::Instant::now() + wait_dur;
    loop {
        let notified = st.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let batch: Vec<serde_json::Value> = {
            let map = st.streams.lock().unwrap();
            let Some(s) = map.get(&stream) else {
                return (axum::http::StatusCode::NOT_FOUND, axum::Json(serde_json::json!({ "error": "no such stream" })));
            };
            let from = q.seq_num.max(s.trim_point) as usize;
            s.records
                .iter()
                .skip(from)
                .take(q.count)
                .map(|r| serde_json::json!({ "seq_num": r.seq_num, "body": r.body, "headers": r.headers }))
                .collect()
        };
        if !batch.is_empty() {
            return (axum::http::StatusCode::OK, axum::Json(serde_json::json!({ "records": batch })));
        }
        if wait_dur.is_zero() || tokio::time::timeout_at(deadline, notified).await.is_err() {
            return (axum::http::StatusCode::RANGE_NOT_SATISFIABLE, axum::Json(serde_json::json!({})));
        }
    }
}

pub async fn start_mock_s2() -> (SocketAddr, Arc<MockS2State>, AbortHandle) {
    let state = Arc::new(MockS2State::default());
    let app = axum::Router::new()
        .route("/v1/streams", axum::routing::post(s2_create_stream))
        .route("/v1/streams/{stream}", axum::routing::patch(s2_patch_stream))
        .route("/v1/streams/{stream}/records", axum::routing::post(s2_append).get(s2_read))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    })
    .abort_handle();
    (addr, state, handle)
}

/// Waits until every `SqlNode` has caught up to the exact tail of `(cmd, fx)` and all three
/// streams `(cmd, fx, snap)` have stopped growing (so async snapshot announcements and `cmd`
/// trim records that update `_sqlog_meta.cmd_next` have settled before comparing `digest()`).
pub async fn wait_sql_quiesced(
    nodes: &[Arc<sqlog::sql::node::SqlNode>],
    s2: &MockS2State,
    cmd: &str,
    fx: &str,
    snap: &str,
    timeout: Duration,
) {
    let at_tail = |n: &Arc<sqlog::sql::node::SqlNode>| {
        let p = n.progress();
        !n.is_snapshotting() && p.cmd_next == s2.len(cmd) && p.fx_next == s2.len(fx)
    };
    let state = || {
        (
            s2.len(cmd),
            s2.len(fx),
            s2.len(snap),
            s2.trim_point(cmd),
            s2.trim_point(fx),
            s2.trim_point(snap),
        )
    };
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if !nodes.iter().all(at_tail) {
            tokio::time::sleep(Duration::from_millis(20)).await;
            continue;
        }
        let before = state();
        tokio::time::sleep(Duration::from_millis(120)).await;
        if before == state() && nodes.iter().all(at_tail) {
            return;
        }
    }
    let prog: Vec<_> = nodes.iter().map(|n| (n.progress(), n.is_snapshotting())).collect();
    panic!(
        "nodes did not reach quiescent tail: progress={prog:?}, streams=({cmd}:{}, {fx}:{}, {snap}:{})",
        s2.len(cmd),
        s2.len(fx),
        s2.len(snap),
    );
}

/// Executes a read-only `SELECT 1` barrier transaction on `node`, retrying if `node` was behind
/// a trim point and `restore()` jumped past the barrier's own effect (`outcome lost`).
pub async fn exec_sql_barrier(
    node: &sqlog::sql::node::SqlNode,
    timeout: Duration,
) -> sqlog::sql::node::TxnResult {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!rem.is_zero(), "sql barrier timed out");
        let res = tokio::time::timeout(
            rem,
            node.execute(sqlog::sql::model::SqlTxn {
                stmts: vec![sqlog::sql::model::Stmt { sql: "SELECT 1".into(), params: vec![] }],
                ..Default::default()
            }),
        )
        .await
        .expect("sql barrier timed out");
        match res {
            Ok(r) => return r,
            Err(e) if format!("{e:#}").contains("outcome lost") => {
                // `node` just restored from a snapshot that already included this barrier; retry
                // now that `node` is caught up.
                continue;
            }
            Err(e) => panic!("sql barrier failed: {e:#}"),
        }
    }
}


