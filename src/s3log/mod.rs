//! A command queue and effect log stored as S3 objects, as specified in tla/S3Log.tla.
//!
//! - `<prefix>/cmd/<name>`: one command, `<name>` a UUIDv7, written once with `If-None-Match: *`.
//! - `<prefix>/watermark`: a command name; absent is "". It only rises, by compare-and-set.
//!   A command whose writer sees it above the watermark after the PUT will be effected.
//! - `<prefix>/fx/<n>`: effect n = 1, 2, …, created with `If-None-Match: *`, so the first
//!   producer to write it wins. It holds the commands it ran with their results, and `last`,
//!   the greatest command name it covers.
//!
//! Producers raise the watermark, list commands up to it, execute them and write the next
//! effect. Readers apply effects by re-executing their commands, and resolve outcomes.

pub mod bench;
pub mod client;
mod store;

pub use store::{Objects, PutError, Store};

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use rand::Rng;
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::{ObjectStore, RetryConfig};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use tokio::task::AbortHandle;
use tokio::time::sleep;
use tracing::{error, warn};
use uuid::Uuid;

/// The application: deterministic, so every replica computes the same results.
pub trait StateMachine: Clone + Send + Sync + 'static {
    fn execute(&mut self, body: &[u8]) -> Vec<u8>;
}

#[derive(Clone, Debug)]
pub struct Config {
    /// How far behind the clock producers raise the watermark. A command whose PUT and second
    /// check take longer becomes Unknown.
    pub lag: Duration,
    /// How long to wait before looking again when there is nothing to do.
    pub poll: Duration,
    /// The most commands one effect runs.
    pub max_batch: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self { lag: Duration::from_millis(1000), poll: Duration::from_millis(50), max_batch: 1000 }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Effect {
    /// The greatest command name this effect ran; every name up to it is decided.
    pub last: String,
    /// The commands it ran, in name order.
    pub txns: Vec<Txn>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Txn {
    pub name: String,
    #[serde(with = "serde_bytes")]
    pub body: Vec<u8>,
    #[serde(with = "serde_bytes")]
    pub result: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Submit {
    /// Will be effected.
    Acked(String),
    /// May or may not be effected; the outcome tells.
    Unknown(String),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Ran(Vec<u8>),
    /// Will never run.
    Dead,
}

/// Names effect `n`: a letter giving the digit count (`a` = 1), then base62 digits `0-9A-Za-z`,
/// so key order is numeric order.
pub fn fx_name(mut n: u64) -> String {
    const DIGITS: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut s = Vec::new();
    loop {
        s.push(DIGITS[(n % 62) as usize]);
        n /= 62;
        if n == 0 {
            break;
        }
    }
    s.push(b'a' + s.len() as u8 - 1);
    s.reverse();
    String::from_utf8(s).unwrap()
}

/// The UUID with millisecond timestamp `ms` and all other bits 0: above every UUIDv7 from
/// before `ms`, below every one from `ms` on.
pub fn bound(ms: u64) -> String {
    Uuid::from_u128((ms as u128) << 80).to_string()
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

pub fn memory() -> Arc<dyn Store> {
    Arc::new(Objects(Arc::new(object_store::memory::InMemory::new())))
}

/// The S3 clients there are.
#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum Client {
    ObjectStore,
    Lean,
}

/// An S3-compatible bucket through `client`.
pub fn s3_with(client: Client, endpoint: &str, bucket: &str, access_key: &str, secret_key: &str, region: &str) -> anyhow::Result<Arc<dyn Store>> {
    match client {
        Client::ObjectStore => s3(endpoint, bucket, access_key, secret_key, region),
        Client::Lean => s3_lean(endpoint, bucket, access_key, secret_key, region),
    }
}

/// An S3-compatible bucket through object_store's client.
pub fn s3(endpoint: &str, bucket: &str, access_key: &str, secret_key: &str, region: &str) -> anyhow::Result<Arc<dyn Store>> {
    Ok(Arc::new(Objects(s3_object_store(endpoint, bucket, access_key, secret_key, region)?)))
}

/// An S3-compatible bucket through the lean client in `client`.
pub fn s3_lean(endpoint: &str, bucket: &str, access_key: &str, secret_key: &str, region: &str) -> anyhow::Result<Arc<dyn Store>> {
    Ok(Arc::new(client::S3Client::new(endpoint, bucket, access_key, secret_key, region)?))
}

/// object_store's S3 client. It never retries; the protocol decides what to retry.
pub fn s3_object_store(endpoint: &str, bucket: &str, access_key: &str, secret_key: &str, region: &str) -> anyhow::Result<Arc<dyn ObjectStore>> {
    let store = AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_allow_http(true)
        .with_bucket_name(bucket)
        .with_access_key_id(access_key)
        .with_secret_access_key(secret_key)
        .with_region(region)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .with_retry(RetryConfig { max_retries: 0, ..Default::default() })
        .build()?;
    Ok(Arc::new(store))
}

/// One database's objects under a prefix. Also the writer: see `submit`.
#[derive(Clone)]
pub struct S3Log {
    store: Arc<dyn Store>,
    prefix: String,
    pub config: Config,
    /// Requests made, by kind, e.g. "GET fx".
    pub requests: Arc<Mutex<BTreeMap<String, u64>>>,
}

/// The watermark as read, with the ETag to compare-and-set against; None if absent.
pub type Watermark = (String, Option<String>);

impl S3Log {
    pub fn new(store: Arc<dyn Store>, prefix: &str, config: Config) -> Self {
        Self { store, prefix: prefix.trim_matches('/').to_string(), config, requests: Default::default() }
    }

    fn count(&self, op: &str, key: &str) {
        let kind = key.split('/').next().unwrap_or(key);
        *self.requests.lock().unwrap().entry(format!("{op} {kind}")).or_default() += 1;
    }

    fn path(&self, key: &str) -> String {
        if self.prefix.is_empty() { key.to_string() } else { format!("{}/{key}", self.prefix) }
    }

    async fn get(&self, key: &str) -> anyhow::Result<Option<(Bytes, String)>> {
        self.count("GET", key);
        self.store.get(&self.path(key)).await
    }

    async fn create(&self, key: &str, body: Bytes) -> Result<(), PutError> {
        self.count("PUT", key);
        self.store.create(&self.path(key), body).await.map(drop)
    }

    /// Writes a command, once, never retrying. `pause` delays the PUT, to test late PUTs.
    pub async fn submit(&self, body: Vec<u8>, pause: Duration) -> Submit {
        let name = Uuid::now_v7().to_string();
        sleep(pause).await;
        if self.create(&format!("cmd/{name}"), body.into()).await.is_err() {
            return Submit::Unknown(name);
        }
        match self.watermark().await {
            Ok((w, _)) if name > w => Submit::Acked(name),
            _ => Submit::Unknown(name),
        }
    }

    pub async fn watermark(&self) -> anyhow::Result<Watermark> {
        Ok(match self.get("watermark").await? {
            Some((body, etag)) => (String::from_utf8(body.to_vec())?, Some(etag)),
            None => (String::new(), None),
        })
    }

    /// Raises the watermark from `w` to `bound(now - lag)` if that is higher, returning the new
    /// value. Fails if it changed since `w` was read.
    async fn raise(&self, (w, etag): &Watermark) -> anyhow::Result<Option<Watermark>> {
        let lag_ms = u64::try_from(self.config.lag.as_millis()).unwrap_or(u64::MAX);
        let to = bound(now_ms().saturating_sub(lag_ms));
        if to <= *w {
            return Ok(None);
        }
        self.count("PUT", "watermark");
        let (key, body) = (self.path("watermark"), Bytes::from(to.clone()));
        let etag = match etag {
            Some(etag) => self.store.update(&key, etag, body).await?,
            None => self.store.create(&key, body).await?,
        };
        Ok(Some((to, Some(etag))))
    }

    /// Lists command names after `after` and up to `upto`, ascending, at most `max`.
    pub async fn commands(&self, after: &str, upto: &str, max: usize) -> anyhow::Result<Vec<String>> {
        if max == 0 {
            return Ok(Vec::new());
        }
        let dir = self.path("cmd");
        self.count("LIST", "cmd");
        let from = match after {
            "" => String::new(),
            _ => self.path(&format!("cmd/{after}")),
        };
        let mut list = self.store.list(&dir, &from);
        let mut names: Vec<String> = Vec::new();
        while names.len() < max
            && let Some(key) = list.try_next().await?
        {
            let name = key.rsplit_once('/').context("bad command key")?.1.to_string();
            anyhow::ensure!(name.as_str() > names.last().map_or(after, String::as_str), "listing out of order at {name}");
            if name.as_str() > upto {
                break;
            }
            names.push(name);
        }
        Ok(names)
    }

    async fn command(&self, name: &str) -> anyhow::Result<Vec<u8>> {
        Ok(self.get(&format!("cmd/{name}")).await?.context("listed command missing")?.0.to_vec())
    }

    pub async fn effect(&self, n: u64) -> anyhow::Result<Option<Effect>> {
        let Some((body, _)) = self.get(&format!("fx/{}", fx_name(n))).await? else { return Ok(None) };
        Ok(Some(rmp_serde::from_slice(&body)?))
    }

    /// Reads every effect, from the first.
    pub async fn effects(&self) -> anyhow::Result<Vec<Effect>> {
        let mut all = Vec::new();
        while let Some(fx) = self.effect(all.len() as u64 + 1).await? {
            all.push(fx);
        }
        Ok(all)
    }

    /// Creates effect `n` unless another producer did.
    async fn create_effect(&self, n: u64, fx: &Effect) -> anyhow::Result<Created> {
        let key = format!("fx/{}", fx_name(n));
        let ours = Bytes::from(rmp_serde::to_vec(fx)?);
        loop {
            // A lost race (412), a conflict (409) and an unknown outcome all end here: the
            // object tells which.
            let Err(e) = self.create(&key, ours.clone()).await else { return Ok(Created::Ours) };
            match self.get(&key).await? {
                Some((theirs, _)) if theirs == ours => return Ok(Created::Same),
                Some((theirs, _)) => return Ok(Created::Theirs(rmp_serde::from_slice(&theirs)?)),
                None => {
                    warn!("s3log: retrying effect {n}: {e}");
                    sleep(self.config.poll).await;
                }
            }
        }
    }

    /// The outcome of `name`, which effect `n` covers: searches back for the effect whose
    /// range holds it.
    async fn find(&self, name: &str, mut n: u64) -> anyhow::Result<Outcome> {
        while n > 0 {
            let fx = self.effect(n).await?.context("applied effect missing")?;
            if fx.last.as_str() < name {
                break;
            }
            if let Some(t) = fx.txns.iter().find(|t| t.name == name) {
                return Ok(Outcome::Ran(t.result.clone()));
            }
            n -= 1;
        }
        Ok(Outcome::Dead)
    }
}

enum Created {
    Ours,
    /// Ours, or another producer's with the same bytes.
    Same,
    Theirs(Effect),
}

#[derive(Default)]
pub struct Stats {
    /// Effects this producer's PUT created.
    pub written: AtomicU64,
    /// Effects found holding exactly what this producer would have written.
    pub same: AtomicU64,
    pub races_lost: AtomicU64,
    pub diverged: AtomicU64,
    /// Producer cycles that wrote or lost an effect.
    pub cycles: AtomicU64,
    /// Microseconds spent in each of `PHASES`.
    pub phase_us: [AtomicU64; 6],
}

/// The parts of a producer cycle, as timed in `Stats::phase_us`.
pub const PHASES: [&str; 6] = ["catch up", "watermark", "list", "fetch", "execute", "effect"];

struct Applied {
    /// The next effect to apply.
    next: u64,
    /// `last` of the applied effects.
    last: String,
    waiters: BTreeMap<String, Vec<oneshot::Sender<Outcome>>>,
}

/// What a writer driving a replica has learned: see `Replica::drive`.
#[derive(Clone)]
struct Pace {
    /// The watermark as last read or written.
    wm: Watermark,
    /// Average time between effects, as this writer saw them appear.
    gap: Duration,
    /// When this writer last saw a new effect, and the next effect then.
    seen_at: std::time::Instant,
    seen_next: u64,
}

/// A state machine following the effects; a producer also writes them.
pub struct Replica<S> {
    log: S3Log,
    state: Mutex<S>,
    applied: Mutex<Applied>,
    /// Serializes applying and producing effects, so effects are applied once, in order.
    applier: tokio::sync::Mutex<()>,
    /// What the writer driving this replica has learned: see `drive`.
    pace: Mutex<Pace>,
    pub stats: Stats,
}

impl<S: StateMachine> Replica<S> {
    /// Starts applying effects from the first. Aborting the handle stops the replica.
    pub fn start(log: S3Log, state: S, producer: bool) -> (Arc<Self>, AbortHandle) {
        let replica = Self::passive(log, state);
        let task = tokio::spawn(replica.clone().run(producer));
        (replica, task.abort_handle())
    }

    /// A replica that applies effects only when its writer drives it: see `drive`.
    pub fn passive(log: S3Log, state: S) -> Arc<Self> {
        let applied = Applied { next: 1, last: String::new(), waiters: BTreeMap::new() };
        let pace = Mutex::new(Pace { wm: (String::new(), None), gap: Duration::from_millis(100), seen_at: std::time::Instant::now(), seen_next: 1 });
        Arc::new(Self {
            log,
            state: Mutex::new(state),
            applied: Mutex::new(applied),
            applier: tokio::sync::Mutex::new(()),
            pace,
            stats: Stats::default(),
        })
    }

    pub fn state(&self) -> S {
        self.state.lock().unwrap().clone()
    }

    /// The next effect to apply, and `last` of the applied ones.
    pub fn progress(&self) -> (u64, String) {
        let a = self.applied.lock().unwrap();
        (a.next, a.last.clone())
    }

    /// Resolves once an applied effect covers `name`: `Ran` if it ran it, else `Dead`.
    pub async fn wait_outcome(&self, name: &str) -> anyhow::Result<Outcome> {
        match self.register(name) {
            Ok(rx) => Ok(rx.await?),
            Err(n) => self.log.find(name, n).await,
        }
    }

    /// A receiver for `name`'s outcome, or, if an applied effect already covers it, the
    /// latest applied effect.
    fn register(&self, name: &str) -> Result<oneshot::Receiver<Outcome>, u64> {
        let mut a = self.applied.lock().unwrap();
        if name > a.last.as_str() {
            let (tx, rx) = oneshot::channel();
            a.waiters.entry(name.to_string()).or_default().push(tx);
            Ok(rx)
        } else {
            Err(a.next - 1)
        }
    }

    /// Waits for `name`'s outcome, producing only when no one else seems to. After catching
    /// up, waits two to three times the usual gap between effects (within `stall`); if
    /// meanwhile neither a new effect appeared nor the watermark moved (producers raise it
    /// every cycle), runs a producer cycle itself.
    pub async fn drive(&self, name: &str, stall: std::ops::RangeInclusive<Duration>) -> anyhow::Result<Outcome> {
        anyhow::ensure!(stall.start() <= stall.end(), "stall range must be non-empty");
        let mut rx = match self.register(name) {
            Ok(rx) => rx,
            Err(n) => return self.log.find(name, n).await,
        };
        let mut p = self.pace.lock().unwrap().clone();
        let outcome = loop {
            let step = async {
                self.catch_up().await?;
                self.observe(&mut p);
                if let Ok(o) = rx.try_recv() {
                    return anyhow::Ok(Some(o));
                }
                if p.wm.0.is_empty() {
                    p.wm = self.log.watermark().await?;
                }
                let pause = p.gap.mul_f64(rand::thread_rng().gen_range(2.0..3.0)).clamp(*stall.start(), *stall.end());
                sleep(pause).await;
                if let Ok(o) = rx.try_recv() {
                    return Ok(Some(o));
                }
                if self.follow().await? {
                    return Ok(None);
                }
                if let Ok(o) = rx.try_recv() {
                    return Ok(Some(o));
                }
                let wm = self.log.watermark().await?;
                if wm.0 != p.wm.0 {
                    p.wm = wm; // a producer is at work
                    return Ok(None);
                }
                self.produce(&mut p.wm).await?;
                Ok(None)
            };
            match step.await {
                Ok(Some(o)) => break o,
                Ok(None) => {}
                Err(e) => {
                    warn!("s3log: {e:#}");
                    sleep(self.log.config.poll).await;
                }
            }
        };
        *self.pace.lock().unwrap() = p;
        Ok(outcome)
    }

    /// Folds the effects applied since the last call into the average gap between effects.
    fn observe(&self, p: &mut Pace) {
        let next = self.progress().0;
        if next > p.seen_next {
            let now = std::time::Instant::now();
            let gap = (now - p.seen_at) / u32::try_from(next - p.seen_next).unwrap_or(u32::MAX);
            p.gap = p.gap.mul_f64(0.8) + gap.mul_f64(0.2);
            (p.seen_at, p.seen_next) = (now, next);
        }
    }

    /// Applies every effect there is.
    pub async fn catch_up(&self) -> anyhow::Result<()> {
        let _g = self.applier.lock().await;
        while self.follow_locked().await? {}
        Ok(())
    }

    async fn run(self: Arc<Self>, producer: bool) {
        let mut wm = (String::new(), None);
        loop {
            let step = if producer { self.produce(&mut wm).await } else { self.follow().await };
            match step {
                Ok(true) => {}
                Ok(false) => sleep(self.log.config.poll).await,
                Err(e) => {
                    warn!("s3log: {e:#}");
                    sleep(self.log.config.poll).await;
                }
            }
        }
    }

    /// Applies the next effect; false if there is none yet.
    async fn follow(&self) -> anyhow::Result<bool> {
        let _g = self.applier.lock().await;
        self.follow_locked().await
    }

    /// Caller holds `applier`.
    async fn follow_locked(&self) -> anyhow::Result<bool> {
        let n = self.progress().0;
        let Some(fx) = self.log.effect(n).await? else { return Ok(false) };
        self.apply(n, &fx);
        Ok(true)
    }

    /// Re-executes effect `n`'s commands, which must give the recorded results. Caller holds `applier`.
    fn apply(&self, n: u64, fx: &Effect) {
        let mut state = self.state.lock().unwrap();
        for t in &fx.txns {
            if state.execute(&t.body) != t.result {
                self.stats.diverged.fetch_add(1, Relaxed);
                error!(n, name = t.name, "s3log: result differs from the effect's");
            }
        }
        drop(state);
        self.resolve(n, fx);
    }

    /// Records effect `n` as applied and resolves the waiters it decides. Caller holds `applier`.
    fn resolve(&self, n: u64, fx: &Effect) {
        let mut a = self.applied.lock().unwrap();
        assert_eq!(a.next, n, "effects must be applied in order");
        a.next = n + 1;
        a.last = fx.last.clone();
        for t in &fx.txns {
            for tx in a.waiters.remove(&t.name).unwrap_or_default() {
                let _ = tx.send(Outcome::Ran(t.result.clone()));
            }
        }
        let mut undecided = a.waiters.split_off(&fx.last);
        if let Some(dead_at_last) = undecided.remove(&fx.last) {
            for tx in dead_at_last {
                let _ = tx.send(Outcome::Dead);
            }
        }
        for tx in std::mem::replace(&mut a.waiters, undecided).into_values().flatten() {
            let _ = tx.send(Outcome::Dead);
        }
    }

    /// One producer cycle; false if there was nothing to do.
    async fn produce(&self, wm: &mut Watermark) -> anyhow::Result<bool> {
        let _g = self.applier.lock().await;
        let mut t = std::time::Instant::now();
        let mut lap = |phase: usize| {
            self.stats.phase_us[phase].fetch_add(t.elapsed().as_micros() as u64, Relaxed);
            t = std::time::Instant::now();
        };
        while self.follow_locked().await? {}
        lap(0);
        // A value the watermark held before the listing is all safety needs, so the one we
        // just wrote will do. Otherwise read it: losing the race is fine.
        *wm = match self.log.raise(wm).await {
            Ok(Some(raised)) => raised,
            _ => self.log.watermark().await?,
        };
        lap(1);
        let (next, last) = self.progress();
        if last >= wm.0 {
            return Ok(false);
        }
        let names = self.log.commands(&last, &wm.0, self.log.config.max_batch).await?;
        lap(2);
        if names.is_empty() {
            return Ok(false);
        }
        // Owned names and log: borrowing them here trips rustc's Send check on the task.
        let fetch = |n: String| {
            let log = self.log.clone();
            async move { log.command(&n).await }
        };
        let bodies: Vec<_> = futures::stream::iter(names.clone()).map(fetch).buffered(32).try_collect().await?;
        lap(3);
        let mut state = self.state();
        let txns: Vec<_> = names.into_iter().zip(bodies).map(|(name, body)| Txn { result: state.execute(&body), name, body }).collect();
        let fx = Effect { last: txns.last().unwrap().name.clone(), txns };
        lap(4);
        let created = self.log.create_effect(next, &fx).await?;
        lap(5);
        self.stats.cycles.fetch_add(1, Relaxed);
        match created {
            created @ (Created::Ours | Created::Same) => {
                *self.state.lock().unwrap() = state;
                self.resolve(next, &fx);
                let stat = if matches!(created, Created::Ours) { &self.stats.written } else { &self.stats.same };
                stat.fetch_add(1, Relaxed);
            }
            Created::Theirs(theirs) => {
                self.stats.races_lost.fetch_add(1, Relaxed);
                self.apply(next, &theirs);
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_fx_name(s: &str) -> u64 {
        s[1..].bytes().fold(0, |n, d| {
            let d = match d {
                b'0'..=b'9' => d - b'0',
                b'A'..=b'Z' => d - b'A' + 10,
                _ => d - b'a' + 36,
            };
            n * 62 + d as u64
        })
    }

    #[test]
    fn fx_names() {
        for (n, s) in [(1, "a1"), (61, "az"), (62, "b10"), (3843, "bzz"), (3844, "c100")] {
            assert_eq!(fx_name(n), s);
        }
        assert!(fx_name(u64::MAX).starts_with('k'));
        let mut ns: Vec<u64> = (0..100_000).step_by(7).chain([3843, 3844, 238327, 238328, u64::MAX - 1, u64::MAX]).collect();
        ns.extend((0..64).map(|b| 1u64 << b));
        ns.sort();
        ns.dedup();
        for w in ns.windows(2) {
            assert!(fx_name(w[0]) < fx_name(w[1]), "{} {}", w[0], w[1]);
        }
        for n in ns {
            assert_eq!(parse_fx_name(&fx_name(n)), n);
        }
    }

    #[test]
    fn bounds() {
        let t = now_ms();
        assert_eq!(bound(0x0123_4567_89ab), "01234567-89ab-0000-0000-000000000000");
        let at = |ms: u64| Uuid::new_v7(uuid::Timestamp::from_unix(uuid::NoContext, ms / 1000, (ms % 1000) as u32 * 1_000_000)).to_string();
        for _ in 0..1000 {
            assert!(at(t - 1) < bound(t) && bound(t) < at(t) && at(t) < bound(t + 1));
        }
        assert!(bound(t) < Uuid::now_v7().to_string() && "" < bound(t).as_str());
    }

    #[tokio::test]
    async fn find_searches_back() {
        let log = S3Log::new(memory(), "t", Config::default());
        let txn = |name: &str| Txn { name: name.into(), body: vec![], result: name.as_bytes().to_vec() };
        for (n, last, names) in [(1, "b", vec!["a"]), (2, "d", vec!["c", "d"])] {
            let fx = Effect { last: last.into(), txns: names.into_iter().map(txn).collect() };
            assert!(matches!(log.create_effect(n, &fx).await.unwrap(), Created::Ours));
        }
        for (name, outcome) in [("0", Outcome::Dead), ("a", Outcome::Ran(b"a".to_vec())), ("b", Outcome::Dead), ("c", Outcome::Ran(b"c".to_vec()))] {
            assert_eq!(log.find(name, 2).await.unwrap(), outcome);
        }
    }

    #[tokio::test]
    async fn effect_race() {
        let log = S3Log::new(memory(), "t", Config::default());
        let fx = |last: &str| Effect { last: last.into(), txns: vec![Txn { name: last.into(), body: vec![], result: vec![] }] };
        assert!(matches!(log.create_effect(1, &fx("a")).await.unwrap(), Created::Ours));
        assert!(matches!(log.create_effect(1, &fx("a")).await.unwrap(), Created::Same));
        assert!(matches!(log.create_effect(1, &fx("b")).await.unwrap(), Created::Theirs(t) if t == fx("a")));
    }
}
