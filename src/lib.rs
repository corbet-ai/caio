//! `caio`: one reading of what is left on every account's quota pool, cached with its age.
//!
//! No background timer: readings are taken on demand (`observe_all`), and a reading is as old as the
//! question: what was used up while a plan answered may be missing in it.
//! Distinct observer commands run once in parallel. Both `observe-cache.json` and `slots.json` are
//! guarded by ONE exclusive file lock (`state.lock`). Order is a per-pool sequence number (`seq`)
//! incremented under the lock at every publish; no decision compares timestamps for order, and
//! values returned to callers are read directly from the cache under the lock after the write.

pub mod agy;
pub mod codexbar;
pub mod local_stats;
pub use caih::time;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
pub use caih::error::ErrorKind;
use caih::error::{ErrorInfo, classify_exit};
use caih::proc::{self, Outcome, Spec};
use serde::{Deserialize, Serialize};

pub const SCHEMA_VERSION: u32 = 1;
pub const CACHE_SCHEMA_VERSION: u32 = 2;
pub const DEFAULT_MAX_AGE_SECS: u64 = 900;
pub const STATE_LOCK_FILE: &str = "state.lock";

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// How an account pool's remaining quota is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ObserverKind {
    #[default]
    None,
    Codexbar,
    AgyUsage,
    Ccusage,
    OpencodeStats,
    Command,
}

impl ObserverKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ObserverKind::None => "none",
            ObserverKind::Codexbar => "codexbar",
            ObserverKind::AgyUsage => "agy-usage",
            ObserverKind::Ccusage => "ccusage",
            ObserverKind::OpencodeStats => "opencode-stats",
            ObserverKind::Command => "command",
        }
    }
}

/// Declared observer configuration attached to an account pool.
///
/// A field this version does not know is passed over, for an added field to hold no reader of
/// an account file up: such a reader gives the notice. A file's owner, and `caio observe
/// --targets`, refuse it themselves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObserverConfig {
    #[serde(default)]
    pub kind: ObserverKind,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub argv: Vec<String>,
    /// The longest the command may take, in seconds.
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
}

/// Only for a command that would never end. One that is merely slow has to be waited for: without
/// its answer nobody knows what is left, and an order is refused although there is enough. The
/// former 25 seconds did that on every busy machine. `agy usage` itself gives a dead line up after
/// two minutes, so no command that still works comes near this.
fn default_timeout_secs() -> u64 {
    300
}

/// One pool target passed to the observer.
#[derive(Debug, Clone)]
pub struct PoolTarget {
    pub account: String,
    pub vendor: String,
    pub pool: String,
    pub unit: String,
    pub capacity: f64,
    pub protected_reserve: f64,
    pub max_age_secs: u64,
    pub observer: ObserverConfig,
}

/// Status of a pool reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationStatus {
    Ok,
    NoMeter,
    ActivityOnly,
    Error,
}

/// Closed set of recognized quota window meter kinds (never stores raw observer labels).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MeterKind {
    #[serde(alias = "weekly")]
    Week,
    #[serde(alias = "5h", alias = "five_hour", alias = "five-hour-window")]
    FiveHour,
    #[serde(alias = "daily")]
    Day,
    #[serde(alias = "session")]
    Session,
}

impl MeterKind {
    pub fn as_str(self) -> &'static str {
        match self {
            MeterKind::Week => "week",
            MeterKind::FiveHour => "five-hour",
            MeterKind::Day => "day",
            MeterKind::Session => "session",
        }
    }
}

impl std::fmt::Display for MeterKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Internal parsed window from an observer: numbers, closed meter enum, and parsed UTC epoch only
/// (never free text).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParsedWindow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meter: Option<MeterKind>,
    pub left: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at_epoch: Option<u64>,
}

/// One window reading within a pool. `label` is derived strictly from our declared `pool` id,
/// never from the observed tool.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowReading {
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meter: Option<MeterKind>,
    pub left: Option<f64>,
    pub resets_at: Option<String>,
}

/// Stable JSON record for a single pool in `cai quota --json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PoolObservation {
    pub account: String,
    pub vendor: String,
    pub pool: String,
    pub unit: String,
    pub capacity: f64,
    pub protected_reserve: f64,
    pub left: Option<f64>,
    pub resets_at: Option<String>,
    pub observed_at: String,
    pub age_secs: u64,
    pub source: String,
    pub status: ObservationStatus,
    #[serde(default)]
    pub windows: Vec<WindowReading>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorInfo>,
}

/// Top-level JSON document emitted by `cai quota --json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ObservationSnapshot {
    pub schema_version: u32,
    pub generated_at: String,
    pub pools: Vec<PoolObservation>,
    /// What the command of a pool said on its way to an error, by pool: why nobody knows what is
    /// left, and often what to do about it. For the person who asked just now and for nobody
    /// else: it is another program's text and may hold anything, so it goes into no file.
    #[serde(skip)]
    pub said: BTreeMap<String, String>,
}

/// Structured record of an offer temporarily exhausted by a source refusal (no free text).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExhaustedOffer {
    pub until_epoch: u64,
    pub observed_epoch: u64,
    pub reason: ErrorKind,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheFile {
    pub schema_version: u32,
    pub entries: HashMap<String, CachedPool>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub exhausted_offers: HashMap<String, ExhaustedOffer>,
}

/// Cache v2 entry: strictly numbers, parsed timestamps, per-pool sequence number, and fixed enums —
/// zero free-text fields from observed tools. Labels and RFC 3339 timestamps are always derived at
/// read-out.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CachedPool {
    /// Per-pool monotonic sequence number, incremented under `state.lock` at every publish.
    #[serde(default)]
    pub seq: u64,
    pub observed_epoch: u64,
    pub source: ObserverKind,
    pub status: ObservationStatus,
    #[serde(default)]
    pub windows: Vec<ParsedWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorInfo>,
}

impl CacheFile {
    pub fn empty() -> Self {
        Self {
            schema_version: CACHE_SCHEMA_VERSION,
            entries: HashMap::new(),
            exhausted_offers: HashMap::new(),
        }
    }

    pub fn mark_offer_exhausted(
        &mut self,
        offer_key: String,
        until_epoch: u64,
        observed_epoch: u64,
        reason: ErrorKind,
    ) {
        self.exhausted_offers.insert(
            offer_key,
            ExhaustedOffer {
                until_epoch,
                observed_epoch,
                reason,
            },
        );
    }

    pub fn active_exhaustion(&self, offer_key: &str, now: u64) -> Option<&ExhaustedOffer> {
        let ex = self.exhausted_offers.get(offer_key)?;
        (now < ex.until_epoch).then_some(ex)
    }

    pub fn prune_expired_exhaustions(&mut self, now: u64) {
        self.exhausted_offers.retain(|_, ex| now < ex.until_epoch);
    }

    pub fn pool_seq(&self, pool: &str) -> u64 {
        self.entries.get(pool).map_or(0, |e| e.seq)
    }

    /// Publish `entry` for `pool`, incrementing its per-pool sequence number.
    pub fn publish_entry(&mut self, pool: String, mut entry: CachedPool) -> u64 {
        let next_seq = self.pool_seq(&pool).saturating_add(1);
        entry.seq = next_seq;
        self.entries.insert(pool, entry);
        next_seq
    }

    /// Publish `entry` for `pool` only if the pool's current sequence number still equals
    /// `expected_seq` (no concurrent publish intervened). Returns `true` if written.
    pub fn publish_entry_if_seq(
        &mut self,
        pool: String,
        expected_seq: u64,
        mut entry: CachedPool,
    ) -> bool {
        let cur_seq = self.pool_seq(&pool);
        if cur_seq != expected_seq {
            return false;
        }
        entry.seq = cur_seq.saturating_add(1);
        self.entries.insert(pool, entry);
        true
    }

    /// Mark `pool_id` as unknown (`ObservationStatus::Error` with `ObserverRefreshFailed`) and
    /// increment its per-pool sequence number. Never compares timestamps for order.
    pub fn mark_unknown(&mut self, pool_id: &str, now: u64) -> u64 {
        let existing = self.entries.get(pool_id);
        let next_seq = existing.map_or(1, |e| e.seq.saturating_add(1));
        let source = existing.map_or(ObserverKind::None, |e| e.source);
        self.entries.insert(
            pool_id.to_owned(),
            CachedPool {
                seq: next_seq,
                observed_epoch: now,
                source,
                status: ObservationStatus::Error,
                windows: Vec::new(),
                error: Some(ErrorInfo::new(ErrorKind::ObserverRefreshFailed)),
            },
        );
        next_seq
    }
}

pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

pub fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

pub fn cache_path(state_dir: &Path) -> PathBuf {
    state_dir.join("observe-cache.json")
}

/// Path of the readings taken so far, one `PoolObservation` a line.
pub fn history_path(state_dir: &Path) -> PathBuf {
    state_dir.join("quota.jsonl")
}

/// Path of the single exclusive lock file guarding both `observe-cache.json` and `slots.json`.
pub fn state_lock_path(state_dir: &Path) -> PathBuf {
    state_dir.join(STATE_LOCK_FILE)
}

/// Exclusive OS file lock guarding both the observation cache and the slot reservation ledger.
pub struct StateLock {
    state_dir: PathBuf,
    file: File,
}

impl StateLock {
    /// Create `state_dir` if needed and acquire the exclusive state lock.
    pub fn acquire(state_dir: &Path) -> Result<Self> {
        fs::create_dir_all(state_dir)
            .with_context(|| format!("cannot create state dir {}", state_dir.display()))?;
        let path = state_lock_path(state_dir);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .with_context(|| format!("cannot open state lock {}", path.display()))?;
        // A signal ends the wait for a lock. Giving up here would leave the slots of a harness
        // that ran as they are; whoever is asked to stop does so after this step.
        loop {
            match file.lock() {
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                done => break done.with_context(|| format!("cannot lock {}", path.display()))?,
            }
        }
        Ok(Self {
            state_dir: state_dir.to_path_buf(),
            file,
        })
    }

    /// Acquire the exclusive state lock only if `state_dir` already exists (for read-only queries
    /// that must not create the state directory).
    pub fn acquire_if_dir_exists(state_dir: &Path) -> Result<Option<Self>> {
        // Only "not there" means none: `exists()` also answers false when it may not look.
        let there = state_dir
            .try_exists()
            .with_context(|| format!("cannot look at {}", state_dir.display()))?;
        if !there {
            return Ok(None);
        }
        Ok(Some(Self::acquire(state_dir)?))
    }

    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    pub fn load_cache(&self) -> Result<CacheFile> {
        parse_cache_file(&cache_path(&self.state_dir))
    }

    pub fn save_cache(&self, cache: &CacheFile) -> Result<()> {
        write_cache_atomic(&self.state_dir, cache)
    }
}

impl Drop for StateLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

/// Binding (minimum) remaining balance across `windows`; returns `None` if absent or non-finite/negative.
pub fn binding_left(windows: &[ParsedWindow]) -> Option<f64> {
    let mut best: Option<f64> = None;
    for w in windows {
        let Some(v) = w.left else { continue };
        if !v.is_finite() || v < 0.0 {
            return None;
        }
        best = Some(match best {
            None => v,
            Some(prev) => prev.min(v),
        });
    }
    best
}

/// Convert a `PoolObservation` (e.g. from test callbacks) into a `CachedPool` entry.
pub fn cached_pool_from_observation(obs: &PoolObservation) -> CachedPool {
    let now = now_secs();
    let read_at = time::parse_rfc3339(&obs.observed_at);
    // Without a readable time the age of a balance is unknown, so it must not pass as fresh.
    // The entry is then an error, dated now like every other error.
    let undated = read_at.is_none() && obs.status == ObservationStatus::Ok;
    let observed_epoch = read_at.unwrap_or(now).min(now.saturating_sub(obs.age_secs));
    let source = match obs.source.as_str() {
        "codexbar" => ObserverKind::Codexbar,
        "agy-usage" => ObserverKind::AgyUsage,
        "ccusage" => ObserverKind::Ccusage,
        "opencode-stats" => ObserverKind::OpencodeStats,
        "command" => ObserverKind::Command,
        _ => ObserverKind::None,
    };
    let windows = if !obs.windows.is_empty() {
        obs.windows
            .iter()
            .map(|w| ParsedWindow {
                meter: w.meter,
                left: w.left,
                resets_at_epoch: w.resets_at.as_deref().and_then(time::parse_rfc3339),
            })
            .collect()
    } else if obs.left.is_some() || obs.resets_at.is_some() {
        vec![ParsedWindow {
            meter: None,
            left: obs.left,
            resets_at_epoch: obs.resets_at.as_deref().and_then(time::parse_rfc3339),
        }]
    } else {
        Vec::new()
    };
    let mut entry = CachedPool {
        seq: 0,
        observed_epoch,
        source,
        status: obs.status,
        windows,
        error: obs.error,
    };
    if undated {
        entry.observed_epoch = now;
        entry.status = ObservationStatus::Error;
        entry.windows = Vec::new();
        entry.error = Some(ErrorInfo::new(ErrorKind::Unparsable));
    }
    entry
}

/// Read the cache without the state lock, creating nothing: a missing cache is an empty one.
/// Writers replace the file in one step, so what is read is one whole publication.
pub fn read_cache(state_dir: &Path) -> Result<CacheFile> {
    parse_cache_file(&cache_path(state_dir))
}

fn parse_cache_file(path: &Path) -> Result<CacheFile> {
    // Only a cache that is not there is an empty one: one that cannot be read is an error.
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(CacheFile::empty()),
        Err(err) => {
            return Err(err)
                .with_context(|| format!("cannot read observation cache {}", path.display()));
        }
    };
    if text.trim().is_empty() {
        return Ok(CacheFile::empty());
    }
    let val: serde_json::Value = serde_json::from_str(&text)
        .with_context(|| format!("malformed observation cache {}", path.display()))?;
    let Some(version) = val
        .get("schema_version")
        .and_then(serde_json::Value::as_u64)
    else {
        anyhow::bail!(
            "malformed observation cache {} (missing schema_version)",
            path.display()
        );
    };
    if version < u64::from(CACHE_SCHEMA_VERSION) {
        // Older cache schema versions are discarded on load, never migrated.
        return Ok(CacheFile::empty());
    }
    if version > u64::from(CACHE_SCHEMA_VERSION) {
        anyhow::bail!(
            "unsupported observation cache schema_version {version} in {}",
            path.display()
        );
    }
    serde_json::from_value(val)
        .with_context(|| format!("malformed observation cache {}", path.display()))
}

fn write_cache_atomic(state_dir: &Path, cache: &CacheFile) -> Result<()> {
    let path = cache_path(state_dir);
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = state_dir.join(format!(
        ".observe-cache.tmp.{}.{}.{}",
        std::process::id(),
        now_secs(),
        seq
    ));
    let body = serde_json::to_vec_pretty(cache)?;
    {
        let mut f = File::create(&tmp)
            .with_context(|| format!("cannot create cache temp file {}", tmp.display()))?;
        f.write_all(&body)?;
        f.sync_all()?;
    }
    if let Err(err) = fs::rename(&tmp, &path) {
        let _ = fs::remove_file(&tmp);
        return Err(err)
            .with_context(|| format!("cannot replace {} with {}", path.display(), tmp.display()));
    }
    Ok(())
}

fn materialize_observation(
    t: &PoolTarget,
    entry: &CachedPool,
    generated_epoch: u64,
) -> PoolObservation {
    let windows = materialize_windows(&t.pool, &entry.windows);
    let (left, resets_at) = binding_window(&windows);
    PoolObservation {
        account: t.account.clone(),
        vendor: t.vendor.clone(),
        pool: t.pool.clone(),
        unit: t.unit.clone(),
        capacity: t.capacity,
        protected_reserve: t.protected_reserve,
        left,
        resets_at,
        observed_at: time::format_rfc3339(entry.observed_epoch),
        age_secs: generated_epoch.saturating_sub(entry.observed_epoch),
        source: entry.source.as_str().to_owned(),
        status: entry.status,
        windows,
        error: entry.error,
    }
}

/// Materialize an `ObservationSnapshot` directly from `cache` (always called while `StateLock`
/// is held, after any write).
pub fn materialize_snapshot(targets: &[PoolTarget], cache: &CacheFile) -> ObservationSnapshot {
    let max_obs_epoch = targets
        .iter()
        .filter_map(|t| cache.entries.get(&t.pool))
        .map(|entry| entry.observed_epoch)
        .max()
        .unwrap_or(0);
    let generated_epoch = now_secs().max(max_obs_epoch);

    let pools = targets
        .iter()
        .filter_map(|t| {
            let entry = cache.entries.get(&t.pool)?;
            Some(materialize_observation(t, entry, generated_epoch))
        })
        .collect();
    ObservationSnapshot {
        schema_version: SCHEMA_VERSION,
        generated_at: time::format_rfc3339(generated_epoch),
        pools,
        said: BTreeMap::new(),
    }
}

/// Read a single pool's cached observation (if present) under `state.lock`, deriving labels and
/// timestamps strictly from `pool_id` and cached epochs, and updating `age_secs` relative to `now`.
pub fn read_cached_pool(
    state_dir: &Path,
    pool_id: &str,
    now: u64,
) -> Result<Option<PoolObservation>> {
    let Some(lock) = StateLock::acquire_if_dir_exists(state_dir)? else {
        return Ok(None);
    };
    let cache = lock.load_cache()?;
    let Some(entry) = cache.entries.get(pool_id) else {
        return Ok(None);
    };
    let windows = materialize_windows(pool_id, &entry.windows);
    let (left, resets_at) = binding_window(&windows);
    let account = pool_id.split('/').next().unwrap_or("").to_owned();
    Ok(Some(PoolObservation {
        account,
        vendor: String::new(),
        pool: pool_id.to_owned(),
        unit: String::new(),
        capacity: 0.0,
        protected_reserve: 0.0,
        left,
        resets_at,
        observed_at: time::format_rfc3339(entry.observed_epoch),
        age_secs: now.saturating_sub(entry.observed_epoch),
        source: entry.source.as_str().to_owned(),
        status: entry.status,
        windows,
        error: entry.error,
    }))
}

/// Observe every pool in `targets`, reusing cached entries younger than `max_age_secs` (pass `0`
/// to force a fresh reading). Distinct live commands run once in parallel.
pub fn observe_all(
    targets: &[PoolTarget],
    state_dir: &Path,
    max_age_secs: u64,
    timeout_override: Option<u64>,
) -> Result<ObservationSnapshot> {
    let young = |_: &PoolTarget, kept: &CachedPool, now: u64| {
        max_age_secs > 0 && now.saturating_sub(kept.observed_epoch) <= max_age_secs
    };
    observe(targets, state_dir, young, timeout_override)
}

/// Observe every pool in `targets`. `serves` says of the reading kept for a pool, and the time now,
/// whether it is still good enough; the other pools are asked. The marker of a reading that is
/// void ([`CacheFile::mark_unknown`]) never is, where there is a command to ask.
///
/// Nobody waits for these commands: the lock is held before and after them, not meanwhile. A
/// reading that somebody else publishes in between stays, and is what comes back for that pool.
pub fn observe<F>(
    targets: &[PoolTarget],
    state_dir: &Path,
    serves: F,
    timeout_override: Option<u64>,
) -> Result<ObservationSnapshot>
where
    F: Fn(&PoolTarget, &CachedPool, u64) -> bool,
{
    let (to_ask, seqs) = {
        let lock = StateLock::acquire(state_dir)?;
        let cache = lock.load_cache()?;
        let now = now_secs();
        let is_known = |t: &&PoolTarget| {
            cache.entries.get(&t.pool).is_some_and(|kept| {
                let void = is_void(kept) && t.observer.kind != ObserverKind::None;
                !void && serves(t, kept, now)
            })
        };
        let to_ask: Vec<&PoolTarget> = targets.iter().filter(|t| !is_known(t)).collect();
        if to_ask.is_empty() {
            return Ok(materialize_snapshot(targets, &cache));
        }
        let seqs: Vec<u64> = to_ask.iter().map(|t| cache.pool_seq(&t.pool)).collect();
        (to_ask, seqs)
    };

    let (read, said) = fetch_targets(&to_ask, timeout_override);

    let lock = StateLock::acquire(state_dir)?;
    let mut cache = lock.load_cache()?;
    cache.schema_version = CACHE_SCHEMA_VERSION;
    let mut taken = HashSet::new();
    for ((pool, entry), seq) in read.into_iter().zip(seqs) {
        let read = entry.source != ObserverKind::None;
        if cache.publish_entry_if_seq(pool.clone(), seq, entry) && read {
            taken.insert(pool);
        }
    }
    lock.save_cache(&cache)?;
    // Always return values read directly from the cache under the lock AFTER the write.
    let mut snapshot = materialize_snapshot(targets, &cache);
    snapshot.said = said;
    // The cache forgets a reading with the next one, and how fast a plan is used up shows only in
    // many of them.
    for reading in snapshot.pools.iter().filter(|p| taken.contains(&p.pool)) {
        caih::append_record(&history_path(state_dir), &serde_json::to_string(reading)?)?;
    }
    Ok(snapshot)
}

/// Whether `entry` is the marker of [`CacheFile::mark_unknown`].
fn is_void(entry: &CachedPool) -> bool {
    entry.status == ObservationStatus::Error
        && entry.error == Some(ErrorInfo::new(ErrorKind::ObserverRefreshFailed))
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum FetchKey {
    Command(Vec<String>),
    CodexbarProvider(String),
    Ccusage,
    OpencodeStats,
}

fn fetch_key(t: &PoolTarget) -> Option<(FetchKey, Vec<String>, u64)> {
    let secs = t.observer.timeout_secs.max(1);
    match t.observer.kind {
        ObserverKind::None => None,
        ObserverKind::AgyUsage | ObserverKind::Command => {
            let argv = if t.observer.argv.is_empty() {
                if t.observer.kind == ObserverKind::AgyUsage {
                    vec!["agy".into(), "usage".into()]
                } else {
                    return None;
                }
            } else {
                t.observer.argv.clone()
            };
            Some((FetchKey::Command(argv.clone()), argv, secs))
        }
        ObserverKind::Codexbar => {
            let provider = t.observer.provider.clone()?;
            let bin = codexbar::find_binary()?;
            let argv = vec![
                bin.to_string_lossy().into_owned(),
                "usage".into(),
                "--format".into(),
                "json".into(),
                "--provider".into(),
                provider.clone(),
            ];
            Some((FetchKey::CodexbarProvider(provider), argv, secs))
        }
        ObserverKind::Ccusage => {
            let argv = if command_exists_on_path("ccusage") {
                vec![
                    "ccusage".into(),
                    "blocks".into(),
                    "--active".into(),
                    "--json".into(),
                ]
            } else {
                vec![
                    "nix".into(),
                    "shell".into(),
                    "nixpkgs#ccusage".into(),
                    "-c".into(),
                    "ccusage".into(),
                    "blocks".into(),
                    "--active".into(),
                    "--json".into(),
                ]
            };
            Some((FetchKey::Ccusage, argv, secs))
        }
        ObserverKind::OpencodeStats => {
            let argv = vec![
                "opencode".into(),
                "stats".into(),
                "--days".into(),
                "7".into(),
                "--models".into(),
                "--json".into(),
            ];
            Some((FetchKey::OpencodeStats, argv, secs))
        }
    }
}

fn command_exists_on_path(name: &str) -> bool {
    let Some(path) = std::env::var_os("PATH") else {
        return false;
    };
    std::env::split_paths(&path).any(|dir| dir.is_absolute() && dir.join(name).is_file())
}

struct FetchOutcome {
    /// When the command was started. It takes up to 23 seconds, and nobody can tell when within
    /// them the provider counted.
    asked_at: u64,
    result: std::result::Result<Outcome, ErrorInfo>,
}

impl FetchOutcome {
    /// Whether the command ended by itself and said that it failed.
    fn failed(&self) -> bool {
        let ended = self.result.as_ref();
        ended.is_ok_and(|out| !out.timed_out && out.code != Some(0))
    }

    /// The last line a command that failed wrote about it.
    fn last_words(&self) -> Option<&str> {
        let out = self.result.as_ref().ok().filter(|_| self.failed())?;
        let mut lines = out.stderr.lines().rev().map(str::trim);
        lines.find(|line| !line.is_empty())
    }
}

/// The reading of each pool, and what was said where one failed (see [`ObservationSnapshot::said`]).
fn fetch_targets(
    targets: &[&PoolTarget],
    timeout_override: Option<u64>,
) -> (Vec<(String, CachedPool)>, BTreeMap<String, String>) {
    let mut unique: Vec<(FetchKey, Vec<String>, u64)> = Vec::new();
    for t in targets {
        if let Some((key, argv, default_secs)) = fetch_key(t)
            && !unique.iter().any(|(k, _, _)| k == &key)
        {
            unique.push((key, argv, timeout_override.unwrap_or(default_secs)));
        }
    }

    let raw_results: HashMap<FetchKey, FetchOutcome> = std::thread::scope(|scope| {
        let handles: Vec<_> = unique
            .into_iter()
            .map(|(key, argv, secs)| {
                scope.spawn(move || {
                    let ask = || {
                        let asked_at = now_secs();
                        let result = proc::run(&Spec {
                            argv: &argv,
                            cwd: None,
                            timeout: Duration::from_secs(secs),
                            env: &[],
                            env_unset: &[],
                            stdin_file: None,
                        })
                        .map_err(|_| ErrorInfo::new(ErrorKind::StartFailed));
                        FetchOutcome { asked_at, result }
                    };
                    let mut answer = ask();
                    // `agy usage` ends at the first connection that breaks and does not try again
                    // itself. Without this second try one short interruption leaves the plan
                    // unknown, and every order that needs it is refused. A command that ran out
                    // of its time is not asked again: it has hung for minutes already.
                    if answer.failed() {
                        answer = ask();
                    }
                    (key, answer)
                })
            })
            .collect();
        handles.into_iter().filter_map(|h| h.join().ok()).collect()
    });

    let fallback_now = now_secs();
    let read = targets
        .iter()
        .map(|t| interpret_target(t, &raw_results, fallback_now))
        .collect();
    let said = targets.iter().filter_map(|t| {
        let (key, _, _) = fetch_key(t)?;
        let words = raw_results.get(&key)?.last_words()?;
        Some((t.pool.clone(), words.to_owned()))
    });
    (read, said.collect())
}

fn base_cached(t: &PoolTarget, observed_epoch: u64) -> CachedPool {
    CachedPool {
        seq: 0,
        observed_epoch,
        source: t.observer.kind,
        status: ObservationStatus::NoMeter,
        windows: Vec::new(),
        error: None,
    }
}

/// Convert internal parsed windows into public `WindowReading`s using ONLY our own pool id as the
/// label and strictly canonical RFC 3339 UTC strings for `resets_at`.
fn materialize_windows(pool_id: &str, parsed: &[ParsedWindow]) -> Vec<WindowReading> {
    parsed
        .iter()
        .enumerate()
        .map(|(idx, w)| WindowReading {
            label: format!("{pool_id}#{}", idx + 1),
            meter: w.meter,
            left: w.left,
            resets_at: w.resets_at_epoch.map(time::format_rfc3339),
        })
        .collect()
}

fn binding_window(windows: &[WindowReading]) -> (Option<f64>, Option<String>) {
    let mut best: Option<&WindowReading> = None;
    for w in windows {
        let Some(left) = w.left else { continue };
        match best.and_then(|b| b.left) {
            None => best = Some(w),
            Some(prev) if left < prev => best = Some(w),
            _ => {}
        }
    }
    match best {
        Some(w) => (w.left, w.resets_at.clone()),
        None => (None, windows.iter().find_map(|w| w.resets_at.clone())),
    }
}

fn interpret_target(
    t: &PoolTarget,
    raw: &HashMap<FetchKey, FetchOutcome>,
    fallback_now: u64,
) -> (String, CachedPool) {
    if t.observer.kind == ObserverKind::None {
        return (t.pool.clone(), base_cached(t, fallback_now));
    }

    if t.observer.kind == ObserverKind::Codexbar && codexbar::find_binary().is_none() {
        let mut entry = base_cached(t, fallback_now);
        entry.status = ObservationStatus::Error;
        entry.error = Some(ErrorInfo::new(ErrorKind::ObserverMissingBinary));
        return (t.pool.clone(), entry);
    }

    let Some((key, _, _)) = fetch_key(t) else {
        let mut entry = base_cached(t, fallback_now);
        entry.status = ObservationStatus::Error;
        entry.error = Some(ErrorInfo::new(ErrorKind::ObserverMisconfigured));
        return (t.pool.clone(), entry);
    };

    let Some(outcome) = raw.get(&key) else {
        let mut entry = base_cached(t, fallback_now);
        entry.status = ObservationStatus::Error;
        entry.error = Some(ErrorInfo::new(ErrorKind::ObserverTaskFailed));
        return (t.pool.clone(), entry);
    };

    let mut entry = base_cached(t, outcome.asked_at);

    let out = match &outcome.result {
        Ok(o) => o,
        Err(e) => {
            entry.status = ObservationStatus::Error;
            entry.error = Some(*e);
            return (t.pool.clone(), entry);
        }
    };
    if out.timed_out {
        entry.status = ObservationStatus::Error;
        entry.error = Some(ErrorInfo::new(ErrorKind::TimedOut));
        return (t.pool.clone(), entry);
    }
    if out.code != Some(0) {
        entry.status = ObservationStatus::Error;
        entry.error = Some(classify_exit(out.code, &out.stderr));
        return (t.pool.clone(), entry);
    }

    match t.observer.kind {
        ObserverKind::None => {}
        ObserverKind::AgyUsage | ObserverKind::Command => {
            let parsed = agy::parse_agy_usage(&out.stdout);
            if parsed.is_empty() {
                entry.status = ObservationStatus::Error;
                entry.error = Some(ErrorInfo::unparsable(out.stdout.len()));
                return (t.pool.clone(), entry);
            }
            let filtered: Vec<ParsedWindow> = match t.observer.group.as_deref() {
                Some(g) if !g.is_empty() => parsed
                    .into_iter()
                    .filter(|(grp, _)| grp.eq_ignore_ascii_case(g))
                    .map(|(_, w)| w)
                    .collect(),
                _ => parsed.into_iter().map(|(_, w)| w).collect(),
            };
            if filtered.is_empty() {
                entry.status = ObservationStatus::Error;
                entry.error = Some(ErrorInfo::new(ErrorKind::ObserverGroupMissing));
                return (t.pool.clone(), entry);
            }
            entry.windows = filtered;
            entry.status = ObservationStatus::Ok;
        }
        ObserverKind::Codexbar => {
            let want = t.observer.provider.as_deref().unwrap_or("");
            match codexbar::parse_usage_json(&out.stdout) {
                Ok(list) => {
                    let Some(p) = list
                        .into_iter()
                        .find(|p| p.provider.eq_ignore_ascii_case(want))
                    else {
                        entry.status = ObservationStatus::Error;
                        entry.error = Some(ErrorInfo::new(ErrorKind::ObserverProviderMissing));
                        return (t.pool.clone(), entry);
                    };
                    if let Some(err) = p.error {
                        entry.status = ObservationStatus::Error;
                        entry.error = Some(err);
                        return (t.pool.clone(), entry);
                    }
                    // A percentage off the scale says nothing about what is left. Refuse the
                    // whole reading: dropping one window could leave a better looking one.
                    if p.windows
                        .iter()
                        .any(|w| w.left.is_some_and(|l| !(0.0..=100.0).contains(&l)))
                    {
                        entry.status = ObservationStatus::Error;
                        entry.error = Some(ErrorInfo::unparsable(out.stdout.len()));
                        return (t.pool.clone(), entry);
                    }
                    if p.windows.is_empty() {
                        entry.status = ObservationStatus::NoMeter;
                        return (t.pool.clone(), entry);
                    }
                    if let Some(provider_ep) = p.updated_at_epoch {
                        entry.observed_epoch = provider_ep.min(outcome.asked_at);
                    }
                    // A reset time alone is no meter.
                    entry.status = if binding_left(&p.windows).is_some() {
                        ObservationStatus::Ok
                    } else {
                        ObservationStatus::NoMeter
                    };
                    entry.windows = p.windows;
                }
                Err(e) => {
                    entry.status = ObservationStatus::Error;
                    entry.error = Some(e);
                }
            }
        }
        ObserverKind::Ccusage => match local_stats::parse_ccusage_active_block(&out.stdout) {
            Ok(Some(w)) => {
                entry.windows = vec![w];
                entry.status = ObservationStatus::ActivityOnly;
            }
            Ok(None) => {
                entry.status = ObservationStatus::ActivityOnly;
            }
            Err(e) => {
                entry.status = ObservationStatus::Error;
                entry.error = Some(e);
            }
        },
        ObserverKind::OpencodeStats => match local_stats::parse_opencode_stats(&out.stdout) {
            Ok(_) => {
                entry.status = ObservationStatus::NoMeter;
            }
            Err(e) => {
                entry.status = ObservationStatus::Error;
                entry.error = Some(e);
            }
        },
    }
    (t.pool.clone(), entry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};
    use std::thread;

    fn target(pool: &str, group: &str, cmd: &str) -> PoolTarget {
        PoolTarget {
            account: "acc".into(),
            vendor: "v".into(),
            pool: pool.into(),
            unit: "percent".into(),
            capacity: 100.0,
            protected_reserve: 10.0,
            max_age_secs: DEFAULT_MAX_AGE_SECS,
            observer: ObserverConfig {
                kind: ObserverKind::AgyUsage,
                provider: None,
                group: Some(group.into()),
                argv: vec!["sh".into(), "-c".into(), cmd.into()],
                timeout_secs: 10,
            },
        }
    }

    #[test]
    fn a_cache_with_a_newer_error_kind_is_still_read() {
        let pool = |kind| CachedPool {
            seq: 1,
            observed_epoch: 1,
            source: ObserverKind::Command,
            status: ObservationStatus::Error,
            windows: Vec::new(),
            error: Some(ErrorInfo::new(kind)),
        };
        let mut cache = CacheFile::empty();
        cache.entries.insert("a".into(), pool(ErrorKind::TimedOut));
        cache.entries.insert("b".into(), pool(ErrorKind::AuthError));
        cache.mark_offer_exhausted("o".into(), 2, 1, ErrorKind::RateLimit);
        let text = serde_json::to_string(&cache)
            .unwrap()
            .replace("timed_out", "unsupported")
            .replace("auth_error", "some_later_kind")
            .replace("rate_limit", "another_later_kind");

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("observe-cache.json");
        std::fs::write(&path, text).unwrap();
        let read = parse_cache_file(&path).unwrap();
        let kind = |key: &str| read.entries[key].error.map(|e| e.kind);
        assert_eq!(kind("a"), Some(ErrorKind::Unsupported));
        assert!(
            matches!(kind("b"), Some(ErrorKind::Other(name)) if name.as_str() == "some_later_kind")
        );
        assert!(
            matches!(read.exhausted_offers["o"].reason, ErrorKind::Other(name) if name.as_str() == "another_later_kind")
        );
    }

    #[test]
    fn deduplicates_shared_command_and_uses_own_labels() {
        let dir = tempfile::tempdir().unwrap();
        let counter = dir.path().join("calls");
        let cmd = format!(
            "echo 1 >> {}; printf 'Gemini Models\\talice@example.com secret\\t80%%\\t2026-12-27T00:00:00Z\\nGemini Models\\tBasic dXNlcjpwYXNz\\t40%%\\t2026-12-20T22:00:00Z\\nClaude and GPT models\\tWeekly\\t100%%\\tinvalid-reset\\n'",
            counter.display()
        );
        let targets = vec![
            target("acc/gemini", "Gemini Models", &cmd),
            target("acc/claude", "Claude and GPT models", &cmd),
        ];
        let snap1 = observe_all(&targets, dir.path(), 0, None).unwrap();
        assert_eq!(snap1.schema_version, 1);
        assert_eq!(snap1.pools.len(), 2);
        assert_eq!(snap1.pools[0].left, Some(40.0));
        assert_eq!(snap1.pools[0].windows[0].label, "acc/gemini#1");
        assert_eq!(snap1.pools[0].windows[1].label, "acc/gemini#2");
        assert_eq!(
            snap1.pools[0].resets_at.as_deref(),
            Some("2026-12-20T22:00:00Z")
        );
        assert_eq!(snap1.pools[1].left, Some(100.0));
        assert_eq!(snap1.pools[1].windows[0].label, "acc/claude#1");
        assert_eq!(snap1.pools[1].resets_at, None);

        let dumped = serde_json::to_string(&snap1).unwrap();
        assert!(!dumped.contains("alice@example.com"));
        assert!(!dumped.contains("dXNlcjpwYXNz"));
        assert!(!dumped.contains("invalid-reset"));

        assert_eq!(
            std::fs::read_to_string(&counter).unwrap().lines().count(),
            1
        );

        let snap2 = observe_all(&targets, dir.path(), 3600, None).unwrap();
        assert_eq!(snap2.pools[0].left, Some(40.0));
        assert_eq!(
            std::fs::read_to_string(&counter).unwrap().lines().count(),
            1
        );
    }

    #[test]
    fn none_observer_reports_no_meter() {
        let dir = tempfile::tempdir().unwrap();
        let t = PoolTarget {
            account: "free".into(),
            vendor: "v".into(),
            pool: "free/pool".into(),
            unit: "percent".into(),
            capacity: 100.0,
            protected_reserve: 0.0,
            max_age_secs: DEFAULT_MAX_AGE_SECS,
            observer: ObserverConfig {
                kind: ObserverKind::None,
                provider: None,
                group: None,
                argv: vec![],
                timeout_secs: 10,
            },
        };
        let snap = observe_all(&[t], dir.path(), 0, None).unwrap();
        assert_eq!(snap.pools[0].status, ObservationStatus::NoMeter);
        assert_eq!(snap.pools[0].source, "none");
        assert_eq!(snap.pools[0].left, None);
    }

    #[test]
    fn concurrent_cache_refreshes_do_not_overwrite_each_other() {
        // Finding 6 regression: two concurrent refreshes on distinct pools must both survive in
        // observe-cache.json via locked read-modify-write.
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        let barrier = Arc::new(Barrier::new(2));

        let s1 = state.clone();
        let b1 = Arc::clone(&barrier);
        let h1 = thread::spawn(move || {
            let t1 = target(
                "acc/p1",
                "G1",
                "sleep 0.25; printf 'G1\\tW\\t55%%\\t2026-12-27T00:00:00Z\\n'",
            );
            b1.wait();
            observe_all(&[t1], &s1, 0, None).unwrap();
        });

        let s2 = state.clone();
        let b2 = Arc::clone(&barrier);
        let h2 = thread::spawn(move || {
            let t2 = target(
                "acc/p2",
                "G2",
                "sleep 0.05; printf 'G2\\tW\\t88%%\\t2026-12-27T00:00:00Z\\n'",
            );
            b2.wait();
            observe_all(&[t2], &s2, 0, None).unwrap();
        });

        h1.join().unwrap();
        h2.join().unwrap();

        let p1 = read_cached_pool(&state, "acc/p1", now_secs())
            .unwrap()
            .expect("acc/p1 must survive");
        let p2 = read_cached_pool(&state, "acc/p2", now_secs())
            .unwrap()
            .expect("acc/p2 must survive");
        assert_eq!(p1.left, Some(55.0));
        assert_eq!(p2.left, Some(88.0));
    }

    #[test]
    fn failed_cache_save_returns_error() {
        // Finding 6 regression: passing a file where state_dir must be a directory fails save and
        // must propagate an error instead of returning Ok.
        let dir = tempfile::tempdir().unwrap();
        let not_a_dir = dir.path().join("blocker");
        std::fs::write(&not_a_dir, "file").unwrap();
        let t = target("acc/p1", "G1", "printf 'G1\\tW\\t50%%\\t\\n'");
        let res = observe_all(&[t], &not_a_dir, 0, None);
        assert!(res.is_err(), "expected cache save error, got {res:?}");
    }

    #[test]
    fn a_reading_that_was_taken_is_kept_and_one_from_the_cache_is_not_kept_again() {
        let dir = tempfile::tempdir().unwrap();
        let t = target("acc/p", "G", "printf 'G\\tW\\t80%%\\t\\n'");
        for max_age_secs in [0, 3600, 0] {
            observe_all(std::slice::from_ref(&t), dir.path(), max_age_secs, None).unwrap();
        }
        let kept = std::fs::read_to_string(history_path(dir.path())).unwrap();
        let kept: Vec<PoolObservation> = kept
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(kept.len(), 2, "{kept:?}");
        assert!(
            kept.iter()
                .all(|r| r.pool == "acc/p" && r.left == Some(80.0))
        );
    }

    #[test]
    fn a_plan_is_asked_once_more_after_an_error_and_never_a_third_time() {
        let dir = tempfile::tempdir().unwrap();
        // One line per question.
        let asked = dir.path().join("asked");
        let read = |then: &str, secs: u64| {
            let _ = std::fs::remove_file(&asked);
            let command = format!("echo >> {}; {then}", asked.display());
            let mut plan = target("acc/a", "GA", &command);
            plan.observer.timeout_secs = secs;
            let seen = observe_all(&[plan], &dir.path().join("state"), 0, None).unwrap();
            let kind = seen.pools[0].error.map(|e| e.kind);
            let times = std::fs::read(&asked).unwrap().len();
            (seen.pools[0].left, kind, times)
        };
        let answer = "printf 'GA\\tW\\t50%%\\t2026-12-27T00:00:00Z\\n'";
        let breaks_once = format!(
            "[ $(wc -l < {}) -gt 1 ] || exit 1; {answer}",
            asked.display()
        );

        assert_eq!(read(answer, 60), (Some(50.0), None, 1));
        assert_eq!(read(&breaks_once, 60), (Some(50.0), None, 2));
        assert_eq!(read("exit 1", 60), (None, Some(ErrorKind::NonZeroExit), 2));
        assert_eq!(read("sleep 60", 1), (None, Some(ErrorKind::TimedOut), 1));
    }

    #[test]
    fn what_a_failed_command_says_is_told_and_goes_into_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let plans = [
            target(
                "acc/a",
                "GA",
                "echo first >&2; echo 'log in as Ada' >&2; echo >&2; exit 1",
            ),
            target(
                "acc/b",
                "GB",
                "echo careful >&2; printf 'GB\\tW\\t50%%\\t\\n'",
            ),
        ];
        let seen = observe_all(&plans, dir.path(), 0, None).unwrap();
        // One that answered has nothing to explain.
        let said = BTreeMap::from([("acc/a".to_owned(), "log in as Ada".to_owned())]);
        assert_eq!(seen.said, said);
        assert!(!serde_json::to_string(&seen).unwrap().contains("Ada"));
        for file in std::fs::read_dir(dir.path()).unwrap() {
            let kept = std::fs::read_to_string(file.unwrap().path()).unwrap();
            assert!(!kept.contains("Ada"), "{kept}");
        }
    }

    #[test]
    fn a_reading_is_as_old_as_the_question() {
        // What was used up while the plan answered may be missing in it.
        let dir = tempfile::tempdir().unwrap();
        let t = target(
            "acc/slow",
            "G",
            "sleep 1; printf 'G\\tW\\t90%%\\t2026-12-27T00:00:00Z\\n'",
        );
        let snap = observe_all(&[t], dir.path(), 0, None).unwrap();
        let gen_ep = time::parse_rfc3339(&snap.generated_at).unwrap();
        let obs_ep = time::parse_rfc3339(&snap.pools[0].observed_at).unwrap();
        assert_eq!(snap.pools[0].age_secs, gen_ep - obs_ep);
        assert!(snap.pools[0].age_secs >= 1, "{:?}", snap.pools[0]);
    }

    #[test]
    fn the_caller_says_whether_a_kept_reading_serves_and_a_void_one_never_does() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        let says = |left: u8| target("acc/p", "G", &format!("printf 'G\\tW\\t{left}%%\\t\\n'"));
        let look = |left, serves: bool| {
            let seen = observe(&[says(left)], state, |_, _, _| serves, None).unwrap();
            seen.pools[0].left
        };
        assert_eq!(look(80, true), Some(80.0), "nothing was kept yet");
        assert_eq!(look(70, true), Some(80.0));
        assert_eq!(look(60, false), Some(60.0));

        let lock = StateLock::acquire(state).unwrap();
        let mut cache = lock.load_cache().unwrap();
        cache.mark_unknown("acc/p", now_secs());
        lock.save_cache(&cache).unwrap();
        drop(lock);
        assert_eq!(look(50, true), Some(50.0));
    }

    #[test]
    fn older_cache_version_is_discarded_and_readout_derives_labels_and_resets() {
        // Finding 2 regression: a v1 cache (including legacy noncanonical labels, unparsed resets,
        // or string errors) must be discarded on load, never migrated; cache v2 stores only
        // structured timestamps/numbers/enums and derives labels & resets at read-out.
        let dir = tempfile::tempdir().unwrap();
        let now = now_secs();
        let now_ts = time::format_rfc3339(now);
        let legacy_v1 = serde_json::json!({
            "schema_version": 1,
            "entries": {
                "acc/p1": {
                    "observed_epoch": now,
                    "obs": {
                        "account": "acc", "vendor": "v", "pool": "acc/p1",
                        "unit": "percent", "capacity": 100.0, "protected_reserve": 10.0,
                        "left": 99.0, "resets_at": "invalid-reset-secret",
                        "observed_at": now_ts, "age_secs": 0,
                        "source": "agy-usage", "status": "ok",
                        "windows": [
                            {"label": "Weekly alice@example.com", "left": 99.0, "resets_at": "invalid-reset-secret"}
                        ]
                    }
                },
                "acc/legacy_err": {
                    "observed_epoch": now,
                    "obs": {
                        "account": "acc", "vendor": "v", "pool": "acc/legacy_err",
                        "unit": "percent", "capacity": 100.0, "protected_reserve": 10.0,
                        "left": null, "resets_at": null,
                        "observed_at": now_ts, "age_secs": 0,
                        "source": "codexbar", "status": "error",
                        "windows": [],
                        "error": "legacy free-text secret error"
                    }
                }
            }
        });
        std::fs::write(
            dir.path().join("observe-cache.json"),
            serde_json::to_string_pretty(&legacy_v1).unwrap(),
        )
        .unwrap();

        // Older v1 cache must be discarded cleanly on load (not error on legacy string error, and
        // not return stale/noncanonical v1 entries).
        assert!(
            read_cached_pool(dir.path(), "acc/p1", now)
                .unwrap()
                .is_none()
        );

        let t1 = target(
            "acc/p1",
            "G1",
            "printf 'G1\\tToolLabelSecret\\t60%%\\t2026-12-27T00:00:00Z\\n'",
        );
        let snap1 = observe_all(std::slice::from_ref(&t1), dir.path(), 3600, None).unwrap();
        let dumped1 = serde_json::to_string(&snap1).unwrap();
        assert!(!dumped1.contains("alice@example.com"), "{dumped1}");
        assert!(!dumped1.contains("invalid-reset-secret"), "{dumped1}");
        assert!(!dumped1.contains("ToolLabelSecret"), "{dumped1}");
        assert_eq!(snap1.pools[0].left, Some(60.0));
        assert_eq!(snap1.pools[0].windows[0].label, "acc/p1#1");
        assert_eq!(
            snap1.pools[0].resets_at.as_deref(),
            Some("2026-12-27T00:00:00Z")
        );

        // Cache file on disk must be v2 and store no observer text labels or reset strings.
        let disk_raw = std::fs::read_to_string(dir.path().join("observe-cache.json")).unwrap();
        let disk_val: serde_json::Value = serde_json::from_str(&disk_raw).unwrap();
        assert_eq!(disk_val["schema_version"], 2);
        assert!(!disk_raw.contains("ToolLabelSecret"), "{disk_raw}");
        assert!(!disk_raw.contains("\"label\""), "{disk_raw}");
        assert!(!disk_raw.contains("2026-12-27T00:00:00Z"), "{disk_raw}");

        // Subsequent cache-hit read-out must derive label and canonical RFC 3339 reset from id + epoch.
        let snap2 = observe_all(&[t1], dir.path(), 3600, None).unwrap();
        assert_eq!(snap2.pools[0].left, Some(60.0));
        assert_eq!(snap2.pools[0].windows[0].label, "acc/p1#1");
        assert_eq!(
            snap2.pools[0].resets_at.as_deref(),
            Some("2026-12-27T00:00:00Z")
        );
    }

    #[test]
    fn same_second_concurrent_update_of_cached_pool_is_reflected_in_snapshot() {
        // Finding 6 regression: when a cached pool `acc/b` is concurrently updated with the EXACT
        // SAME `observed_epoch` while another worker refreshes `acc/a`, the returned snapshot must
        // read from the cache under `state.lock` after the write and return the updated `acc/b`
        // balance — never retaining the pre-fetch balance due to timestamp comparison.
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        let started = dir.path().join("fetch_a_started");
        let release = dir.path().join("fetch_a_release");
        let fixed_ep = now_secs();

        {
            let lock = StateLock::acquire(&state).unwrap();
            let mut cache = lock.load_cache().unwrap();
            let seq = cache.publish_entry(
                "acc/b".to_owned(),
                CachedPool {
                    seq: 0,
                    observed_epoch: fixed_ep,
                    source: ObserverKind::AgyUsage,
                    status: ObservationStatus::Ok,
                    windows: vec![ParsedWindow {
                        meter: None,
                        left: Some(80.0),
                        resets_at_epoch: None,
                    }],
                    error: None,
                },
            );
            assert_eq!(seq, 1);
            lock.save_cache(&cache).unwrap();
        }

        let state_bg = state.clone();
        let started_bg = started.clone();
        let release_bg = release.clone();
        let worker = thread::spawn(move || {
            let t_a = target(
                "acc/a",
                "GA",
                &format!(
                    ": > {}; while [ ! -f {} ]; do sleep 0.02; done; printf 'GA\\tW\\t50%%\\t2026-12-27T00:00:00Z\\n'",
                    started_bg.display(),
                    release_bg.display(),
                ),
            );
            let t_b = target("acc/b", "GB", "exit 99"); // cached, must not be fetched
            let only_a = |t: &PoolTarget, _: &CachedPool, _| t.pool != "acc/a";
            observe(&[t_a, t_b], &state_bg, only_a, None).unwrap()
        });

        // Wait until worker finished its initial cache read and started fetching `acc/a`.
        let wait_deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !started.exists() && std::time::Instant::now() < wait_deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(started.exists(), "worker did not start fetching acc/a");

        // Concurrently update `acc/b` with the EXACT SAME `observed_epoch` (`fixed_ep`) and a new
        // balance (40.0). Under per-pool seq ordering, `acc/b` moves from seq 1 to seq 2.
        {
            let lock = StateLock::acquire(&state).unwrap();
            let mut cache = lock.load_cache().unwrap();
            let seq = cache.publish_entry(
                "acc/b".to_owned(),
                CachedPool {
                    seq: 0,
                    observed_epoch: fixed_ep,
                    source: ObserverKind::AgyUsage,
                    status: ObservationStatus::Ok,
                    windows: vec![ParsedWindow {
                        meter: None,
                        left: Some(40.0),
                        resets_at_epoch: None,
                    }],
                    error: None,
                },
            );
            assert_eq!(seq, 2);
            lock.save_cache(&cache).unwrap();
        }
        std::fs::write(&release, "go").unwrap();

        let snap = worker.join().unwrap();
        let by_pool: HashMap<&str, &PoolObservation> =
            snap.pools.iter().map(|p| (p.pool.as_str(), p)).collect();
        assert_eq!(by_pool["acc/a"].left, Some(50.0));
        assert_eq!(
            by_pool["acc/b"].left,
            Some(40.0),
            "snapshot must reflect same-second concurrent update (40.0), not obsolete cached balance (80.0)"
        );

        let lock = StateLock::acquire(&state).unwrap();
        let cache = lock.load_cache().unwrap();
        assert_eq!(cache.pool_seq("acc/a"), 1);
        assert_eq!(cache.pool_seq("acc/b"), 2);
    }

    #[test]
    fn per_pool_seq_orders_publishes_without_comparing_timestamps() {
        // Finding 6 / Point 2 regression:
        // 1. A slow concurrent observe starting at seq=1 must not overwrite a concurrent publish
        //    that bumped seq to 2 (even with an earlier timestamp), and must return seq=2's value
        //    read under `state.lock`.
        // 2. A subsequent sequential publish advances seq to 3 regardless of timestamp.
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().to_path_buf();
        let started = dir.path().join("slow_started");
        let release = dir.path().join("slow_release");
        let base_ep = now_secs();

        {
            let lock = StateLock::acquire(&state).unwrap();
            let mut cache = lock.load_cache().unwrap();
            assert_eq!(
                cache.publish_entry(
                    "acc/p".to_owned(),
                    CachedPool {
                        seq: 0,
                        observed_epoch: base_ep,
                        source: ObserverKind::AgyUsage,
                        status: ObservationStatus::Ok,
                        windows: vec![ParsedWindow {
                            meter: None,
                            left: Some(80.0),
                            resets_at_epoch: None,
                        }],
                        error: None,
                    },
                ),
                1
            );
            lock.save_cache(&cache).unwrap();
        }

        let state_bg = state.clone();
        let started_bg = started.clone();
        let release_bg = release.clone();
        let slow = thread::spawn(move || {
            let t = target(
                "acc/p",
                "G",
                &format!(
                    ": > {}; while [ ! -f {} ]; do sleep 0.02; done; printf 'G\\tW\\t80%%\\t\\n'",
                    started_bg.display(),
                    release_bg.display(),
                ),
            );
            observe_all(&[t], &state_bg, 0, None).unwrap()
        });

        let wait_deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !started.exists() && std::time::Instant::now() < wait_deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(started.exists());

        // Publish a newer sequence (seq=2) with an earlier timestamp (`base_ep - 60`).
        {
            let lock = StateLock::acquire(&state).unwrap();
            let mut cache = lock.load_cache().unwrap();
            assert_eq!(
                cache.publish_entry(
                    "acc/p".to_owned(),
                    CachedPool {
                        seq: 0,
                        observed_epoch: base_ep.saturating_sub(60),
                        source: ObserverKind::AgyUsage,
                        status: ObservationStatus::Ok,
                        windows: vec![ParsedWindow {
                            meter: None,
                            left: Some(30.0),
                            resets_at_epoch: None,
                        }],
                        error: None,
                    },
                ),
                2
            );
            lock.save_cache(&cache).unwrap();
        }
        std::fs::write(&release, "go").unwrap();

        let slow_snap = slow.join().unwrap();
        assert_eq!(
            slow_snap.pools[0].left,
            Some(30.0),
            "slow concurrent observe must return seq=2's value (30.0), never clobbering it with 80.0"
        );

        let t_next = target("acc/p", "G", "printf 'G\\tW\\t25%%\\t\\n'");
        let next_snap = observe_all(&[t_next], &state, 0, None).unwrap();
        assert_eq!(next_snap.pools[0].left, Some(25.0));
        let lock = StateLock::acquire(&state).unwrap();
        assert_eq!(lock.load_cache().unwrap().pool_seq("acc/p"), 3);
    }

    #[test]
    fn agy_usage_meters_survive_cache_v2_roundtrip_without_free_text() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = "printf 'Gemini Models\\tWeekly Limit Remaining\\t93%%\\t2026-12-27T17:45:41Z\\nGemini Models\\tFive Hour Limit Remaining\\t79%%\\t2026-12-21T06:08:33Z\\nClaude and GPT models\\tWeekly Limit Remaining\\t42%%\\t2026-12-27T17:40:10Z\\nClaude and GPT models\\tFive Hour Limit Remaining\\t5%%\\t2026-12-21T06:32:49Z\\n'";
        let targets = vec![
            target("google-main/gemini-models", "Gemini Models", cmd),
            target("google-main/claude-and-gpt", "Claude and GPT models", cmd),
        ];
        let snap1 = observe_all(&targets, dir.path(), 0, None).unwrap();
        assert_eq!(snap1.pools[0].windows.len(), 2);
        assert_eq!(snap1.pools[0].windows[0].meter, Some(MeterKind::Week));
        assert_eq!(snap1.pools[0].windows[0].left, Some(93.0));
        assert_eq!(snap1.pools[0].windows[1].meter, Some(MeterKind::FiveHour));
        assert_eq!(snap1.pools[0].windows[1].left, Some(79.0));
        assert_eq!(snap1.pools[1].windows[0].meter, Some(MeterKind::Week));
        assert_eq!(snap1.pools[1].windows[0].left, Some(42.0));
        assert_eq!(snap1.pools[1].windows[1].meter, Some(MeterKind::FiveHour));
        assert_eq!(snap1.pools[1].windows[1].left, Some(5.0));

        let disk = std::fs::read_to_string(cache_path(dir.path())).unwrap();
        assert!(!disk.contains("Weekly Limit Remaining"), "{disk}");
        assert!(!disk.contains("Five Hour Limit Remaining"), "{disk}");
        assert!(disk.contains("\"week\""), "{disk}");
        assert!(disk.contains("\"five-hour\""), "{disk}");

        // Cache hit preserves structured meters.
        let snap2 = observe_all(&targets, dir.path(), 3600, None).unwrap();
        assert_eq!(snap2.pools[0].windows[0].meter, Some(MeterKind::Week));
        assert_eq!(snap2.pools[0].windows[1].meter, Some(MeterKind::FiveHour));
        assert_eq!(snap2.pools[1].windows[0].meter, Some(MeterKind::Week));
        assert_eq!(snap2.pools[1].windows[1].meter, Some(MeterKind::FiveHour));
    }

    #[cfg(unix)]
    #[test]
    fn a_state_directory_that_cannot_be_looked_at_is_not_a_missing_one() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let outer = dir.path().join("outer");
        let state = outer.join("state");
        assert!(StateLock::acquire_if_dir_exists(&state).unwrap().is_none());
        std::fs::create_dir_all(&state).unwrap();
        std::fs::set_permissions(&outer, std::fs::Permissions::from_mode(0o000)).unwrap();
        let looked = StateLock::acquire_if_dir_exists(&state).map(|l| l.is_some());
        // Root looks into a locked folder all the same.
        let root = std::fs::read_dir(&outer).is_ok();
        std::fs::set_permissions(&outer, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(root || looked.is_err(), "{looked:?}");
    }
}
