//! `caio`: one reading of what is left on every account's quota pool, cached with its age.
//!
//! No background timer: readings are taken on demand (`observe_all`) and refreshed after runs.
//! Distinct observer commands run once in parallel. Both `observe-cache.json` and `slots.json` are
//! guarded by ONE exclusive file lock (`state.lock`). Order is a per-pool sequence number (`seq`)
//! incremented under the lock at every publish; no decision compares timestamps for order, and
//! values returned to callers are read directly from the cache under the lock after the write.

pub mod agy;
pub mod codexbar;
pub mod local_stats;
pub mod time;

use std::collections::{HashMap, HashSet};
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
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
}

fn default_timeout_secs() -> u64 {
    25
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

/// Stable JSON record for a single pool in `cai observe --json`.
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

/// Top-level JSON document emitted by `cai observe --json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ObservationSnapshot {
    pub schema_version: u32,
    pub generated_at: String,
    pub pools: Vec<PoolObservation>,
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
        file.lock()
            .with_context(|| format!("cannot lock {}", path.display()))?;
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
    repo_root: Option<&Path>,
) -> Result<ObservationSnapshot> {
    observe_with_hooks(
        targets,
        state_dir,
        |_| max_age_secs,
        timeout_override,
        repo_root,
        |_, _| Ok(()),
        |_, _| Ok(()),
        &HashSet::new(),
    )
}

const MAX_SETTLE_RETRIES: usize = 4;

fn fnv1a64_hex(s: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{hash:016x}")
}

/// Per-pool settlement locks acquired in canonical sorted order strictly BEFORE `StateLock`.
/// Serializes concurrent `settle_refresh` callers on the same pool so they never collide on
/// `seq` and poison the pool to `ObserverRefreshFailed`, while still allowing unrelated pools
/// to settle in parallel and allowing `StateLock` to remain unheld during observer I/O.
struct SettleLocks {
    files: Vec<File>,
}

impl SettleLocks {
    fn acquire(state_dir: &Path, pools: &HashSet<String>) -> Result<Self> {
        let mut sorted: Vec<&str> = pools.iter().map(String::as_str).collect();
        sorted.sort_unstable();
        let lock_dir = state_dir.join("locks");
        fs::create_dir_all(&lock_dir)
            .with_context(|| format!("cannot create settle lock dir {}", lock_dir.display()))?;
        let mut files = Vec::with_capacity(sorted.len());
        for pool in sorted {
            let path = lock_dir.join(format!("settle-{}.lock", fnv1a64_hex(pool)));
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(&path)
                .with_context(|| format!("cannot open settle lock {}", path.display()))?;
            file.lock()
                .with_context(|| format!("cannot lock {}", path.display()))?;
            files.push(file);
        }
        Ok(Self { files })
    }
}

impl Drop for SettleLocks {
    fn drop(&mut self) {
        for file in self.files.iter().rev() {
            let _ = file.unlock();
        }
    }
}

fn is_unknown_refresh_failure(entry: &CachedPool) -> bool {
    entry.status == ObservationStatus::Error
        && entry.error == Some(ErrorInfo::new(ErrorKind::ObserverRefreshFailed))
}

/// Core locked observation/settlement driver shared by `caio` and `cais`.
///
/// - When settling (`!force_unknown_on_conflict.is_empty()`), acquires per-pool `SettleLocks`
///   in sorted order strictly BEFORE `StateLock` so concurrent settlements on the same pool
///   serialize instead of colliding on `seq` and poisoning the cache.
/// - Phase 1 (under `StateLock`): run `before_read` (e.g. reap dead holders), determine which
///   pools need fetching (never serving a cached `ObserverRefreshFailed` marker as fresh), and
///   record each pool's `base_seq`.
/// - Phase 2 (outside `StateLock`): run distinct observer commands in parallel.
/// - Phase 3 (under `StateLock`): reload cache, run `before_read`, publish fetched entries whose
///   `seq` still equals `base_seq`. If a concurrent non-settle publish changed `seq` for a
///   consumed pool, drop `StateLock` (keeping `SettleLocks` held) and retry up to
///   `MAX_SETTLE_RETRIES` times before falling back to `mark_unknown`.
/// - After the loop settles, persist any dirty changes, run `after_write` (e.g. release
///   reservations — ONLY after cache write succeeds), and return the materialized snapshot.
#[allow(clippy::too_many_arguments)]
pub fn observe_with_hooks<F, B, A>(
    targets: &[PoolTarget],
    state_dir: &Path,
    max_age_for: F,
    timeout_override: Option<u64>,
    repo_root: Option<&Path>,
    mut before_read: B,
    mut after_write: A,
    force_unknown_on_conflict: &HashSet<String>,
) -> Result<ObservationSnapshot>
where
    F: Fn(&PoolTarget) -> u64,
    B: FnMut(&StateLock, &mut CacheFile) -> Result<()>,
    A: FnMut(&StateLock, &CacheFile) -> Result<()>,
{
    // Lock hierarchy: SettleLocks -> StateLock (never reverse).
    let _settle_locks = if force_unknown_on_conflict.is_empty() {
        None
    } else {
        Some(SettleLocks::acquire(state_dir, force_unknown_on_conflict)?)
    };

    let max_attempts = if force_unknown_on_conflict.is_empty() {
        1
    } else {
        1 + MAX_SETTLE_RETRIES
    };

    let mut written_pools: HashSet<String> = HashSet::new();
    let mut retry_pools: HashSet<String> = HashSet::new();

    for attempt in 0..max_attempts {
        let (to_fetch, base_seqs) = {
            let lock = StateLock::acquire(state_dir)?;
            let mut cache = lock.load_cache()?;
            before_read(&lock, &mut cache)?;

            let check_now = now_secs();
            let mut to_fetch: Vec<&PoolTarget> = Vec::new();
            let mut base_seqs: HashMap<String, u64> = HashMap::new();

            for t in targets {
                if attempt > 0 {
                    if !retry_pools.contains(&t.pool) {
                        continue;
                    }
                } else {
                    let limit = max_age_for(t);
                    if limit > 0
                        && let Some(cached) = cache.entries.get(&t.pool)
                    {
                        let recoverable_unknown = is_unknown_refresh_failure(cached)
                            && t.observer.kind != ObserverKind::None;
                        let age = check_now.saturating_sub(cached.observed_epoch);
                        if !recoverable_unknown && age <= limit {
                            continue;
                        }
                    }
                }
                base_seqs.insert(t.pool.clone(), cache.pool_seq(&t.pool));
                to_fetch.push(t);
            }

            if attempt == 0 && to_fetch.is_empty() && force_unknown_on_conflict.is_empty() {
                after_write(&lock, &cache)?;
                let snap = materialize_snapshot(targets, &cache);
                return Ok(snap);
            }
            (to_fetch, base_seqs)
        };

        let fetched = if to_fetch.is_empty() {
            Vec::new()
        } else {
            fetch_targets(&to_fetch, timeout_override, repo_root)
        };

        let lock = StateLock::acquire(state_dir)?;
        let mut cache = lock.load_cache()?;
        cache.schema_version = CACHE_SCHEMA_VERSION;
        before_read(&lock, &mut cache)?;

        let mut remaining_conflicts: HashSet<String> = HashSet::new();
        let mut cache_dirty = false;
        for (pool, entry) in fetched {
            let expected = base_seqs.get(&pool).copied().unwrap_or(0);
            if cache.publish_entry_if_seq(pool.clone(), expected, entry) {
                written_pools.insert(pool);
                cache_dirty = true;
            } else if force_unknown_on_conflict.contains(&pool) {
                remaining_conflicts.insert(pool);
            }
        }

        if !remaining_conflicts.is_empty() && attempt + 1 < max_attempts {
            if cache_dirty {
                lock.save_cache(&cache)?;
            }
            drop(lock);
            retry_pools = remaining_conflicts;
            continue;
        }

        for pool in force_unknown_on_conflict {
            if !written_pools.contains(pool) {
                cache.mark_unknown(pool, now_secs());
                cache_dirty = true;
            }
        }

        if cache_dirty || !force_unknown_on_conflict.is_empty() {
            lock.save_cache(&cache)?;
        }
        after_write(&lock, &cache)?;

        // Always return values read directly from the cache under the lock AFTER the write.
        return Ok(materialize_snapshot(targets, &cache));
    }

    unreachable!("observe_with_hooks always returns on the final attempt")
}

/// Force-refresh `pool_ids` (used after runs and evaluations), then assemble a full snapshot over
/// `targets` where untouched pools reuse cache ONLY within their declared `max_age_secs`.
pub fn refresh_pools(
    targets: &[PoolTarget],
    pool_ids: &[&str],
    state_dir: &Path,
    timeout_override: Option<u64>,
    repo_root: Option<&Path>,
) -> Result<ObservationSnapshot> {
    let want: HashSet<&str> = pool_ids.iter().copied().collect();
    observe_with_hooks(
        targets,
        state_dir,
        |t| {
            if want.contains(t.pool.as_str()) {
                0
            } else {
                t.max_age_secs
            }
        },
        timeout_override,
        repo_root,
        |_, _| Ok(()),
        |_, _| Ok(()),
        &HashSet::new(),
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum FetchKey {
    Command(Vec<String>),
    CodexbarProvider(String),
    Ccusage,
    OpencodeStats,
}

fn fetch_key(t: &PoolTarget, repo_root: Option<&Path>) -> Option<(FetchKey, Vec<String>, u64)> {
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
            let bin = codexbar::find_binary(repo_root)?;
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
    completed_at: u64,
    result: std::result::Result<Outcome, ErrorInfo>,
}

fn fetch_targets(
    targets: &[&PoolTarget],
    timeout_override: Option<u64>,
    repo_root: Option<&Path>,
) -> Vec<(String, CachedPool)> {
    let mut unique: Vec<(FetchKey, Vec<String>, u64)> = Vec::new();
    for t in targets {
        if let Some((key, argv, default_secs)) = fetch_key(t, repo_root)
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
                    let result = proc::run(&Spec {
                        argv: &argv,
                        cwd: None,
                        timeout: Duration::from_secs(secs),
                        env: &[],
                        env_unset: &[],
                        stdin_file: None,
                    })
                    .map_err(|_| ErrorInfo::new(ErrorKind::StartFailed));
                    let completed_at = now_secs();
                    (
                        key,
                        FetchOutcome {
                            completed_at,
                            result,
                        },
                    )
                })
            })
            .collect();
        handles.into_iter().filter_map(|h| h.join().ok()).collect()
    });

    let fallback_now = now_secs();
    targets
        .iter()
        .map(|t| interpret_target(t, &raw_results, repo_root, fallback_now))
        .collect()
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
    repo_root: Option<&Path>,
    fallback_now: u64,
) -> (String, CachedPool) {
    if t.observer.kind == ObserverKind::None {
        return (t.pool.clone(), base_cached(t, fallback_now));
    }

    if t.observer.kind == ObserverKind::Codexbar && codexbar::find_binary(repo_root).is_none() {
        let mut entry = base_cached(t, fallback_now);
        entry.status = ObservationStatus::Error;
        entry.error = Some(ErrorInfo::new(ErrorKind::ObserverMissingBinary));
        return (t.pool.clone(), entry);
    }

    let Some((key, _, _)) = fetch_key(t, repo_root) else {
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

    let mut entry = base_cached(t, outcome.completed_at);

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
                        entry.observed_epoch = provider_ep.min(outcome.completed_at);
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
        let snap1 = observe_all(&targets, dir.path(), 0, None, None).unwrap();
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

        let snap2 = observe_all(&targets, dir.path(), 3600, None, None).unwrap();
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
        let snap = observe_all(&[t], dir.path(), 0, None, None).unwrap();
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
            observe_all(&[t1], &s1, 0, None, None).unwrap();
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
            observe_all(&[t2], &s2, 0, None, None).unwrap();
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
        let res = observe_all(&[t], &not_a_dir, 0, None, None);
        assert!(res.is_err(), "expected cache save error, got {res:?}");
    }

    #[test]
    fn refresh_pools_does_not_reuse_stale_untouched_pool() {
        // Finding 6 regression: refresh_pools must respect untouched pool's max_age_secs rather
        // than passing u64::MAX.
        let dir = tempfile::tempdir().unwrap();
        let counter_b = dir.path().join("b_calls");
        let t_a = target("acc/a", "GA", "printf 'GA\\tW\\t40%%\\t\\n'");
        let mut t_b = target(
            "acc/b",
            "GB",
            &format!(
                "echo 1 >> {}; printf 'GB\\tW\\t77%%\\t\\n'",
                counter_b.display()
            ),
        );
        t_b.max_age_secs = 60;

        // Seed cache with an old entry for acc/b (age 300s > max_age_secs=60).
        let old_ep = now_secs().saturating_sub(300);
        let old_entry = CachedPool {
            seq: 0,
            observed_epoch: old_ep,
            source: ObserverKind::AgyUsage,
            status: ObservationStatus::Ok,
            windows: vec![ParsedWindow {
                meter: None,
                left: Some(12.0),
                resets_at_epoch: None,
            }],
            error: None,
        };
        {
            let lock = StateLock::acquire(dir.path()).unwrap();
            let mut cache = lock.load_cache().unwrap();
            cache.publish_entry("acc/b".to_owned(), old_entry);
            lock.save_cache(&cache).unwrap();
        }

        let snap = refresh_pools(&[t_a, t_b], &["acc/a"], dir.path(), None, None).unwrap();
        assert_eq!(snap.pools[0].left, Some(40.0));
        // acc/b was older than max_age_secs=60 so it must have been refreshed to 77.0.
        assert_eq!(snap.pools[1].left, Some(77.0));
        assert_eq!(
            std::fs::read_to_string(&counter_b).unwrap().lines().count(),
            1
        );
    }

    #[test]
    fn old_provider_reading_keeps_true_age_and_observed_never_exceeds_generated() {
        // Finding 11 regression: provider updatedAt 1200s ago must yield age_secs >= 1200 (never 0)
        // and observed_at <= generated_at.
        let dir = tempfile::tempdir().unwrap();
        let fake_bin = dir.path().join(".tools/codexbar/CodexBarCLI");
        std::fs::create_dir_all(fake_bin.parent().unwrap()).unwrap();
        let old_epoch = now_secs().saturating_sub(1200);
        let old_ts = time::format_rfc3339(old_epoch);
        let script = format!(
            "#!/usr/bin/env sh\nsleep 1\nprintf '%s' '[{{\"provider\":\"claude\",\"usage\":{{\"primary\":{{\"usedPercent\":20,\"resetsAt\":\"2026-12-27T00:00:00Z\"}},\"updatedAt\":\"{old_ts}\"}}}}]'\n"
        );
        std::fs::write(&fake_bin, script).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&fake_bin).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&fake_bin, perms).unwrap();
        }

        let t = PoolTarget {
            account: "claude-main".into(),
            vendor: "anthropic".into(),
            pool: "claude-main/session".into(),
            unit: "percent".into(),
            capacity: 100.0,
            protected_reserve: 25.0,
            max_age_secs: 900,
            observer: ObserverConfig {
                kind: ObserverKind::Codexbar,
                provider: Some("claude".into()),
                group: None,
                argv: vec![],
                timeout_secs: 10,
            },
        };

        let snap = observe_all(&[t], dir.path(), 0, None, Some(dir.path())).unwrap();
        let gen_ep = time::parse_rfc3339(&snap.generated_at).unwrap();
        let obs_ep = time::parse_rfc3339(&snap.pools[0].observed_at).unwrap();
        assert!(
            obs_ep <= gen_ep,
            "observed_at ({obs_ep}) exceeded generated_at ({gen_ep})"
        );
        assert_eq!(snap.pools[0].age_secs, gen_ep - obs_ep);
        assert!(
            snap.pools[0].age_secs >= 1200,
            "expected age >= 1200 for old provider reading, got {}",
            snap.pools[0].age_secs
        );
    }

    #[test]
    fn slow_observer_sets_generated_at_after_completion() {
        // Finding 11 regression: a slow observer must not end up with observed_at > generated_at.
        let dir = tempfile::tempdir().unwrap();
        let t = target(
            "acc/slow",
            "G",
            "sleep 1; printf 'G\\tW\\t90%%\\t2026-12-27T00:00:00Z\\n'",
        );
        let snap = observe_all(&[t], dir.path(), 0, None, None).unwrap();
        let gen_ep = time::parse_rfc3339(&snap.generated_at).unwrap();
        let obs_ep = time::parse_rfc3339(&snap.pools[0].observed_at).unwrap();
        assert!(
            obs_ep <= gen_ep,
            "observed_at {obs_ep} > generated_at {gen_ep}"
        );
        assert_eq!(snap.pools[0].age_secs, gen_ep - obs_ep);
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
        let snap1 = observe_all(std::slice::from_ref(&t1), dir.path(), 3600, None, None).unwrap();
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
        let snap2 = observe_all(&[t1], dir.path(), 3600, None, None).unwrap();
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
            refresh_pools(&[t_a, t_b], &["acc/a"], &state_bg, None, None).unwrap()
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
            observe_all(&[t], &state_bg, 0, None, None).unwrap()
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
        let next_snap = observe_all(&[t_next], &state, 0, None, None).unwrap();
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
        let snap1 = observe_all(&targets, dir.path(), 0, None, None).unwrap();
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
        let snap2 = observe_all(&targets, dir.path(), 3600, None, None).unwrap();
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
