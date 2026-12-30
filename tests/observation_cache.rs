//! Observation contract tests moved/adapted from `corbet-ai/cai/tests/step3.rs` items 1-2.
//! These pin the cache/lock contract from `SCHEMA.md` against `caio` alone (no `cais`/`caim`).

use std::fs;
use std::path::Path;
use std::sync::{
    Arc, Barrier,
    atomic::{AtomicBool, Ordering},
};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use caio::{
    ErrorKind, ObservationStatus, ObserverConfig, ObserverKind, PoolTarget, StateLock, observe_all,
    read_cached_pool,
};

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn write_exe(path: &Path, script: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }
}

fn agy_target(pool: &str, group: &str, cmd: &str) -> PoolTarget {
    PoolTarget {
        account: "acc".into(),
        vendor: "v".into(),
        pool: pool.into(),
        unit: "percent".into(),
        capacity: 100.0,
        protected_reserve: 10.0,
        max_age_secs: 900,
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
fn looks_side_by_side_never_tear_the_cache_or_turn_its_order_back() {
    // Others look at the same pool, and one of them learns that its reading is void.
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let bin = dir.path().join("bin");
    fs::create_dir_all(&state).unwrap();

    // Stub observer: small sleep to widen the overlap window, then emit one agy-usage window.
    let obs = bin.join("obs.sh");
    write_exe(
        &obs,
        "#!/usr/bin/env bash
sleep 0.05
printf 'G1\\tWeekly Limit Remaining\\t85%%\\t2099-01-01T00:00:00Z\\nG1\\tFive Hour Limit Remaining\\t70%%\\t2099-01-01T00:00:00Z\\n'
",
    );
    let cmd = obs.display().to_string();
    let target = agy_target("acc/g1", "G1", &cmd);
    let targets = vec![target];

    // Seed a baseline entry so all of them contend on an existing seq.
    let seeded = observe_all(&targets, &state, 0, None, None).unwrap();
    assert_eq!(seeded.pools.len(), 1);
    assert_eq!(seeded.pools[0].status, ObservationStatus::Ok);

    let baseline_seq = {
        let lock = StateLock::acquire(&state).unwrap();
        let cache = lock.load_cache().unwrap();
        cache.pool_seq("acc/g1")
    };
    assert!(baseline_seq >= 1);

    let stop = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(Barrier::new(4)); // 3 workers + 1 reader

    // Reader: seq must never regress while concurrent writers run.
    let stop_r = Arc::clone(&stop);
    let state_r = state.clone();
    let barrier_r = Arc::clone(&barrier);
    let reader = thread::spawn(move || {
        let mut last_seq = 0u64;
        barrier_r.wait();
        while !stop_r.load(Ordering::Relaxed) {
            let lock = StateLock::acquire(&state_r).unwrap();
            let cache = lock.load_cache().unwrap();
            let seq = cache.pool_seq("acc/g1");
            assert!(
                seq >= last_seq,
                "per-pool seq regressed: saw {seq} after {last_seq}"
            );
            last_seq = seq;
            drop(lock);

            // On-disk cache must remain parseable JSON (atomic rename means no torn reads).
            let raw = fs::read_to_string(caio::cache_path(&state_r)).unwrap();
            let _: serde_json::Value =
                serde_json::from_str(&raw).expect("observe-cache.json must stay parseable");
            thread::sleep(Duration::from_millis(5));
        }
        last_seq
    });

    let mut workers = Vec::new();
    for i in 0..3 {
        let state_w = state.clone();
        let targets_w = targets.clone();
        let barrier_w = Arc::clone(&barrier);
        workers.push(thread::spawn(move || {
            barrier_w.wait();
            for _ in 0..4 {
                if i == 0 {
                    let lock = StateLock::acquire(&state_w).unwrap();
                    let mut cache = lock.load_cache().unwrap();
                    cache.mark_unknown("acc/g1", now_secs());
                    lock.save_cache(&cache).unwrap();
                }
                // A look that began before the reading became void does not bring it back.
                let snap = observe_all(&targets_w, &state_w, 0, None, None).unwrap();
                assert_eq!(snap.pools[0].pool, "acc/g1");
                assert!(matches!(
                    snap.pools[0].status,
                    ObservationStatus::Ok | ObservationStatus::Error
                ));
            }
        }));
    }

    for w in workers {
        w.join().unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    let last_seen_seq = reader.join().unwrap();

    // Final on-disk cache must be parseable and internally consistent.
    let raw = fs::read_to_string(caio::cache_path(&state)).unwrap();
    let disk: serde_json::Value =
        serde_json::from_str(&raw).expect("final observe-cache.json must be parseable");
    assert_eq!(disk["schema_version"], 2);

    let lock = StateLock::acquire(&state).unwrap();
    let cache = lock.load_cache().unwrap();
    let final_seq = cache.pool_seq("acc/g1");
    assert!(final_seq >= baseline_seq, "seq regressed below baseline");
    assert!(
        final_seq >= last_seen_seq,
        "final seq {final_seq} < last seen {last_seen_seq}"
    );
    drop(lock);

    // However it ended, whoever comes next knows what is left.
    observe_all(&targets, &state, 900, None, None).unwrap();
    let cached = read_cached_pool(&state, "acc/g1", now_secs())
        .unwrap()
        .expect("pool entry must exist");
    assert_ne!(cached.status, ObservationStatus::NoMeter);
    assert!(
        cached.left.is_some(),
        "binding left must be present: {cached:?}"
    );
}

#[test]
fn quota_refusal_marks_offer_exhausted_until_reset_and_recovers_after_expiry() {
    // Adapted from step3 item 2 (observation-side contract only): a quota refusal marks the offer
    // exhausted until reset/retry window, blocks while active, and recovers after expiry.
    // The full "skip without spending an attempt" path through cai job climb/ledger is re-proven in
    // slice 04; this pins the cache/lock contract in caio alone.
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    fs::create_dir_all(&state).unwrap();

    let now = now_secs();
    let offer = "acc1/m1/a1".to_owned();
    let reset_epoch = now + 3600;

    // Mark exhausted (as a quota refusal with a provider-supplied reset time would).
    {
        let lock = StateLock::acquire(&state).unwrap();
        let mut cache = lock.load_cache().unwrap();
        cache.mark_offer_exhausted(offer.clone(), reset_epoch, now, ErrorKind::QuotaExceeded);
        lock.save_cache(&cache).unwrap();
    }

    // While active, the exhaustion is visible under the lock and persisted on disk.
    {
        let lock = StateLock::acquire(&state).unwrap();
        let cache = lock.load_cache().unwrap();
        let ex = cache
            .active_exhaustion(&offer, now + 10)
            .expect("exhaustion must be active before reset");
        assert_eq!(ex.reason, ErrorKind::QuotaExceeded);
        assert_eq!(ex.until_epoch, reset_epoch);
        assert_eq!(ex.observed_epoch, now);
    }
    let disk: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(caio::cache_path(&state)).unwrap()).unwrap();
    let ex_disk = &disk["exhausted_offers"]["acc1/m1/a1"];
    assert_eq!(ex_disk["reason"], "quota_exceeded");
    assert_eq!(ex_disk["until_epoch"], reset_epoch);
    assert_eq!(ex_disk["observed_epoch"], now);

    // A relative retry window (no reset timestamp): active until now+retry_after_secs, then expires.
    let offer_retry = "acc1/m1/a1-retry".to_owned();
    let retry_after_secs = 600u64;
    {
        let lock = StateLock::acquire(&state).unwrap();
        let mut cache = lock.load_cache().unwrap();
        cache.mark_offer_exhausted(
            offer_retry.clone(),
            now + retry_after_secs,
            now,
            ErrorKind::QuotaExceeded,
        );
        lock.save_cache(&cache).unwrap();
    }
    {
        let lock = StateLock::acquire(&state).unwrap();
        let mut cache = lock.load_cache().unwrap();
        assert!(
            cache
                .active_exhaustion(&offer_retry, now + retry_after_secs - 1)
                .is_some(),
            "must still be exhausted just before expiry"
        );
        assert!(
            cache
                .active_exhaustion(&offer_retry, now + retry_after_secs)
                .is_none(),
            "must not be active at expiry boundary"
        );
        // Prune removes expired entries and persists the cleaned cache.
        cache.prune_expired_exhaustions(now + retry_after_secs);
        assert!(!cache.exhausted_offers.contains_key(&offer_retry));
        // The reset-based entry is still in the future, so it survives pruning.
        assert!(cache.exhausted_offers.contains_key(&offer));
        lock.save_cache(&cache).unwrap();
    }

    // Recovery after expiry: once pruned/expired, a fresh observation can be cached and read back.
    let obs_cmd = "printf 'G1\\tWeekly Limit Remaining\\t55%%\\t2099-01-01T00:00:00Z\\n'";
    let target = agy_target("acc/g1", "G1", obs_cmd);
    let snap = observe_all(&[target], &state, 0, None, None).unwrap();
    assert_eq!(snap.pools[0].status, ObservationStatus::Ok);
    assert_eq!(snap.pools[0].left, Some(55.0));

    // The expired retry offer stays gone after an unrelated cache write; the future reset stays.
    let lock = StateLock::acquire(&state).unwrap();
    let cache = lock.load_cache().unwrap();
    assert!(!cache.exhausted_offers.contains_key("acc1/m1/a1-retry"));
    assert!(
        cache.active_exhaustion(&offer, now + 10).is_some(),
        "reset-based exhaustion must remain active"
    );
}
