//! The `caio` command, run against a stub observer.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Output};

use serde_json::{Value, json};

fn caio(state: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_caio"))
        .args(args)
        .arg("--state-dir")
        .arg(state)
        .output()
        .unwrap()
}

fn succeed(state: &Path, args: &[&str]) -> String {
    let out = caio(state, args);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// A targets file with one pool per name, each read by a shell script.
fn targets(dir: &Path, pools: &[&str]) -> String {
    let script = dir.join("observer.sh");
    std::fs::write(
        &script,
        "printf 'G\\tWeekly Limit Remaining\\t85%%\\t2099-01-01T00:00:00Z\\n\
         G\\tFive Hour Limit Remaining\\t70%%\\t2098-01-01T00:00:00Z\\n'\n",
    )
    .unwrap();
    let targets: Vec<Value> = pools
        .iter()
        .map(|pool| {
            json!({
                "account": "acc", "vendor": "v", "pool": pool, "unit": "percent",
                "capacity": 100, "protected_reserve": 10,
                "observer": {"kind": "command", "group": "G", "argv": ["/bin/sh", script]},
            })
        })
        .collect();
    let path = dir.join("targets.json");
    std::fs::write(&path, serde_json::to_vec(&targets).unwrap()).unwrap();
    path.display().to_string()
}

#[test]
fn observe_reads_the_pools_and_cache_status_shows_what_it_kept() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let targets = targets(tmp.path(), &["acc/g"]);

    let out = succeed(&state, &["observe", "--targets", &targets, "--json"]);
    let snapshot: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(snapshot["schema_version"], 1);
    let pool = &snapshot["pools"][0];
    assert_eq!(pool["pool"], "acc/g");
    assert_eq!(pool["status"], "ok");
    assert_eq!(pool["source"], "command");
    assert_eq!(pool["left"], 70.0);
    assert_eq!(pool["resets_at"], "2098-01-01T00:00:00Z");
    assert_eq!(pool["windows"].as_array().unwrap().len(), 2);

    let cache: Value = serde_json::from_str(&succeed(&state, &["cache-status", "--json"])).unwrap();
    assert_eq!(cache["schema_version"], 2);
    assert_eq!(cache["entries"]["acc/g"]["seq"], 1);
    assert_eq!(cache["entries"]["acc/g"]["status"], "ok");

    // A reading young enough is reused: the sequence number does not move.
    let table = succeed(
        &state,
        &["observe", "--targets", &targets, "--max-age", "600"],
    );
    assert!(table.starts_with("account"), "{table}");
    assert!(table.contains("70%"), "{table}");
    let table = succeed(&state, &["cache-status"]);
    let row = table.lines().nth(1).unwrap();
    assert!(row.starts_with("acc/g"), "{table}");
    assert!(row.ends_with(" 1"), "{table}");
}

#[test]
fn no_targets_give_an_empty_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let targets = targets(tmp.path(), &[]);
    let out = succeed(&state, &["observe", "--targets", &targets, "--json"]);
    let snapshot: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(snapshot["schema_version"], 1);
    assert_eq!(snapshot["pools"], json!([]));
}

#[test]
fn cache_status_creates_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let cache: Value = serde_json::from_str(&succeed(&state, &["cache-status", "--json"])).unwrap();
    assert_eq!(cache, json!({"schema_version": 2, "entries": {}}));
    assert!(!state.exists());
}

#[test]
fn cache_status_writes_nothing_into_an_existing_state_directory() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o500)).unwrap();
    let out = caio(&state, &["cache-status", "--json"]);
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(std::fs::read_dir(&state).unwrap().count(), 0);
}

#[test]
fn a_cache_that_cannot_be_read_is_not_an_empty_one() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    succeed(&state, &["observe", "--targets", &targets(tmp.path(), &[])]);
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o000)).unwrap();
    let out = caio(&state, &["cache-status", "--json"]);
    // Root looks into a locked folder all the same.
    let root = std::fs::read_dir(&state).is_ok();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();
    if root {
        return;
    }
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("cannot read observation cache"), "{stderr}");
}

#[test]
fn a_reader_that_stops_early_is_not_a_failure() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    for args in [&["cache-status"][..], &["cache-status", "--json"]] {
        // A pipe nobody reads any more, as after `| head`.
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let out = Command::new(env!("CARGO_BIN_EXE_caio"))
            .args(args)
            .arg("--state-dir")
            .arg(&state)
            .stdout(writer)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{args:?}: {stderr}");
        assert!(stderr.is_empty(), "{args:?}: {stderr}");
    }
}

#[test]
fn wrong_targets_fail_with_one_and_wrong_usage_with_two() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let twice = targets(tmp.path(), &["acc/g", "acc/g"]);
    let fails = |file: &str, says: &str| {
        let out = caio(&state, &["observe", "--targets", file]);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains(says), "{stderr}");
    };
    fails(&twice, "twice");
    fails("no-such-file", "cannot read targets");
    let unknown = tmp.path().join("unknown.json");
    std::fs::write(&unknown, r#"[{"surprise": 1}]"#).unwrap();
    fails(&unknown.display().to_string(), "unknown field");
    let inside = tmp.path().join("inside.json");
    std::fs::write(
        &inside,
        r#"[{"account":"a","vendor":"v","pool":"a/p","unit":"percent","capacity":1,
             "protected_reserve":0,"observer":{"kind":"none","added":1}}]"#,
    )
    .unwrap();
    fails(
        &inside.display().to_string(),
        "unknown field at 0.observer.added",
    );
    assert!(!state.exists(), "a refused file reads nothing");

    assert_eq!(caio(&state, &["observe"]).status.code(), Some(2));
}

/// An account file is another repository's: its reader passes over what it does not know.
#[test]
fn an_observer_of_an_account_takes_an_added_field() {
    let observer: caio::ObserverConfig =
        serde_json::from_str(r#"{"kind":"none","added":1}"#).unwrap();
    assert_eq!(observer.kind, caio::ObserverKind::None);
}

fn program(path: &Path, body: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// Observe one `codexbar` pool with a stand-in that prints `usage` found on `PATH`, started
/// in a directory that holds another program under `.tools/`.
fn codexbar_pool(usage: &str) -> Value {
    let tmp = tempfile::tempdir().unwrap();
    let (bin, work) = (tmp.path().join("bin"), tmp.path().join("work"));
    program(&bin.join("codexbar"), &format!("printf '%s' '{usage}'"));
    program(
        &work.join(".tools/codexbar/CodexBarCLI"),
        r#"printf '%s' '[{"provider":"claude","usage":{"primary":{"usedPercent":0}}}]'"#,
    );
    let targets = work.join("targets.json");
    std::fs::write(
        &targets,
        serde_json::to_vec(&json!([{
            "account": "acc", "vendor": "v", "pool": "acc/c", "unit": "percent",
            "capacity": 100, "protected_reserve": 10,
            "observer": {"kind": "codexbar", "provider": "claude"},
        }]))
        .unwrap(),
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_caio"))
        .args([
            "observe",
            "--json",
            "--targets",
            "targets.json",
            "--state-dir",
        ])
        .arg(tmp.path().join("state"))
        .current_dir(&work)
        .env("PATH", &bin)
        .env_remove("CAI_CODEXBAR_BIN")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let snapshot: Value = serde_json::from_slice(&out.stdout).unwrap();
    snapshot["pools"][0].clone()
}

#[test]
fn codexbar_comes_from_the_path_not_from_the_current_directory() {
    let pool =
        codexbar_pool(r#"[{"provider":"claude","usage":{"primary":{"remainingPercent":40}}}]"#);
    assert_eq!(pool["status"], "ok", "{pool}");
    assert_eq!(pool["left"], 40.0, "{pool}");
}

#[test]
fn a_reading_is_as_old_as_its_provider_says() {
    let read = caio::time::format_rfc3339(caio::now_secs() - 1200);
    let pool = codexbar_pool(&format!(
        r#"[{{"provider":"claude","usage":{{"primary":{{"usedPercent":20}},"updatedAt":"{read}"}}}}]"#
    ));
    assert_eq!(pool["left"], 80.0, "{pool}");
    assert!(pool["age_secs"].as_u64().unwrap() >= 1200, "{pool}");
}

#[test]
fn a_percentage_outside_the_scale_is_no_balance() {
    for key in ["remainingPercent", "usedPercent"] {
        for value in [150, -10] {
            let pool = codexbar_pool(&format!(
                r#"[{{"provider":"claude","usage":{{"primary":{{"{key}":{value}}},"secondary":{{"{key}":50}}}}}}]"#
            ));
            assert_eq!(pool["status"], "error", "{key}={value}: {pool}");
            assert!(pool["left"].is_null(), "{key}={value}: {pool}");
        }
    }
    for (used, expected) in [(0, 100.0), (60, 40.0), (100, 0.0)] {
        let pool = codexbar_pool(&format!(
            r#"[{{"provider":"claude","usage":{{"primary":{{"usedPercent":{used}}}}}}}]"#
        ));
        assert_eq!(pool["status"], "ok", "usedPercent={used}: {pool}");
        assert_eq!(pool["left"], expected, "usedPercent={used}: {pool}");
    }
}

#[test]
fn a_reset_time_without_a_balance_is_no_meter() {
    let pool = codexbar_pool(
        r#"[{"provider":"claude","usage":{"primary":{"resetsAt":"2099-01-01T00:00:00Z"}}}]"#,
    );
    assert_eq!(pool["status"], "no_meter", "{pool}");
    assert!(pool["left"].is_null(), "{pool}");
}

/// A reading whose time cannot be read is not a fresh one.
#[test]
fn an_unreadable_reading_time_gives_no_balance() {
    let read = |observed_at: &str, age_secs: u64| {
        let obs: caio::PoolObservation = serde_json::from_value(json!({
            "account": "acc", "vendor": "v", "pool": "acc/p", "unit": "percent",
            "capacity": 100.0, "protected_reserve": 10.0,
            "source": "command", "status": "ok", "left": 80.0,
            "observed_at": observed_at, "age_secs": age_secs, "windows": [],
        }))
        .unwrap();
        caio::cached_pool_from_observation(&obs)
    };
    for bad in ["", "yesterday"] {
        let before = caio::now_secs();
        let entry = read(bad, 600);
        let after = caio::now_secs();
        assert_eq!(entry.status, caio::ObservationStatus::Error, "{bad:?}");
        assert!(entry.windows.is_empty(), "{bad:?}");
        assert_eq!(
            entry.error.map(|e| e.kind),
            Some(caio::ErrorKind::Unparsable),
            "{bad:?}"
        );
        assert!(
            (before..=after).contains(&entry.observed_epoch),
            "{bad:?}: {} not in {before}..={after}",
            entry.observed_epoch
        );
    }
    let entry = read("2026-12-20T20:00:00Z", 0);
    assert_eq!(entry.status, caio::ObservationStatus::Ok);
    assert_eq!(caio::binding_left(&entry.windows), Some(80.0));
    assert_eq!(
        entry.observed_epoch,
        caio::time::parse_rfc3339("2026-12-20T20:00:00Z").unwrap()
    );

    let before = caio::now_secs();
    let aged = read(&caio::time::format_rfc3339(before), 600);
    let after = caio::now_secs();
    assert_eq!(aged.status, caio::ObservationStatus::Ok);
    assert!(
        (before.saturating_sub(600)..=after.saturating_sub(600)).contains(&aged.observed_epoch),
        "aged observed_epoch {}",
        aged.observed_epoch
    );
}
