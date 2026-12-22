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
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();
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
