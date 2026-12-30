//! `limits/plan-limits`: what is left of a plan, read where its own program keeps it. What it
//! prints has to be what the `command` observer reads.

use std::fs;
use std::io::Write as _;
use std::path::Path;
use std::process::{Command, Output, Stdio};

use caio::{MeterKind, agy::parse_agy_usage, now_secs, time};

/// Runs the script with a home of its own.
fn plan_limits(home: &Path, args: &[&str], stdin: &str) -> Output {
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("limits/plan-limits");
    let mut child = Command::new("python3")
        .arg("-I")
        .arg(script)
        .args(args)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", home)
        .env("CLAUDE_CONFIG_DIR", home.join("accounts/main"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3 is needed");
    let mut pipe = child.stdin.take().unwrap();
    pipe.write_all(stdin.as_bytes()).unwrap();
    drop(pipe);
    child.wait_with_output().unwrap()
}

/// Plan, meter, percent left and reset of each line, as the observer understands them.
fn read(out: &Output) -> Vec<(String, Option<MeterKind>, f64, Option<u64>)> {
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}");
    parse_agy_usage(std::str::from_utf8(&out.stdout).unwrap())
        .into_iter()
        .map(|(plan, w)| (plan, w.meter, w.left.unwrap(), w.resets_at_epoch))
        .collect()
}

#[test]
fn codex_is_read_from_the_newest_answer_of_any_session() {
    let home = tempfile::tempdir().unwrap();
    let day = home.path().join(".codex/sessions/2030/01/31");
    fs::create_dir_all(&day).unwrap();
    let now = now_secs();
    let answer = |at: u64, limit: &str, primary: (f64, u64), secondary: (f64, u64)| {
        serde_json::json!({"timestamp": time::format_rfc3339(at), "type": "event_msg", "payload": {
            "type": "token_count",
            "rate_limits": {"limit_id": limit,
                "primary": {"used_percent": primary.0, "window_minutes": 300, "resets_at": primary.1},
                "secondary": {"used_percent": secondary.0, "window_minutes": 10080, "resets_at": secondary.1}},
        }})
        .to_string()
    };
    let (soon, later) = (now + 3600, now + 86_400);
    let none = plan_limits(home.path(), &["codex"], "");
    assert_eq!(none.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&none.stderr).contains("says what is left"));

    // The file changed last holds the older reading; a model with limits of its own, a line
    // without limits and a broken one come after the newest one.
    let newest = [
        answer(now - 50, "codex", (30.0, soon), (10.0, later)),
        answer(now - 10, "codex", (62.5, soon), (11.0, later)),
        answer(now - 5, "codex_other", (99.0, soon), (99.0, later)),
        r#"{"timestamp":"x","payload":{"rate_limits":null}}"#.to_owned(),
        r#"{"payload":{"rate_limits":{"limit_id":"codex""#.to_owned(),
    ];
    fs::write(day.join("rollout-a.jsonl"), newest.join("\n")).unwrap();
    let older = answer(now - 30, "codex", (40.0, soon), (10.0, later));
    fs::write(day.join("rollout-b.jsonl"), older + "\n").unwrap();
    let codex = "Codex".to_owned();
    assert_eq!(
        read(&plan_limits(home.path(), &["codex"], "")),
        [
            (codex.clone(), Some(MeterKind::FiveHour), 37.5, Some(soon)),
            (codex.clone(), Some(MeterKind::Week), 89.0, Some(later)),
        ]
    );

    // Its reset has passed since: full again, and nobody knows until when.
    let past = answer(now - 1, "codex", (100.0, now - 1), (12.0, later));
    fs::write(day.join("rollout-c.jsonl"), past).unwrap();
    assert_eq!(
        read(&plan_limits(home.path(), &["codex"], ""))[0],
        (codex, Some(MeterKind::FiveHour), 100.0, None)
    );
}

#[test]
fn claude_is_read_from_what_its_status_line_was_told() {
    let home = tempfile::tempdir().unwrap();
    let now = now_secs();
    let (soon, later) = (now + 3600, now + 86_400);
    let tell = |five: (f64, u64), week: (f64, u64)| {
        let said = serde_json::json!({"model": {"id": "m"}, "rate_limits": {
            "five_hour": {"used_percentage": five.0, "resets_at": five.1},
            "seven_day": {"used_percentage": week.0, "resets_at": week.1},
            "spend_limit": {"used_percentage": 5, "resets_at": later},
        }});
        let out = plan_limits(home.path(), &["keep"], &said.to_string());
        assert!(out.status.success());
        assert_eq!(out.stdout, b"", "a status line stays empty");
    };
    let left = |account: &[&str]| {
        let args: Vec<&str> = ["claude"].iter().chain(account).copied().collect();
        let rows = read(&plan_limits(home.path(), &args, ""));
        assert!(rows.iter().all(|row| row.0 == "Claude"));
        assert_eq!(rows[0].1, Some(MeterKind::FiveHour));
        assert_eq!(rows[1].1, Some(MeterKind::Week));
        (rows[0].2, rows[1].2)
    };
    let nothing = plan_limits(home.path(), &["claude"], "");
    assert_eq!(nothing.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&nothing.stderr).contains("nothing kept"));
    // Before the first answer of a session there is nothing to keep.
    assert!(
        plan_limits(home.path(), &["keep"], "{\"rate_limits\":null}")
            .status
            .success()
    );

    tell((20.0, soon), (41.2, later));
    assert_eq!(left(&[]), (80.0, 58.8));
    assert_eq!(left(&["main"]), (80.0, 58.8), "named by its config folder");
    // An idle session repeats what it heard an hour ago.
    tell((5.0, soon), (40.0, later));
    assert_eq!(left(&[]), (80.0, 58.8));
    // A window that began since counts from its start; one of the last window does not come back.
    tell((1.0, soon + 18_000), (42.0, later));
    tell((90.0, soon), (42.0, later));
    assert_eq!(left(&[]), (99.0, 58.0));

    for odd in ["../main", ".main", ""] {
        let out = plan_limits(home.path(), &["claude", odd], "");
        assert_eq!(out.status.code(), Some(1), "{odd}");
        assert!(String::from_utf8_lossy(&out.stderr).starts_with("usage: "));
    }
}
