//! Adapter and parser for adopted `CodexBarCLI` (`usage --format json` and `dashboard`).
//!
//! Security rules:
//! - Observer-provided labels and error messages are NEVER carried into output.
//! - Reset timestamps and `updatedAt` are strictly parsed as RFC 3339 epoch seconds, or dropped.
//! - Unparsable JSON is returned as `ErrorInfo::unparsable(stdout.len())`.

use std::path::PathBuf;

use caih::error::{ErrorInfo, ErrorKind, classify_http_code, classify_text_kind};
use serde_json::Value;

use crate::{MeterKind, ParsedWindow, round1, time};

fn classify_codexbar_meter(raw: &str) -> Option<MeterKind> {
    let lower = raw.to_ascii_lowercase();
    if lower.contains("weekly") || lower.contains("week") || lower == "secondary" {
        Some(MeterKind::Week)
    } else if lower.contains("5h")
        || lower.contains("five-hour")
        || lower.contains("five_hour")
        || lower.contains("five hour")
    {
        Some(MeterKind::FiveHour)
    } else if lower.contains("daily") || lower.contains("day") {
        Some(MeterKind::Day)
    } else if lower.contains("session") || lower == "primary" {
        Some(MeterKind::Session)
    } else {
        None
    }
}

/// Locate `CodexBarCLI` (checking `CAI_CODEXBAR_BIN`, `<repo>/.tools/codexbar/CodexBarCLI`, then
/// `PATH`).
pub fn find_binary(repo_root: Option<&std::path::Path>) -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("CAI_CODEXBAR_BIN")
        && !explicit.trim().is_empty()
    {
        let p = PathBuf::from(explicit);
        if p.is_file() {
            return Some(p);
        }
    }
    if let Some(root) = repo_root {
        let local = root.join(".tools/codexbar/CodexBarCLI");
        if local.is_file() {
            return Some(local);
        }
    }
    if let Ok(path) = std::env::var("PATH") {
        for dir in path.split(':') {
            let dir = dir.trim();
            if dir.is_empty() || !dir.starts_with('/') {
                continue;
            }
            for name in ["CodexBarCLI", "codexbar"] {
                let candidate = PathBuf::from(dir).join(name);
                if candidate.is_file() {
                    return Some(candidate);
                }
            }
        }
    }
    None
}

/// Parsed result for a single provider from `CodexBarCLI usage --format json`.
#[derive(Debug, Clone, PartialEq)]
pub struct ProviderReading {
    /// Used only to match our configured `observer.provider`; never copied into `PoolObservation`.
    pub provider: String,
    pub updated_at_epoch: Option<u64>,
    pub windows: Vec<ParsedWindow>,
    pub error: Option<ErrorInfo>,
}

fn classify_provider_error(err: &Value) -> ErrorInfo {
    if let Some(code) = err.get("code").and_then(Value::as_u64)
        && let Some(kind) = classify_http_code(code)
    {
        return ErrorInfo::new(kind);
    }
    for key in ["message", "type", "status"] {
        if let Some(s) = err.get(key).and_then(Value::as_str)
            && let Some(kind) = classify_text_kind(s)
        {
            return ErrorInfo::new(kind);
        }
    }
    if let Some(s) = err.as_str()
        && let Some(kind) = classify_text_kind(s)
    {
        return ErrorInfo::new(kind);
    }
    ErrorInfo::new(ErrorKind::ObserverProviderError)
}

/// Parse `CodexBarCLI usage --format json --provider <p>` output (JSON array).
pub fn parse_usage_json(stdout: &str) -> Result<Vec<ProviderReading>, ErrorInfo> {
    let val: Value =
        serde_json::from_str(stdout.trim()).map_err(|_| ErrorInfo::unparsable(stdout.len()))?;
    let Some(items) = val.as_array() else {
        return Err(ErrorInfo::unparsable(stdout.len()));
    };
    let mut out = Vec::new();
    for item in items {
        let provider = item
            .get("provider")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_owned();
        if let Some(err) = item.get("error").filter(|v| !v.is_null()) {
            out.push(ProviderReading {
                provider,
                updated_at_epoch: None,
                windows: Vec::new(),
                error: Some(classify_provider_error(err)),
            });
            continue;
        }
        let usage = item.get("usage").unwrap_or(&Value::Null);
        let updated_at_epoch = usage
            .get("updatedAt")
            .and_then(Value::as_str)
            .and_then(time::parse_rfc3339);
        let mut windows = Vec::new();

        // Prefer detailed `extraRateWindows` when present for antigravity so all windows show.
        let mut used_extra_primary = false;
        if provider == "antigravity"
            && let Some(extras) = usage.get("extraRateWindows").and_then(Value::as_array)
        {
            for ex in extras {
                if let Some(w) = ex.get("window")
                    && let Some(wr) = window_from_usage_obj(w, None)
                {
                    windows.push(wr);
                }
            }
            used_extra_primary = !windows.is_empty();
        }

        if !used_extra_primary {
            for slot in ["primary", "secondary", "tertiary"] {
                if let Some(w) = usage.get(slot).filter(|v| v.is_object())
                    && let Some(wr) = window_from_usage_obj(w, classify_codexbar_meter(slot))
                {
                    windows.push(wr);
                }
            }
            if let Some(extras) = usage.get("extraRateWindows").and_then(Value::as_array) {
                for ex in extras {
                    if let Some(w) = ex.get("window")
                        && let Some(wr) = window_from_usage_obj(w, None)
                    {
                        windows.push(wr);
                    }
                }
            }
        }

        out.push(ProviderReading {
            provider,
            updated_at_epoch,
            windows,
            error: None,
        });
    }
    Ok(out)
}

/// Parse `CodexBarCLI dashboard --no-cost --identity redacted` (schemaVersion 1).
pub fn parse_dashboard_json(stdout: &str) -> Result<Vec<ProviderReading>, ErrorInfo> {
    let val: Value =
        serde_json::from_str(stdout.trim()).map_err(|_| ErrorInfo::unparsable(stdout.len()))?;
    let Some(providers) = val.get("providers").and_then(Value::as_array) else {
        return Err(ErrorInfo::unparsable(stdout.len()));
    };
    let mut out = Vec::new();
    for p in providers {
        let provider = p
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_owned();
        let updated_at_epoch = p
            .get("updatedAt")
            .and_then(Value::as_str)
            .and_then(time::parse_rfc3339);
        let error = p
            .get("error")
            .filter(|v| !v.is_null() && v.as_str().is_none_or(|s| !s.trim().is_empty()))
            .map(classify_provider_error);
        let mut windows = Vec::new();
        if let Some(ws) = p.get("windows").and_then(Value::as_array) {
            for w in ws {
                let left = w
                    .get("remainingPercent")
                    .and_then(Value::as_f64)
                    .or_else(|| {
                        w.get("usedPercent")
                            .and_then(Value::as_f64)
                            .map(|u| 100.0 - u)
                    })
                    .filter(|v| v.is_finite())
                    .map(round1);
                let resets_at_epoch = w
                    .get("resetAt")
                    .or_else(|| w.get("resetsAt"))
                    .and_then(Value::as_str)
                    .and_then(time::parse_rfc3339);
                let meter = w
                    .get("kind")
                    .and_then(Value::as_str)
                    .and_then(classify_codexbar_meter);
                windows.push(ParsedWindow {
                    meter,
                    left,
                    resets_at_epoch,
                });
            }
        }
        out.push(ProviderReading {
            provider,
            updated_at_epoch,
            windows,
            error,
        });
    }
    Ok(out)
}

fn window_from_usage_obj(w: &Value, default_meter: Option<MeterKind>) -> Option<ParsedWindow> {
    let used = w.get("usedPercent").and_then(Value::as_f64);
    let rem = w.get("remainingPercent").and_then(Value::as_f64);
    let left = rem
        .or_else(|| used.map(|u| 100.0 - u))
        .filter(|v| v.is_finite())
        .map(round1);
    let resets_at_epoch = w
        .get("resetsAt")
        .or_else(|| w.get("resetAt"))
        .and_then(Value::as_str)
        .and_then(time::parse_rfc3339);
    if left.is_none() && resets_at_epoch.is_none() {
        return None;
    }
    let meter = w
        .get("kind")
        .and_then(Value::as_str)
        .and_then(classify_codexbar_meter)
        .or(default_meter);
    Some(ParsedWindow {
        meter,
        left,
        resets_at_epoch,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_codexbar_usage_json_with_windows_and_extras() {
        let json = r#"[
          {
            "provider": "claude",
            "source": "oauth",
            "rateWindowLabels": {"secondary": "Weekly alice@example.com"},
            "usage": {
              "primary": null,
              "secondary": {"usedPercent": 6, "resetsAt": "2026-12-27T15:00:00Z"},
              "extraRateWindows": [
                {"id": "fable", "title": "Bearer sk-leak999999999", "window": {"usedPercent": 8, "resetsAt": "not-a-timestamp Basic dXNlcjpwYXNz"}}
              ],
              "updatedAt": "2026-12-20T19:42:47Z"
            }
          }
        ]"#;
        let rows = parse_usage_json(json).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].provider, "claude");
        assert_eq!(rows[0].windows.len(), 2);
        assert_eq!(rows[0].windows[0].left, Some(94.0));
        assert_eq!(
            rows[0].windows[0]
                .resets_at_epoch
                .map(time::format_rfc3339)
                .as_deref(),
            Some("2026-12-27T15:00:00Z")
        );
        assert_eq!(rows[0].windows[1].left, Some(92.0));
        // Invalid reset string is dropped.
        assert_eq!(rows[0].windows[1].resets_at_epoch, None);
    }

    #[test]
    fn parses_codexbar_error_as_fixed_kind_without_free_text() {
        let json = r#"[{"provider":"openrouter","source":"auto","error":{"code":1,"message":"Bad key Basic dXNlcjpwYXNz customtok_9999999"}}]"#;
        let rows = parse_usage_json(json).unwrap();
        assert_eq!(
            rows[0].error,
            Some(ErrorInfo::new(ErrorKind::ObserverProviderError))
        );
        let serialized = serde_json::to_string(&rows[0].error).unwrap();
        assert!(!serialized.contains("dXNlcjpwYXNz"));
        assert!(!serialized.contains("customtok"));

        let bad = "not json";
        let err = parse_usage_json(bad).unwrap_err();
        assert_eq!(err, ErrorInfo::unparsable(bad.len()));
    }

    #[test]
    fn parses_codexbar_dashboard_v1_json() {
        let json = r#"{
          "schemaVersion": 1,
          "providers": [{
            "id": "codex",
            "source": "oauth",
            "updatedAt": "2026-12-20T19:42:35Z",
            "windows": [
              {"kind": "session", "label": "alice@example.com", "usedPercent": 71, "remainingPercent": 29, "resetAt": "2026-12-20T20:41:41Z"},
              {"kind": "weekly", "label": "Weekly", "usedPercent": 11, "remainingPercent": 89, "resetAt": "garbage"}
            ],
            "error": null
          }]
        }"#;
        let rows = parse_dashboard_json(json).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].windows[0].left, Some(29.0));
        assert_eq!(
            rows[0].windows[0]
                .resets_at_epoch
                .map(time::format_rfc3339)
                .as_deref(),
            Some("2026-12-20T20:41:41Z")
        );
        assert_eq!(rows[0].windows[1].left, Some(89.0));
        assert_eq!(rows[0].windows[1].resets_at_epoch, None);
    }

    #[test]
    fn dashboard_used_percent_is_not_clamped() {
        let json = r#"{
          "schemaVersion": 1,
          "providers": [{
            "id": "claude",
            "windows": [
              {"kind": "session", "usedPercent": -10},
              {"kind": "weekly", "usedPercent": 150},
              {"kind": "session", "usedPercent": 60}
            ],
            "error": null
          }]
        }"#;
        let rows = parse_dashboard_json(json).unwrap();
        assert_eq!(rows[0].windows[0].left, Some(110.0));
        assert_eq!(rows[0].windows[1].left, Some(-50.0));
        assert_eq!(rows[0].windows[2].left, Some(40.0));
    }
}
