//! Parsers for `ccusage blocks --active --json` and `opencode stats --json`.
//!
//! Security rules:
//! - Never carry free text from observer JSON into output.
//! - Reset times are parsed strictly as RFC 3339 into epoch seconds, or dropped.
//! - Unparsable JSON is returned as `ErrorInfo::unparsable(stdout.len())`.

use caih::ErrorInfo;
use serde_json::Value;

use crate::{ParsedWindow, time};

/// Parse `ccusage blocks --active --json` for active billing-block reset time (ccusage does not
/// report remaining subscription percent).
pub fn parse_ccusage_active_block(stdout: &str) -> Result<Option<ParsedWindow>, ErrorInfo> {
    let val: Value =
        serde_json::from_str(stdout.trim()).map_err(|_| ErrorInfo::unparsable(stdout.len()))?;
    let Some(blocks) = val.get("blocks").and_then(Value::as_array) else {
        return Err(ErrorInfo::unparsable(stdout.len()));
    };
    let active = blocks
        .iter()
        .find(|b| b.get("isActive").and_then(Value::as_bool) == Some(true));
    let Some(b) = active else {
        return Ok(None);
    };
    let resets_at_epoch = b
        .get("endTime")
        .and_then(Value::as_str)
        .and_then(time::parse_rfc3339);
    Ok(Some(ParsedWindow {
        meter: None,
        left: None,
        resets_at_epoch,
    }))
}

/// Parse `opencode stats --days 7 --models --json` to confirm responsiveness and record observed
/// model count (OpenCode stats do not expose remaining quota percent).
pub fn parse_opencode_stats(stdout: &str) -> Result<usize, ErrorInfo> {
    let val: Value =
        serde_json::from_str(stdout.trim()).map_err(|_| ErrorInfo::unparsable(stdout.len()))?;
    let Some(models) = val.get("models").and_then(Value::as_array) else {
        return Err(ErrorInfo::unparsable(stdout.len()));
    };
    Ok(models.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use caih::ErrorKind;

    #[test]
    fn parses_ccusage_active_block() {
        let json =
            r#"{"blocks":[{"isActive":true,"endTime":"2026-12-20T20:00:00.000Z","costUSD":1.2}]}"#;
        let w = parse_ccusage_active_block(json).unwrap().unwrap();
        assert_eq!(w.left, None);
        assert_eq!(
            w.resets_at_epoch.map(time::format_rfc3339).as_deref(),
            Some("2026-12-20T20:00:00Z")
        );

        let bad_ts = r#"{"blocks":[{"isActive":true,"endTime":"not-a-ts alice@example.com"}]}"#;
        let w2 = parse_ccusage_active_block(bad_ts).unwrap().unwrap();
        assert_eq!(w2.resets_at_epoch, None);

        let bad_json = "garbage";
        let err = parse_ccusage_active_block(bad_json).unwrap_err();
        assert_eq!(err.kind, ErrorKind::Unparsable);
        assert_eq!(err.length, Some(bad_json.len()));
    }

    #[test]
    fn parses_opencode_stats() {
        let json = r#"{"models":[{"model":{"id":"deepseek-v4.1-flash"}}]}"#;
        assert_eq!(parse_opencode_stats(json).unwrap(), 1);
        assert_eq!(parse_opencode_stats(r#"{"models":[]}"#).unwrap(), 0);
        for wrong in [r#"{"error":"unauthorized"}"#, "null", r#"{"models":1}"#] {
            let err = parse_opencode_stats(wrong).unwrap_err();
            assert_eq!(err.kind, ErrorKind::Unparsable, "{wrong}");
        }
    }
}
