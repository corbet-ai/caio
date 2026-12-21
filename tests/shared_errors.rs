//! The error shapes this crate hands out are the ones `corbet-ai/caih` declares, so a consumer
//! of both passes them across without converting.

#[test]
fn error_kind_is_the_one_caih_declares() {
    let kind: caih::ErrorKind = caio::ErrorKind::TimedOut;
    assert_eq!(kind.as_str(), "timed_out");
}

#[test]
fn a_cache_with_a_kind_added_later_is_read_and_written_back() {
    let text = r#"{"schema_version":2,"entries":{},"exhausted_offers":{"a":{"until_epoch":2,"observed_epoch":1,"reason":"moved_away"}}}"#;
    let cache: caio::CacheFile = serde_json::from_str(text).unwrap();
    assert_eq!(cache.exhausted_offers["a"].reason.as_str(), "other");
    assert_eq!(serde_json::to_string(&cache).unwrap(), text);
}
