//! The error shapes this crate hands out are the ones `corbet-ai/caih` declares, so a consumer
//! of both passes them across without converting.

#[test]
fn error_kind_is_the_one_caih_declares() {
    let kind: caih::ErrorKind = cai_o::ErrorKind::TimedOut;
    assert_eq!(kind.as_str(), "timed_out");
}
