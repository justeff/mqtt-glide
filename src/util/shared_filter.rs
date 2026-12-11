//! Shared-subscription topic helper (`$share/{group}/{topic}`).

use thiserror::Error;

/// ShareName validation failure ([MQTT-4.8.2-1], [MQTT-4.8.2-2]).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ShareNameError {
    /// ShareName must contain at least one character.
    #[error("share name must not be empty")]
    Empty,
    /// ShareName must not contain `/`, `+`, `#`, U+0000, control characters or non-characters.
    #[error("share name must not contain '/', '+', '#', U+0000, control characters or non-characters")]
    InvalidCharacter,
}

/// Returns true when `filter` is a shared-subscription topic filter (`$share/...`).
pub fn is_shared_subscription_filter(filter: &str) -> bool {
    filter.starts_with("$share/")
}

/// Validates a ShareName segment for [`shared_filter`] ([MQTT-4.8.2-1], [MQTT-4.8.2-2]).
pub fn validate_share_name(name: &str) -> Result<(), ShareNameError> {
    if name.is_empty() {
        return Err(ShareNameError::Empty);
    }
    // `/`, `+`, `#` ([MQTT-4.8.2-2]); U+0000, controls and non-characters ([MQTT-1.5.4-2], §1.5.4).
    if name.contains(['/', '+', '#']) || crate::codec::utf8_disallowed(name) {
        return Err(ShareNameError::InvalidCharacter);
    }
    Ok(())
}

/// Splits a shared subscription filter `$share/{ShareName}/{filter}` (§4.8.2) into its share
/// name and the filter it subscribes to; any other filter has no share name. Checks nothing.
pub(crate) fn split_shared(filter: &str) -> (Option<&str>, &str) {
    match filter.strip_prefix("$share/") {
        Some(rest) => match rest.split_once('/') {
            Some((name, topic)) => (Some(name), topic),
            None => (Some(rest), ""),
        },
        None => (None, filter),
    }
}

/// The share name of `filter`, or why it cannot be subscribed to: the Topic Filter rules
/// ([MQTT-4.7.1-1], [MQTT-4.7.1-2], [MQTT-4.7.3-1], §1.5.4) and, for a shared subscription,
/// [MQTT-4.8.2-1] and [MQTT-4.8.2-2].
pub(crate) fn check_topic_filter(filter: &str) -> Result<Option<&str>, crate::ErrorDetail> {
    if filter.is_empty() {
        return Err("topic filter must be at least one character".into());
    }
    if crate::codec::topic_filter_bytes_invalid(filter.as_bytes()) || crate::codec::utf8_disallowed(filter) {
        return Err("topic filter does not meet MQTT topic filter rules".into());
    }
    let (share, topic) = split_shared(filter);
    if let Some(name) = share {
        validate_share_name(name).map_err(crate::ErrorDetail::from_error)?;
        if topic.is_empty() {
            return Err("shared filter must be $share/{ShareName}/{TopicFilter}".into());
        }
    }
    Ok(share)
}

/// Builds an MQTT 5 shared-subscription filter string.
///
/// Format: `$share/{group}/{topic}`.
/// Callers pass the result as a normal topic filter to [`crate::MqttClient::subscribe`].
///
/// # Errors
///
/// Returns [`ShareNameError`] when `group` is not a valid ShareName ([MQTT-4.8.2-1], [MQTT-4.8.2-2]).
///
/// # Examples
///
/// ```
/// use mqtt_glide::shared_filter;
///
/// assert_eq!(
///     shared_filter("sensors", "system/lifecycle/connected/+/+").expect("valid"),
///     "$share/sensors/system/lifecycle/connected/+/+"
/// );
/// assert!(shared_filter("a/b", "t").is_err());
/// ```
pub fn shared_filter(group: &str, topic: &str) -> Result<String, ShareNameError> {
    validate_share_name(group)?;
    Ok(format!("$share/{group}/{topic}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    /// `$share/{group}/{topic}`, with the topic's wildcards kept as they are.
    #[rstest]
    #[case::lifecycle(
        "my-group",
        "system/lifecycle/connected/+/+",
        "$share/my-group/system/lifecycle/connected/+/+"
    )]
    #[case::wildcards("g", "a/+/b/#", "$share/g/a/+/b/#")]
    fn shared_filter_prepends_share_prefix(#[case] group: &str, #[case] topic: &str, #[case] expected: &str) {
        assert_eq!(shared_filter(group, topic).expect("valid"), expected);
    }

    /// [MQTT-4.8.2-1] A ShareName is at least one character long.
    #[test]
    fn validate_share_name_rejects_empty() {
        assert_eq!(validate_share_name(""), Err(ShareNameError::Empty));
    }

    /// [MQTT-1.5.4-2] No U+0000 in a UTF-8 string.
    #[test]
    fn validate_share_name_rejects_nul() {
        assert_eq!(validate_share_name("a\0b"), Err(ShareNameError::InvalidCharacter));
    }

    /// [MQTT-4.8.2-2] A ShareName never contains `/`, `+` or `#`.
    #[rstest]
    #[case::slash("a/b")]
    #[case::plus("a+b")]
    #[case::hash("a#b")]
    #[case::leading_slash("/x")]
    #[case::leading_plus("+g")]
    #[case::leading_hash("#g")]
    fn validate_share_name_rejects_slash_plus_hash(#[case] bad: &str) {
        assert_eq!(
            validate_share_name(bad),
            Err(ShareNameError::InvalidCharacter),
            "expected reject for {bad:?}"
        );
    }

    #[test]
    fn validate_share_name_accepts_alphanumeric() {
        assert!(validate_share_name("sensors").is_ok());
        assert!(validate_share_name("my-group").is_ok());
    }

    #[test]
    fn is_shared_subscription_filter_detects_prefix() {
        assert!(is_shared_subscription_filter("$share/g/t"));
        assert!(!is_shared_subscription_filter("t/1"));
    }
}
