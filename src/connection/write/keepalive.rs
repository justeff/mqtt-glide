//! Keep-alive PINGREQ timer for the write task.

use std::time::Duration;

/// Schedules automatic PINGREQ at the negotiated keep-alive interval.
///
/// The timer lives on the write task so probes continue while read is blocked on a full handoff.
pub(super) fn keep_alive_ping_timer(
    keep_alive: Duration,
    from: Option<tokio::time::Instant>,
) -> Option<tokio::time::Interval> {
    if keep_alive.is_zero() {
        return None;
    }
    let start = from.unwrap_or_else(tokio::time::Instant::now) + keep_alive;
    let mut timer = tokio::time::interval_at(start, keep_alive);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    Some(timer)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::keep_alive_ping_timer;

    /// Keep Alive counts from the client's last packet, the CONNECT (or an AUTH answer), not
    /// from the start of the session after the CONNACK.
    #[tokio::test(start_paused = true)]
    async fn the_first_ping_is_one_keep_alive_after_the_handshake_wrote() {
        let written = tokio::time::Instant::now();
        // The CONNACK took this long.
        tokio::time::sleep(Duration::from_secs(4)).await;
        let mut timer = keep_alive_ping_timer(Duration::from_secs(10), Some(written)).expect("keep alive on");
        timer.tick().await;
        assert_eq!(written.elapsed(), Duration::from_secs(10));
    }
}
