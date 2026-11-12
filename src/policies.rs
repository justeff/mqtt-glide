//! The default [`ReconnectPolicy`](crate::ReconnectPolicy): exponential backoff with jitter.

use std::time::Duration;

use crate::client::{ReconnectContext, ReconnectPolicy};
use crate::codec::{ConnectAckReason, DisconnectReasonCode};
use crate::error::{AuthError, ConnectionOutcome, TransportError};

/// First reconnect delay of [`StandardReconnectPolicy::default`].
pub const DEFAULT_FIRST_DELAY: Duration = Duration::from_secs(1);

/// Longest reconnect delay of [`StandardReconnectPolicy::default`].
pub const DEFAULT_MAX_DELAY: Duration = Duration::from_secs(30);

/// 407s in a row after which a proxy stops the driver: the proxy credentials are fixed, and
/// every attempt is one more failed login on an account that may lock.
const PROXY_AUTH_ATTEMPTS: u32 = 3;

/// Shortest first delay [`StandardReconnectPolicy::backoff`] accepts: a zero would never grow.
const MIN_FIRST_DELAY: Duration = Duration::from_millis(1);

/// Exponential backoff with jitter: the [`ClientBuilder`](crate::ClientBuilder) default.
///
/// The delay doubles with each attempt in a row that failed, from the first delay up to the
/// maximum, and a random half of it is waited, so clients that lost the same broker do not
/// redial it in lockstep. A session that stayed up for the maximum delay, at most 30 s
/// ([`ReconnectPolicy::stable_after`]), ends the streak: the next failure starts again from
/// the first delay.
///
/// | Outcome | Delay |
/// |---|---|
/// | shutdown, a fatal error ([`ConnectionOutcome::Fatal`]); an HTTP proxy's third 407 in a row | none: the driver stops |
/// | the end of a session that stayed up for the maximum delay, at most 30 s (transport) | a random part of the first delay |
/// | DISCONNECT 0x8E Session taken over or 0x9F Connection rate exceeded; CONNACK 0x8A Banned, 0x8C Bad authentication method, 0x97 Quota exceeded or 0x9F; an HTTP proxy's 407 before that | half to all of the maximum |
/// | anything else: transport, protocol, auth, other refusals | half to all of first × 2^(attempt − 1), at most the maximum |
///
/// With the defaults (1 s, 30 s) a broker that stays down is dialled after about 1, 2, 4, 8
/// and 16 s, then every 15 to 30 s. After a session takeover the client waits rather than
/// taking the session straight back, which would start the two clients trading it. A session
/// ended by DISCONNECT 0x89 Server busy, 0x96 Message rate too high or 0x97 Quota exceeded
/// is not redialled at once, however long it lasted.
///
/// The policy holds no state (the driver counts the attempts, see [`ReconnectContext`]), so
/// one value can serve any number of clients. For other rules implement
/// [`ReconnectPolicy`](crate::ReconnectPolicy).
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use mqtt_glide::{ClientBuilder, StandardReconnectPolicy};
///
/// let builder = ClientBuilder::new("mqtt://127.0.0.1:1883")
///     .expect("valid URL")
///     .reconnect(StandardReconnectPolicy::backoff(Duration::from_millis(500), Duration::from_secs(60)));
/// # drop(builder);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StandardReconnectPolicy {
    first_delay: Duration,
    max_delay: Duration,
}

impl Default for StandardReconnectPolicy {
    fn default() -> Self {
        Self::backoff(DEFAULT_FIRST_DELAY, DEFAULT_MAX_DELAY)
    }
}

impl StandardReconnectPolicy {
    /// Backoff from `first_delay` (at least 1 ms) up to `max_delay` (at least `first_delay`).
    pub const fn backoff(first_delay: Duration, max_delay: Duration) -> Self {
        let first_delay = if first_delay.as_nanos() < MIN_FIRST_DELAY.as_nanos() {
            MIN_FIRST_DELAY
        } else {
            first_delay
        };
        let max_delay = if max_delay.as_nanos() < first_delay.as_nanos() {
            first_delay
        } else {
            max_delay
        };
        Self { first_delay, max_delay }
    }

    /// [`ReconnectPolicy::delay_after`] with the random draw (in `0.0..=1.0`) given.
    fn delay_with(&self, outcome: &ConnectionOutcome, ctx: &ReconnectContext, random: f64) -> Option<Duration> {
        match outcome {
            ConnectionOutcome::Shutdown(_) | ConnectionOutcome::Application(_) => None,
            ConnectionOutcome::Transport(TransportError::ProxyRefused { status: 407, .. })
                if ctx.same_in_row >= PROXY_AUTH_ATTEMPTS =>
            {
                None
            }
            _ if asks_to_wait_long(outcome, ctx) => Some(self.max_delay.mul_f64(0.5 + random / 2.0)),
            ConnectionOutcome::Transport(error)
                if !ends_busy(error) && ctx.session_lasted.is_some_and(|lasted| lasted >= self.stable_after()) =>
            {
                Some(self.first_delay.mul_f64(random))
            }
            _ => {
                let doublings = ctx.attempt.saturating_sub(1).min(31);
                let ceiling = self.first_delay.saturating_mul(1 << doublings).min(self.max_delay);
                Some(ceiling.mul_f64(0.5 + random / 2.0))
            }
        }
    }
}

/// The broker refused or ended the connection for a reason more attempts make worse, or that
/// only the other side can fix.
fn asks_to_wait_long(outcome: &ConnectionOutcome, ctx: &ReconnectContext) -> bool {
    match outcome {
        // A CONNECT refused for its method; after a DISCONNECT (a refused re-authentication) a
        // fresh CONNECT may still pass.
        ConnectionOutcome::Auth(AuthError::BadAuthenticationMethod) => ctx.session_lasted.is_none(),
        ConnectionOutcome::Transport(TransportError::BrokerDisconnect { reason, .. }) => matches!(
            reason,
            DisconnectReasonCode::SessionTakenOver | DisconnectReasonCode::ConnectionRateExceeded
        ),
        ConnectionOutcome::Transport(TransportError::ConnectRefused { reason, .. }) => matches!(
            reason,
            ConnectAckReason::Banned | ConnectAckReason::QuotaExceeded | ConnectAckReason::ConnectionRateExceeded
        ),
        ConnectionOutcome::Transport(TransportError::ProxyRefused { status, .. }) => *status == 407,
        _ => false,
    }
}

/// The broker ended the session because it is loaded, so a fast redial is no help.
/// DISCONNECT 0x97 is not a long wait: the driver gives up a publish the broker keeps
/// refusing that way after a few connections, which a long wait would hold up.
fn ends_busy(error: &TransportError) -> bool {
    matches!(
        error,
        TransportError::BrokerDisconnect {
            reason: DisconnectReasonCode::ServerBusy
                | DisconnectReasonCode::MessageRateTooHigh
                | DisconnectReasonCode::QuotaExceeded,
            ..
        }
    )
}

impl ReconnectPolicy for StandardReconnectPolicy {
    fn delay_after(&self, outcome: &ConnectionOutcome, ctx: &ReconnectContext) -> Option<Duration> {
        self.delay_with(outcome, ctx, crate::util::random_unit())
    }

    fn stable_after(&self) -> Duration {
        self.max_delay.min(DEFAULT_MAX_DELAY)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{AppError, AuthError, ProtocolError, ShutdownError};
    use rstest::rstest;

    const FIRST: Duration = Duration::from_secs(1);
    const MAX: Duration = Duration::from_secs(30);

    fn policy() -> StandardReconnectPolicy {
        StandardReconnectPolicy::backoff(FIRST, MAX)
    }

    fn transport() -> ConnectionOutcome {
        ConnectionOutcome::Transport(TransportError::Connection("reset".into()))
    }

    fn protocol() -> ConnectionOutcome {
        ConnectionOutcome::Protocol(ProtocolError::Violation("disconnect".into()))
    }

    fn auth() -> ConnectionOutcome {
        ConnectionOutcome::Auth(AuthError::NotAuthorized)
    }

    fn broker_disconnect(reason: DisconnectReasonCode) -> ConnectionOutcome {
        ConnectionOutcome::Transport(TransportError::BrokerDisconnect {
            reason,
            reason_string: None,
            server_reference: None,
        })
    }

    fn refused(reason: ConnectAckReason) -> ConnectionOutcome {
        ConnectionOutcome::Transport(TransportError::ConnectRefused {
            reason,
            reason_string: None,
            server_reference: None,
        })
    }

    fn proxy_refused(status: u16) -> ConnectionOutcome {
        ConnectionOutcome::Transport(TransportError::ProxyRefused {
            status,
            status_line: format!("HTTP/1.1 {status} Refused"),
        })
    }

    /// The delay window `[low, high]` of `outcome` at `attempt`, after a session of `lasted`.
    fn window(outcome: &ConnectionOutcome, attempt: u32, lasted: Option<Duration>) -> (Duration, Duration) {
        let ctx = ReconnectContext::new(attempt, lasted);
        let low = policy().delay_with(outcome, &ctx, 0.0).expect("retry");
        let high = policy().delay_with(outcome, &ctx, 1.0).expect("retry");
        (low, high)
    }

    fn secs(low: f64, high: f64) -> (Duration, Duration) {
        (Duration::from_secs_f64(low), Duration::from_secs_f64(high))
    }

    /// A proxy that refuses the credentials is asked twice more, slowly, then left alone; the
    /// refusals count from the first, not the failures before it (a proxy restart, say).
    #[test]
    fn a_proxy_refusing_the_credentials_stops_the_driver_on_its_third_refusal() {
        assert_eq!(window(&proxy_refused(407), 2, None), secs(15.0, 30.0));
        for (attempt, refusals, stops) in [(3, 3, true), (40, 3, true), (5, 1, false), (5, 2, false)] {
            let ctx = ReconnectContext::new(attempt, None).same_in_row(refusals);
            let delay = policy().delay_after(&proxy_refused(407), &ctx);
            assert_eq!(delay.is_none(), stops, "{attempt}/{refusals}");
        }
    }

    #[test]
    fn shutdown_and_app_stop_reconnect() {
        let ctx = ReconnectContext::new(1, None);
        for outcome in [
            ConnectionOutcome::Shutdown(ShutdownError::Requested),
            ConnectionOutcome::Application(AppError::InboundSinkClosed),
        ] {
            assert_eq!(policy().delay_after(&outcome, &ctx), None, "{outcome:?}");
        }
    }

    /// Transport, protocol and auth failures double from the first delay to the maximum, of
    /// which a random half is waited.
    #[rstest]
    #[case::first(1, (0.5, 1.0))]
    #[case::second(2, (1.0, 2.0))]
    #[case::fifth(5, (8.0, 16.0))]
    #[case::capped(6, (15.0, 30.0))]
    #[case::far(40, (15.0, 30.0))]
    #[case::saturated(u32::MAX, (15.0, 30.0))]
    #[case::hand_built_zero(0, (0.5, 1.0))]
    fn failures_back_off_exponentially(#[case] attempt: u32, #[case] expected: (f64, f64)) {
        for outcome in [
            transport(),
            protocol(),
            auth(),
            refused(ConnectAckReason::ServerBusy),
            proxy_refused(403),
            proxy_refused(502),
        ] {
            assert_eq!(
                window(&outcome, attempt, None),
                secs(expected.0, expected.1),
                "{outcome:?}"
            );
        }
    }

    /// The delay keeps doubling up to the maximum, however far that is from the first delay.
    #[test]
    fn a_short_first_delay_still_climbs_to_a_long_maximum() {
        let policy = StandardReconnectPolicy::backoff(Duration::from_millis(1), Duration::from_secs(300));
        for attempt in [20, 40, u32::MAX] {
            let ctx = ReconnectContext::new(attempt, None);
            let delay = policy.delay_with(&transport(), &ctx, 1.0).expect("retry");
            assert_eq!(delay, Duration::from_secs(300), "attempt {attempt}");
        }
    }

    /// With a long maximum, a session that held 30 s still ends the streak and is redialled
    /// soon: a link that drops every few minutes does not climb to the maximum.
    #[test]
    fn a_long_maximum_still_counts_30_seconds_as_stable() {
        let policy = StandardReconnectPolicy::backoff(Duration::from_secs(3), Duration::from_secs(300));
        assert_eq!(policy.stable_after(), Duration::from_secs(30));
        let ctx = ReconnectContext::new(8, Some(Duration::from_secs(30)));
        let delay = policy.delay_with(&transport(), &ctx, 1.0).expect("retry");
        assert_eq!(delay, Duration::from_secs(3));
    }

    /// A transport loss after a session that lasted the maximum delay is redialled within
    /// the first delay; a shorter session, or a protocol or auth ending, is not.
    #[test]
    fn a_stable_session_is_redialled_soon() {
        assert_eq!(window(&transport(), 1, Some(MAX)), secs(0.0, 1.0));
        assert_eq!(
            window(&transport(), 1, Some(MAX - Duration::from_millis(1))),
            secs(0.5, 1.0)
        );
        assert_eq!(window(&protocol(), 1, Some(MAX)), secs(0.5, 1.0));
        assert_eq!(window(&auth(), 1, Some(MAX)), secs(0.5, 1.0));
        for busy in [
            DisconnectReasonCode::ServerBusy,
            DisconnectReasonCode::MessageRateTooHigh,
            DisconnectReasonCode::QuotaExceeded,
        ] {
            assert_eq!(
                window(&broker_disconnect(busy), 1, Some(MAX)),
                secs(0.5, 1.0),
                "{busy:?}"
            );
        }
        assert_eq!(
            window(
                &broker_disconnect(DisconnectReasonCode::ServerShuttingDown),
                1,
                Some(MAX)
            ),
            secs(0.0, 1.0)
        );
    }

    /// Takeover, rate limits, quota and bans wait half to all of the maximum from the first
    /// attempt, however long the session was up.
    #[rstest]
    #[case::taken_over(broker_disconnect(DisconnectReasonCode::SessionTakenOver))]
    #[case::rate_disconnect(broker_disconnect(DisconnectReasonCode::ConnectionRateExceeded))]
    #[case::banned(refused(ConnectAckReason::Banned))]
    #[case::quota(refused(ConnectAckReason::QuotaExceeded))]
    #[case::rate_refused(refused(ConnectAckReason::ConnectionRateExceeded))]
    #[case::proxy_credentials(proxy_refused(407))]
    fn the_broker_asks_for_a_long_wait(#[case] outcome: ConnectionOutcome) {
        assert_eq!(window(&outcome, 1, None), secs(15.0, 30.0));
        assert_eq!(window(&outcome, 1, Some(Duration::from_secs(3600))), secs(15.0, 30.0));
    }

    /// A CONNECT refused for its authentication method waits long; a session the broker ended
    /// with 0x8C (a refused re-authentication) is redialled as usual.
    #[test]
    fn a_refused_authentication_method_waits_long_only_when_connecting() {
        let outcome = ConnectionOutcome::Auth(AuthError::BadAuthenticationMethod);
        assert_eq!(window(&outcome, 1, None), secs(15.0, 30.0));
        assert_eq!(window(&outcome, 1, Some(MAX)), secs(0.5, 1.0));
    }

    #[test]
    fn backoff_clamps_its_bounds() {
        let zero = StandardReconnectPolicy::backoff(Duration::ZERO, Duration::ZERO);
        assert_eq!((zero.first_delay, zero.max_delay), (MIN_FIRST_DELAY, MIN_FIRST_DELAY));
        let inverted = StandardReconnectPolicy::backoff(Duration::from_secs(5), Duration::from_secs(1));
        assert_eq!(inverted.max_delay, Duration::from_secs(5));
        assert_eq!(
            StandardReconnectPolicy::default(),
            StandardReconnectPolicy::backoff(FIRST, MAX)
        );
        assert_eq!(policy().stable_after(), MAX);
    }

    /// The real draw stays inside the window and is not constant.
    #[test]
    fn jitter_spreads_inside_the_window() {
        let ctx = ReconnectContext::new(3, None);
        let delays: Vec<_> = (0..1000)
            .map(|_| policy().delay_after(&transport(), &ctx).expect("retry"))
            .collect();
        let (low, high) = window(&transport(), 3, None);
        assert!(delays.iter().all(|delay| (low..=high).contains(delay)), "{delays:?}");
        assert!(delays.iter().any(|delay| *delay != delays[0]), "no jitter");
    }
}
