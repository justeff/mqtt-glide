//! Typed client errors (transport, protocol, auth, shutdown).
//!
//! Error classes: each category maps to a distinct reconnect or
//! shutdown reaction in the connection driver ([`crate::Connection`]).

use std::fmt;
use std::time::Duration;

use thiserror::Error;

/// Authentication failure (CONNACK NotAuthorized, credentials provider or authenticator error, etc.).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum AuthError {
    /// Broker rejected the supplied username or password, or the enhanced authentication; or an
    /// [`Authenticator`](crate::Authenticator) does not trust the broker.
    ///
    /// Triggers [`CredentialsProvider::invalidate`](crate::CredentialsProvider::invalidate) and
    /// [`Authenticator::invalidate`](crate::Authenticator::invalidate) on connect and active session end.
    #[error("broker rejected credentials")]
    NotAuthorized,
    /// Credentials could not be obtained from the provider, or an
    /// [`Authenticator`](crate::Authenticator) could not compute its data (transient upstream failure).
    ///
    /// Does **not** invalidate cached credentials; the reconnect policy decides whether to try
    /// again.
    #[error("credentials provider failed: {0}")]
    Provider(ErrorDetail),
    /// The broker does not accept the [`Authenticator`](crate::Authenticator)'s method (CONNACK
    /// or DISCONNECT 0x8C Bad authentication method). Does not invalidate credentials: other
    /// ones would not help.
    #[error("broker does not accept the authentication method")]
    BadAuthenticationMethod,
}

/// Transport-level failure (TCP, TLS, DNS), or the broker refusing or ending the connection.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum TransportError {
    /// The TCP connection could not be established or was reset.
    #[error("connection failed: {0}")]
    Connection(ErrorDetail),
    /// The broker refused the connection: a CONNACK with a reason code of 0x80 or above
    /// (§3.2.2.2) other than an authentication failure ([`ConnectionOutcome::Auth`]), for
    /// example 0x88 Server unavailable, 0x89 Server busy, 0x8A Banned or 0x9F Connection rate
    /// exceeded.
    #[error(
        "broker refused the connection: {reason:?}{}",
        crate::connection::broker_detail(reason_string.as_deref(), server_reference.as_deref())
    )]
    #[non_exhaustive]
    ConnectRefused {
        /// CONNACK Reason Code.
        reason: crate::codec::ConnectAckReason,
        /// Broker's diagnostic text, if it sent one.
        reason_string: Option<bytestring::ByteString>,
        /// Server Reference, if the broker named another server.
        server_reference: Option<bytestring::ByteString>,
    },
    /// The broker ended the connection with a DISCONNECT (§3.14) whose reason is neither an
    /// authentication failure ([`ConnectionOutcome::Auth`]) nor a protocol error
    /// ([`ConnectionOutcome::Protocol`]): for example 0x8B Server shutting down, 0x89 Server
    /// busy or 0x8E Session taken over (another client connected with this Client
    /// Identifier).
    #[error(
        "broker DISCONNECT: {reason:?}{}",
        crate::connection::broker_detail(reason_string.as_deref(), server_reference.as_deref())
    )]
    #[non_exhaustive]
    BrokerDisconnect {
        /// DISCONNECT Reason Code.
        reason: crate::codec::DisconnectReason,
        /// Broker's diagnostic text, if it sent one.
        reason_string: Option<bytestring::ByteString>,
        /// Server Reference, if the broker named another server.
        server_reference: Option<bytestring::ByteString>,
    },
    /// TLS handshake or certificate validation failed.
    #[error("tls error: {0}")]
    Tls(ErrorDetail),
    /// The connection was open but the broker did not answer: no reply to what the client
    /// was waiting for came within `after`, while the client itself kept up. The client ends
    /// such a connection and reconnects.
    #[error("broker unresponsive: {awaited} not received within {after:?}")]
    #[non_exhaustive]
    Unresponsive {
        /// What the client waited for.
        awaited: Awaited,
        /// How long it waited.
        after: Duration,
    },
    /// The HTTP proxy ([`ConnectOptions::http_proxy`](crate::ConnectOptions::http_proxy))
    /// refused the tunnel to the broker, for example 407 Proxy Authentication Required.
    #[error("HTTP proxy refused the tunnel: {status_line}")]
    #[non_exhaustive]
    ProxyRefused {
        /// HTTP status of the proxy's answer.
        status: u16,
        /// Its status line, shortened and with control characters escaped.
        status_line: String,
    },
}

/// What an unresponsive broker did not send ([`TransportError::Unresponsive`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Awaited {
    /// A PINGRESP, or any other packet, after a PINGREQ (Keep Alive, §3.1.2.10).
    PingResp,
    /// Room in the socket: the broker stopped reading, so nothing the client wrote left it.
    WriteProgress,
    /// The PUBACK of the oldest QoS 1 publish in flight
    /// ([`ConnectOptions::ack_stall_timeout`](crate::ConnectOptions::ack_stall_timeout)).
    PubAck,
    /// The SUBACK of a SUBSCRIBE.
    SubAck,
    /// The UNSUBACK of an UNSUBSCRIBE.
    UnsubAck,
}

impl fmt::Display for Awaited {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::PingResp => "PINGRESP",
            Self::WriteProgress => "write progress",
            Self::PubAck => "PUBACK",
            Self::SubAck => "SUBACK",
            Self::UnsubAck => "UNSUBACK",
        })
    }
}

/// MQTT protocol violation or unexpected control packet.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ProtocolError {
    /// A received frame could not be decoded.
    #[error("decode error: {0}")]
    Decode(ErrorDetail),
    /// An unexpected or disallowed packet was received.
    #[error("protocol violation: {0}")]
    Violation(ErrorDetail),
    /// Inbound Topic Alias is not supported (Topic Alias Maximum = 0).
    #[error("inbound topic alias is not supported")]
    TopicAliasNotSupported,
    /// The broker sent a QoS 1 PUBLISH while it was owed as many PUBACKs as the client's
    /// Receive Maximum allows ([MQTT-3.3.4-9]); the client disconnected with 0x93.
    #[error("broker exceeded the client's Receive Maximum")]
    ReceiveMaximumExceeded,
}

/// Application-level failure (inbound sink closed, command channel closed).
///
/// `#[non_exhaustive]`: new failure kinds can be added without a breaking release.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum AppError {
    /// The injectable [`crate::InboundSink`] was closed or disconnected.
    #[error("inbound sink closed")]
    InboundSinkClosed,
    /// The client command channel is no longer accepting work.
    #[error("client command channel closed")]
    CommandChannelClosed,
    /// Backpressure: a bounded resource is full; see [`BackpressureKind`] for which.
    #[error("backpressure: {0}")]
    Backpressure(BackpressureKind),
    /// An internal driver task panicked or failed to join.
    #[error("internal task failure: {0}")]
    TaskJoin(String),
    /// Internal invariant failure (for example a poisoned lock).
    ///
    /// Distinct from [`Self::TaskJoin`]: use this for shared-state corruption,
    /// not for tokio task join failures.
    #[error("internal error: {0}")]
    Internal(String),
    /// The broker answered Clean Start = 1 with Session Present = 1 ([MQTT-3.2.2-2]).
    ///
    /// Surfaces as [`ConnectionOutcome::Application`] so reconnect policies do not loop.
    #[error("{0}")]
    SessionPresentInconsistent(String),
    /// SUBSCRIBE was sent but no matching SUBACK arrived before the deadline.
    #[error("subscribe acknowledgement timed out after {0:?}")]
    SubscribeAckTimeout(Duration),
    /// UNSUBSCRIBE was sent but no matching UNSUBACK arrived before the deadline.
    #[error("unsubscribe acknowledgement timed out after {0:?}")]
    UnsubscribeAckTimeout(Duration),
    /// The publish did not complete before the deadline: no PUBACK arrived for QoS 1, or a
    /// QoS 0 publish was not written yet (it waited out a reconnect, say). The
    /// [`PublishError::delivery`](crate::PublishError::delivery) it comes with says which for
    /// QoS 1 (QoS 0: always `Unknown`); a publish that was not written by then never is.
    #[error("publish did not complete within {0:?}")]
    PublishTimeout(Duration),
    /// Caller request was invalid (e.g. empty subscribe filter list).
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    /// Outbound encode/write failed while handling a client command.
    #[error("send failed: {0}")]
    SendFailed(String),
    /// The connection ended while the request waited for its acknowledgement (or to be
    /// sent): it may or may not have reached the broker (for a publish,
    /// [`PublishError::delivery`](crate::PublishError::delivery) tells). Raised whichever side
    /// of the connection noticed the loss first.
    #[error("connection lost before acknowledgement")]
    ConnectionLost,
    /// Broker PUBACK completed the packet id with a non-success reason code (boxed: it
    /// carries the broker's Reason String and User Properties).
    #[error("publish rejected by broker: {0}")]
    PublishRejected(Box<crate::ack::PublishRejection>),
    /// A [`Requester`](crate::Requester) request got no response within its timeout.
    #[error("no response within {0:?}")]
    ResponseTimeout(Duration),
    /// No connection is up and [`ConnectOptions::fail_fast_when_disconnected`](crate::ConnectOptions::fail_fast_when_disconnected)
    /// is set, so the command was not queued for the next connection.
    #[error("not connected")]
    NotConnected,
    /// [`MqttClient::reauthenticate`](crate::MqttClient::reauthenticate) failed: the
    /// [`Authenticator`](crate::Authenticator) failed, or the broker refused the client. Except
    /// for a failure of [`Authenticator::start`](crate::Authenticator::start), before anything
    /// was sent, the connection was closed.
    #[error("re-authentication failed: {0}")]
    Auth(AuthError),
    /// [`MqttClient::reauthenticate`](crate::MqttClient::reauthenticate): the broker did not
    /// answer an AUTH within [`ConnectOptions::ack_timeout`](crate::ConnectOptions::ack_timeout),
    /// so the connection was closed.
    #[error("no answer to re-authentication within {0:?}")]
    ReauthenticationTimeout(Duration),
    /// [`MqttClient::shutdown`](crate::MqttClient::shutdown) was called: no new commands are
    /// accepted while the driver drains and disconnects.
    #[error("client is shutting down")]
    ShuttingDown,
    /// A QoS 1 publish of a resumed session was given up: the last three connections it was
    /// sent on ended with a broker DISCONNECT with this Reason Code before its `PUBACK`, while
    /// it was the oldest unacknowledged publish (the broker acknowledges in order, so the one
    /// it stopped at). Resending it would only repeat that; the publishes behind it go on.
    /// The broker may still have it ([`Delivery::Unknown`](crate::Delivery::Unknown)).
    #[error("publish given up: the broker disconnected with {0:?} each time it was sent")]
    PublishRefusedByDisconnect(crate::codec::DisconnectReason),
    /// A QoS 1 publish of a resumed session was given up: on the last three connections it was
    /// sent on, the broker did not acknowledge it within
    /// [`ConnectOptions::ack_stall_timeout`](crate::ConnectOptions::ack_stall_timeout) while
    /// it was the oldest unacknowledged publish. Resending it would only repeat that; the
    /// publishes behind it go on. The broker may still have it
    /// ([`Delivery::Unknown`](crate::Delivery::Unknown)).
    #[error("publish given up: the broker did not acknowledge it on three connections")]
    PublishUnanswered,
    /// [`MqttClient::requester`](crate::MqttClient::requester): the broker refused the
    /// subscription to the response topic, with its reason code and Reason String (boxed, as
    /// [`Self::PublishRejected`]: it is rare and would make every `ClientError` larger).
    #[error("subscription to {} refused by broker: {:?}", .0.filter, .0.reason)]
    SubscribeRefused(Box<crate::RefusedSubscription>),
    /// [`Requester::close`](crate::Requester::close): the broker refused to unsubscribe the
    /// response topic, so it keeps sending there; those messages now reach the inbound sink.
    #[error("unsubscribe refused by broker: {reason:?}")]
    #[non_exhaustive]
    UnsubscribeRefused {
        /// UNSUBACK reason code, e.g. [`UnsubscribeAckReason::NotAuthorized`](crate::UnsubscribeAckReason::NotAuthorized).
        reason: crate::codec::UnsubscribeAckReason,
        /// The broker's diagnostic text, if it sent one.
        reason_string: Option<bytestring::ByteString>,
    },
}

/// The details of an error: a description, the [`std::io::ErrorKind`] when an I/O error caused
/// it (also [`TimedOut`](std::io::ErrorKind::TimedOut) for a step that ran out of time), and the
/// error that caused it, if any.
///
/// Displays as its description, which already holds the cause's own text; the cause itself is
/// reachable with [`Self::get_ref`], for example to downcast to a `rustls::Error` (of the
/// rustls version this crate uses), and its [`source`](std::error::Error::source) continues the
/// chain, as [`std::io::Error`] does.
///
/// Two details are equal when kind and description are, whatever their causes.
///
/// Built from a text with `From<&str>` / `From<String>` (`TransportError::Connection("reset".into())`
/// to test a reconnect policy), or from an error with [`Self::from_error`] (a
/// [`CredentialsProvider`](crate::CredentialsProvider) that wraps the error of its token service).
#[derive(Debug, Clone)]
pub struct ErrorDetail {
    kind: Option<std::io::ErrorKind>,
    message: String,
    cause: Option<std::sync::Arc<dyn std::error::Error + Send + Sync>>,
}

// The cause is only ever read, through `source()`; without these, a `dyn Error` would take
// unwind safety from every error type of the crate (as `anyhow::Error` also declares).
impl std::panic::UnwindSafe for ErrorDetail {}
impl std::panic::RefUnwindSafe for ErrorDetail {}

impl ErrorDetail {
    /// A detail of `kind`, described by `message`, with no cause.
    pub(crate) fn new(kind: Option<std::io::ErrorKind>, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            cause: None,
        }
    }

    /// The detail of `error`: its text, and `error` as the cause (with its kind when it is an
    /// [`std::io::Error`]).
    pub fn from_error(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::caused_by(error.to_string(), error)
    }

    /// `cause`, described by `message`, which should hold the cause's text.
    pub(crate) fn caused_by(message: impl Into<String>, cause: impl std::error::Error + Send + Sync + 'static) -> Self {
        let kind = (&cause as &dyn std::error::Error)
            .downcast_ref::<std::io::Error>()
            .map(std::io::Error::kind);
        Self {
            kind,
            message: message.into(),
            cause: Some(std::sync::Arc::new(cause)),
        }
    }

    /// The kind of the I/O error behind it; `None` when no I/O error caused it (a proxy or
    /// WebSocket refusal, a connection closed before CONNACK).
    pub fn kind(&self) -> Option<std::io::ErrorKind> {
        self.kind
    }

    /// The description.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The error that caused it, if one did.
    pub fn get_ref(&self) -> Option<&(dyn std::error::Error + Send + Sync + 'static)> {
        self.cause.as_deref()
    }

    /// A step that ran out of time.
    pub(crate) fn timed_out(message: impl Into<String>) -> Self {
        Self::new(Some(std::io::ErrorKind::TimedOut), message)
    }
}

impl PartialEq for ErrorDetail {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind && self.message == other.message
    }
}

impl Eq for ErrorDetail {}

impl fmt::Display for ErrorDetail {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ErrorDetail {
    /// The cause's own source: the cause's text is already in the description.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause.as_ref()?.source()
    }
}

impl From<&str> for ErrorDetail {
    fn from(message: &str) -> Self {
        Self::new(None, message)
    }
}

impl From<String> for ErrorDetail {
    fn from(message: String) -> Self {
        Self::new(None, message)
    }
}

impl From<std::io::Error> for ErrorDetail {
    fn from(error: std::io::Error) -> Self {
        Self::from_error(error)
    }
}

/// What is full in an [`AppError::Backpressure`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BackpressureKind {
    /// The command queue to the connection is full
    /// ([`ConnectOptions::command_channel_capacity`](crate::ConnectOptions::command_channel_capacity)):
    /// at once for the `try_` calls, after the ack timeout for the others.
    CommandQueue,
    /// Every Packet Identifier the request needs is in use.
    PacketIdentifiers,
    /// Too many re-authentications are waiting for their answer already.
    Reauthentication,
}

impl fmt::Display for BackpressureKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::CommandQueue => "command queue full",
            Self::PacketIdentifiers => "no free packet identifier",
            Self::Reauthentication => "too many re-authentications waiting",
        })
    }
}

/// Graceful or requested shutdown.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ShutdownError {
    /// Shutdown was requested by the application.
    #[error("shutdown requested")]
    Requested,
    /// The driver was cancelled before completing graceful disconnect.
    #[error("shutdown cancelled")]
    Cancelled,
    /// The last [`MqttClient`](crate::MqttClient) handle was dropped (clones and
    /// [`Requester`](crate::Requester)s count), which shuts the driver down like
    /// [`MqttClient::shutdown`](crate::MqttClient::shutdown), except that a Will is still
    /// published (DISCONNECT 0x04).
    #[error("every client handle was dropped")]
    ClientDropped,
}

/// Outcome of a connection attempt or session end, fed to [`crate::ReconnectPolicy`].
///
/// Shares the same category taxonomy as [`ConnectError`] (auth / transport / protocol /
/// application / shutdown). Prefer this type for session-lifetime and reconnect decisions;
/// use [`ConnectError`] for the synchronous [`crate::connect`] precondition path.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ConnectionOutcome {
    /// Authentication failure — reconnect per policy; invalidate credentials only for
    /// [`AuthError::NotAuthorized`].
    #[error(transparent)]
    Auth(AuthError),
    /// Transport failure — reconnect per policy.
    #[error(transparent)]
    Transport(TransportError),
    /// Protocol error — disconnect and reconnect per policy.
    #[error(transparent)]
    Protocol(ProtocolError),
    /// Application-level failure — connection ends.
    #[error(transparent)]
    Application(AppError),
    /// Graceful shutdown — stop reconnecting.
    #[error(transparent)]
    Shutdown(ShutdownError),
}

impl ConnectionOutcome {
    /// Returns the error category name for logging and metrics.
    pub fn category(&self) -> &'static str {
        match self {
            Self::Auth(_) => "auth",
            Self::Transport(_) => "transport",
            Self::Protocol(_) => "protocol",
            // Keep `"app"` (not `"application"`) to avoid dashboard / metric churn.
            Self::Application(_) => "app",
            Self::Shutdown(_) => "shutdown",
        }
    }
}

/// Error returned by [`crate::connect`] when the initial session cannot be established.
///
/// Connect-time subset of the same category taxonomy as [`ConnectionOutcome`].
/// Variants mirror that enum so callers can match auth / transport / protocol /
/// application / shutdown uniformly; convert with [`From`] rather than duplicating
/// mapping logic.
///
/// [`crate::connect`] currently returns this only for synchronous preconditions
/// (for example a closed handoff); TCP + CONNECT/CONNACK failures surface later via
/// [`Connection::run`](crate::Connection::run) as [`ConnectionOutcome`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ConnectError {
    /// Authentication failed before or during CONNECT/CONNACK.
    #[error(transparent)]
    Auth(#[from] AuthError),
    /// Transport failure during connect.
    #[error(transparent)]
    Transport(#[from] TransportError),
    /// Protocol error during connect handshake.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
    /// Application precondition failed (for example closed handoff).
    #[error(transparent)]
    Application(#[from] AppError),
    /// Connect aborted by shutdown.
    #[error(transparent)]
    Shutdown(#[from] ShutdownError),
}

impl From<ConnectionOutcome> for ConnectError {
    fn from(outcome: ConnectionOutcome) -> Self {
        match outcome {
            ConnectionOutcome::Auth(error) => Self::Auth(error),
            ConnectionOutcome::Transport(error) => Self::Transport(error),
            ConnectionOutcome::Protocol(error) => Self::Protocol(error),
            ConnectionOutcome::Application(error) => Self::Application(error),
            ConnectionOutcome::Shutdown(error) => Self::Shutdown(error),
        }
    }
}

impl From<ConnectError> for ConnectionOutcome {
    fn from(error: ConnectError) -> Self {
        match error {
            ConnectError::Auth(error) => Self::Auth(error),
            ConnectError::Transport(error) => Self::Transport(error),
            ConnectError::Protocol(error) => Self::Protocol(error),
            ConnectError::Application(error) => Self::Application(error),
            ConnectError::Shutdown(error) => Self::Shutdown(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What callers of `run()` and `connect()` combine errors with: `?` into
    /// `Box<dyn Error>`, clone and compare.
    #[test]
    fn outcomes_are_errors_and_connect_errors_compare() {
        fn boxed(outcome: ConnectionOutcome) -> Box<dyn std::error::Error + Send + Sync> {
            Box::new(outcome)
        }
        let outcome = ConnectionOutcome::Shutdown(ShutdownError::Cancelled);
        assert_eq!(boxed(outcome.clone()).to_string(), outcome.to_string());
        let error = ConnectError::from(outcome);
        assert_eq!(error.clone(), error);
    }

    #[test]
    fn connection_outcome_categories() {
        assert_eq!(ConnectionOutcome::Auth(AuthError::NotAuthorized).category(), "auth");
        assert_eq!(
            ConnectionOutcome::Transport(TransportError::Connection("reset".into())).category(),
            "transport"
        );
        assert_eq!(
            ConnectionOutcome::Protocol(ProtocolError::TopicAliasNotSupported).category(),
            "protocol"
        );
        assert_eq!(
            ConnectionOutcome::Application(AppError::InboundSinkClosed).category(),
            "app"
        );
        assert_eq!(
            ConnectionOutcome::Shutdown(ShutdownError::Requested).category(),
            "shutdown"
        );
    }

    #[test]
    fn connect_error_round_trips_connection_outcome() {
        let outcome = ConnectionOutcome::Application(AppError::Internal("lock poisoned".into()));
        let connect: ConnectError = outcome.clone().into();
        assert!(matches!(
            &connect,
            ConnectError::Application(AppError::Internal(message)) if message == "lock poisoned"
        ));
        assert_eq!(ConnectionOutcome::from(connect), outcome);
    }

    /// A detail compares by kind and text only, takes the kind of an I/O cause, keeps the cause
    /// for a downcast and continues the chain with the cause's own source.
    #[test]
    fn an_error_detail_keeps_its_cause_out_of_equality() {
        #[derive(Debug, thiserror::Error)]
        #[error("outer: inner gone")]
        struct Outer(#[source] std::io::Error);

        let io = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset by peer");
        let detail = ErrorDetail::from(io);
        assert_eq!(detail.kind(), Some(std::io::ErrorKind::ConnectionReset));
        assert_eq!(
            detail,
            ErrorDetail::new(Some(std::io::ErrorKind::ConnectionReset), "reset by peer")
        );
        assert!(detail.get_ref().is_some_and(|cause| cause.is::<std::io::Error>()));
        assert!(
            std::error::Error::source(&detail).is_none(),
            "the cause's text is the description"
        );

        let wrapped = ErrorDetail::from_error(Outer(std::io::Error::other("inner gone")));
        assert_eq!(wrapped.message(), "outer: inner gone");
        assert_eq!(wrapped.kind(), None);
        let next = std::error::Error::source(&wrapped).expect("the cause's source");
        assert_eq!(next.to_string(), "inner gone");
    }
}
