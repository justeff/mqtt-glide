//! MQTT 5 Tokio client.
//!
//! Application-facing types live at the crate root; the wire codec (packet types, framing,
//! encode helpers) is internal. Connection options, error
//! types, credential/reconnect hooks, and the [`connect`] entry point define the
//! public application contract. For a higher-level connect path with defaults, see
//! [`ClientBuilder`]. Session I/O is driven by [`Connection::run`], backed by the
//! internal connection read/write loops.
//!
//! # TLS crypto provider
//!
//! TLS uses rustls. Enable at least one Cargo feature:
//!
//! - `tls-rustls-aws-lc` (default) — rustls + aws-lc-rs
//! - `tls-rustls-ring` — rustls + ring
//!
//! With both enabled (another crate in the build left the default on, or `--all-features`),
//! ring is used: it is only ever enabled on purpose. The client builds its `ClientConfig` with
//! that provider explicitly (`builder_with_provider`), so MQTT TLS does not depend on a
//! process-global rustls default. To build without aws-lc-rs, use
//! `mqtt-glide = { ..., default-features = false, features = ["tls-rustls-ring"] }`.
//!
//! # Other features
//!
//! - `websocket`: `ws://` / `wss://` broker URLs (MQTT over WebSocket).
//! - `testing`: the in-process `testing::TestBroker` and `testing::FaultProxy` for tests of
//!   applications; meant for `[dev-dependencies]`.
//! - `stats`: `MqttClient::stats` returns counters of what the connection did.
//! - `flume`: `InboundSink` for `flume::Sender<InboundMessage>`; ties your build to flume 0.12.
//! - `async-channel`: `InboundSink` for `async_channel::Sender<InboundMessage>`; ties your build
//!   to async-channel 2.
//!
//! # Stability
//!
//! Everything documented here follows Semantic Versioning. Features whose names start with
//! `__` (`__internals`, `__bench`) are not: they exist for the crate's own tests, benches and
//! fuzz target, and what they expose can change or disappear in any release.
//!
//! Crate overview: see the [repository README](https://github.com/justeff/mqtt-glide).
//! Spec coverage: `CONFORMANCE.md` in the repository.
#![doc(
    html_logo_url = "https://raw.githubusercontent.com/justeff/mqtt-glide/main/assets/icon.svg",
    html_favicon_url = "https://raw.githubusercontent.com/justeff/mqtt-glide/main/assets/icon.svg"
)]
// The library alone; tests, benches and examples may unwrap and print (clippy.toml).
#![warn(missing_docs, missing_debug_implementations, unreachable_pub)]
#![warn(
    clippy::dbg_macro,
    clippy::expect_used,
    clippy::print_stderr,
    clippy::print_stdout,
    clippy::todo,
    clippy::unimplemented,
    clippy::unwrap_used
)]

#[cfg(not(any(feature = "tls-rustls-aws-lc", feature = "tls-rustls-ring")))]
compile_error!("enable `tls-rustls-aws-lc` or `tls-rustls-ring`");

/// An [`ErrorDetail`] described by `format!` arguments.
macro_rules! detail {
    ($($arg:tt)*) => {
        $crate::ErrorDetail::from(format!($($arg)*))
    };
}

mod ack;
mod auth;
pub mod builder;
mod client;
// The wire layer is internal; `__internals` opens it for the crate's own tests, benches
// and fuzz target only.
#[cfg(feature = "__internals")]
#[doc(hidden)]
pub mod codec;
#[cfg(not(feature = "__internals"))]
#[allow(unreachable_pub, reason = "public with the __internals feature")]
mod codec;
#[cfg(feature = "__internals")]
#[doc(hidden)]
pub mod connection;
#[cfg(not(feature = "__internals"))]
#[allow(unreachable_pub, reason = "public with the __internals feature")]
mod connection;
mod error;
mod inbound_sink;
mod options;
mod policies;
mod publish;
mod publish_window;
mod request;
mod stats;
#[cfg(test)]
mod test_util;
#[cfg(feature = "testing")]
pub mod testing;
mod tls;
mod util;

// The byte types in this API (`Bytes` payloads, `ByteString` topics), at the versions it uses.
pub use bytes;
pub use bytestring;
pub use client::{
    AnonymousCredentials, ClientBuilder, CredentialsProvider, MqttClient, NoReconnect, Password, Publish,
    PublishBuilder, PublishCompletion, PublishWindow, ReconnectContext, ReconnectPolicy, StaticCredentials,
    Subscription, connect,
};
// Application-facing message and option types. Wire-level packet types, the codec and the
// encode helpers stay internal.
pub use ack::{
    Delivery, PublishError, PublishRejection, PublishResponse, RefusedSubscription, SubscribeResponse,
    UnsubscribeResponse,
};
pub use auth::{AuthExchange, Authenticator};
pub use codec::{
    ConnectAckReason, DisconnectReason, InboundMessage, Properties, PublishAckReason, PublishMessage,
    PublishProperties, QoS, RetainHandling, SubscribeAckReason, SubscriptionOptions, UnknownCode, UnsubscribeAckReason,
    UserProperties, UserProperty, WillMessage,
};
pub use connection::{Connection, LifecycleHook, NoopLifecycle, SessionParams, SessionPhase};
pub use error::{
    AuthError, Awaited, BackpressureKind, ClientError, ConnectError, ConnectionOutcome, ErrorDetail, FatalError,
    ProtocolError, ShutdownError, TransportError,
};
pub use inbound_sink::{InboundSink, InboundSinkClosed, InboundTrySendError, OnInboundSink};
pub use options::{
    ConnectOptions, DEFAULT_ACK_STALL_TIMEOUT, DEFAULT_ACK_TIMEOUT, DEFAULT_COMMAND_CHANNEL_CAPACITY,
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_GRACEFUL_DISCONNECT_TIMEOUT, DEFAULT_MAX_PACKET_SIZE, DEFAULT_RECEIVE_MAXIMUM,
    TcpKeepalive,
};
pub use policies::{DEFAULT_FIRST_DELAY, DEFAULT_MAX_DELAY, StandardReconnectPolicy};
pub use request::{DEFAULT_REQUEST_TIMEOUT, RequestBuilder, Requester};
#[cfg(feature = "stats")]
pub use stats::{ClientStats, ConnectionStats, InboundStats, OutboundStats};
pub use tls::{TlsConfig, TlsConfigError};
pub use util::{
    BrokerUrl, BrokerUrlError, ClientId, ClientIdError, HttpProxy, ShareNameError, is_shared_subscription_filter,
    shared_filter, topic_matches, validate_share_name,
};

// Compile README code samples as doctests (`cargo test --doc`).
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
mod readme_doctests {}

/// What the public API keeps open for later, checked from outside the crate.
///
/// The helpers' modules are internal, only the items are re-exported at the crate root:
///
/// ```compile_fail
/// use mqtt_glide::shared_filter::ShareNameError;
/// ```
///
/// ```
/// use mqtt_glide::{ShareNameError, shared_filter};
/// ```
///
/// The byte types in signatures come with the crate, at the version it was built with:
///
/// ```
/// let topic: mqtt_glide::bytestring::ByteString = "t".into();
/// let payload = mqtt_glide::bytes::Bytes::from_static(b"x");
/// let _ = mqtt_glide::Publish::new(topic, payload);
/// ```
///
/// `InboundMessage` and `WillMessage` may gain fields: they are built with `new`, then fields
/// or setters, not with a struct literal.
///
/// ```compile_fail
/// let _ = mqtt_glide::InboundMessage { retain: true, ..mqtt_glide::InboundMessage::new("t", "x") };
/// ```
///
/// ```compile_fail
/// let _ = mqtt_glide::WillMessage { retain: true, ..mqtt_glide::WillMessage::new("t", "x") };
/// ```
///
/// ```
/// let mut message = mqtt_glide::InboundMessage::new("t", "x");
/// message.retain = true;
/// let will = mqtt_glide::WillMessage::new("status", "offline").retain(true);
/// assert!(message.retain && will.retain);
/// ```
///
/// Every reason code answers `is_success()`:
///
/// ```
/// use mqtt_glide::{ConnectAckReason, DisconnectReason, PublishAckReason, SubscribeAckReason};
/// use mqtt_glide::UnsubscribeAckReason;
/// assert!(ConnectAckReason::Success.is_success());
/// assert!(!ConnectAckReason::NotAuthorized.is_success());
/// assert!(DisconnectReason::DisconnectWithWillMessage.is_success());
/// assert!(PublishAckReason::NoMatchingSubscribers.is_success());
/// assert!(!SubscribeAckReason::NotAuthorized.is_success());
/// assert!(UnsubscribeAckReason::NoSubscriptionExisted.is_success());
/// ```
///
/// The old names are gone:
///
/// ```compile_fail
/// let _ = mqtt_glide::DisconnectReasonCode::NormalDisconnection;
/// ```
///
/// ```compile_fail
/// let _ = mqtt_glide::SubscribeAckReason::GrantedQos1.is_granted();
/// ```
///
/// `ConnectOptions` is set through its setters; its fields are the client's own:
///
/// ```compile_fail
/// let options = mqtt_glide::ConnectOptions::new(mqtt_glide::BrokerUrl::parse("mqtt://localhost").unwrap());
/// let _ = options.keep_alive;
/// ```
///
/// ```
/// let options = mqtt_glide::ConnectOptions::new(mqtt_glide::BrokerUrl::parse("mqtt://localhost").unwrap())
///     .keep_alive(30);
/// let _ = format!("{options:?}");
/// ```
#[cfg(doctest)]
pub struct ApiGuards;

// The public handles stay unwind-safe (0.5.1 shipped them so). Checked by CI only: a dependency
// graph that enables tokio's `parking_lot` (ours with dev-dependencies, or a user's) takes it
// away, which must not fail anyone's build.
#[cfg(glide_unwind_check)]
const _: () = {
    fn unwind_safe<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
    let _ = unwind_safe::<MqttClient>;
    let _ = unwind_safe::<Requester>;
    let _ = unwind_safe::<PublishBuilder<'static>>;
    let _ = unwind_safe::<RequestBuilder<'static>>;
    let _ = unwind_safe::<ErrorDetail>;
    let _ = unwind_safe::<ClientError>;
    let _ = unwind_safe::<ConnectError>;
    let _ = unwind_safe::<ConnectionOutcome>;
    let _ = unwind_safe::<PublishError>;
    let _ = unwind_safe::<SessionPhase>;
    let _ = unwind_safe::<TlsConfigError>;
};
