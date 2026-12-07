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

#[cfg(not(any(feature = "tls-rustls-aws-lc", feature = "tls-rustls-ring")))]
compile_error!("enable `tls-rustls-aws-lc` or `tls-rustls-ring`");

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
mod codec;
#[cfg(feature = "__internals")]
#[doc(hidden)]
pub mod connection;
#[cfg(not(feature = "__internals"))]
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
    ConnectAckReason, DEFAULT_MAX_PACKET_SIZE, DisconnectReasonCode, InboundMessage, Properties, PublishAckReason,
    PublishMessage, PublishProperties, QoS, RetainHandling, SubscribeAckReason, SubscriptionOptions, UnknownCode,
    UnsubscribeAckReason, UserProperties, UserProperty, WillMessage,
};
pub use connection::{Connection, LifecycleHook, NoopLifecycle, SessionParams, SessionPhase};
pub use error::{
    AppError, AuthError, Awaited, ConnectError, ConnectionOutcome, ProtocolError, ShutdownError, TransportError,
};
pub use inbound_sink::{InboundSink, InboundSinkClosed, InboundTrySendError, OnInboundSink};
pub use options::{
    COMMAND_CHANNEL_CAPACITY, ConnectOptions, DEFAULT_ACK_STALL_TIMEOUT, DEFAULT_ACK_TIMEOUT, DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_GRACEFUL_DISCONNECT_TIMEOUT, DEFAULT_RECEIVE_MAXIMUM, TcpKeepalive,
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

/// Paths that must stay closed: the helpers' modules are internal, only the items are re-exported
/// at the crate root.
///
/// ```compile_fail
/// use mqtt_glide::shared_filter::ShareNameError;
/// ```
///
/// ```
/// use mqtt_glide::{ShareNameError, shared_filter};
/// ```
#[cfg(doctest)]
pub struct ClosedPaths;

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
};
