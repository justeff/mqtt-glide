//! An MQTT 5 client for Tokio: connect once, keep a cloneable [`MqttClient`] handle, and publish
//! and receive from your own tasks. A spawned driver owns the socket, keep-alive and
//! reconnects; there is no event loop to poll. Inbound QoS 1 messages are acknowledged only
//! after the [`InboundSink`] you provide has accepted them.
//!
//! ```no_run
//! use mqtt_glide::{ClientBuilder, InboundMessage, QoS};
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
//! let (tx, mut rx) = tokio::sync::mpsc::channel::<InboundMessage>(1024);
//! let client = ClientBuilder::new("mqtt://127.0.0.1:1883")?
//!     .inbound_sink(tx)
//!     .connect()
//!     .await?;
//!
//! client.subscribe([("sensors/+/temp", QoS::AtLeastOnce)]).await?;
//! client.publish("sensors/room1/temp", "22.5").qos(QoS::AtLeastOnce).await?;
//!
//! while let Some(msg) = rx.recv().await {
//!     println!("{}: {} bytes", msg.topic, msg.payload.len());
//! }
//! client.shutdown().await;
//! # Ok(())
//! # }
//! ```
//!
//! # Where to find what
//!
//! - **Connecting:** [`ClientBuilder`] with [`ConnectOptions`] for every setting, and
//!   [`TlsConfig`] for a private CA or client certificates. [`connect`] and
//!   [`Connection::run`] are the lower-level path the builder uses.
//! - **Publishing:** [`MqttClient::publish`] for one message, [`MqttClient::publish_window`]
//!   or [`MqttClient::publish_batch`] for many in flight, [`MqttClient::start_publish`] with
//!   [`PublishCompletion`] for your own windowing. The result is a [`PublishResponse`] or a
//!   [`PublishError`] that says whether the broker can have the message.
//! - **Receiving:** [`ClientBuilder::inbound_sink`] (a channel), [`ClientBuilder::on_inbound`]
//!   (a closure on the read task) or [`ClientBuilder::discard_inbound`]; each delivery is an
//!   [`InboundMessage`]. [`MqttClient::subscribe`] answers with a reason code per filter.
//! - **Request / response:** [`MqttClient::requester`], and [`Publish::reply_to`] on the
//!   answering side.
//! - **Connection state:** [`MqttClient::session_phase`], [`MqttClient::is_connected`],
//!   [`MqttClient::refused_subscriptions`], or a [`LifecycleHook`].
//! - **Hooks:** [`CredentialsProvider`], [`Authenticator`] (enhanced authentication),
//!   [`ReconnectPolicy`] with [`StandardReconnectPolicy`] as the default.
//! - **Shutdown:** [`MqttClient::shutdown`] drains, then sends DISCONNECT.
//! - **Errors:** a call fails with a [`ClientError`]; why a connection ended is a
//!   [`ConnectionOutcome`].
//!
//! # Flow control
//!
//! Three limits, only two of them yours to set:
//!
//! - **Command channel** ([`ConnectOptions::command_channel_capacity`], 32): commands queued
//!   for the write task. When it is full, awaited calls wait up to
//!   [`ConnectOptions::ack_timeout`] for room, then fail with [`ClientError::Backpressure`];
//!   [`MqttClient::try_start_publish`] fails at once. Set it to at least the number of
//!   publishes you keep in flight.
//! - **Receive Maximum** ([`ConnectOptions::receive_maximum`], 256): how many inbound QoS 1
//!   messages the broker may leave unacknowledged. The `PUBACK` follows your sink, so inbound
//!   QoS 1 throughput is at most this window per round trip. Raise it for a distant broker,
//!   lower it for shared subscriptions with slow members. Memory is bounded by the sink and
//!   [`ConnectOptions::max_packet_size`], not by this window.
//! - **Outbound inflight:** the broker's Receive Maximum from CONNACK. Publishes beyond it
//!   wait in order and go out as `PUBACK`s free slots. How many you keep in flight is up to
//!   you; [`PublishWindow`] keeps a fixed number.
//!
//! A slow sink slows down reading only: the write task keeps sending `PINGREQ` and your
//! publishes, and the keep-alive watchdog does not count the wait against the broker. The
//! broker's acknowledgements and request responses are read there too: a consumer that awaits
//! a QoS 1 publish, a subscribe or a request before it takes the next message stalls while the
//! sink is full: until its timeout, for good with a publish's `.ack_timeout(None)`. Await
//! those in another task.
//!
//! At high message rates, take messages off a Tokio channel with
//! [`Receiver::recv_many`](tokio::sync::mpsc::Receiver::recv_many): it frees the channel's slots
//! once per batch instead of once per message, which is most of what handing a message to a
//! consumer on another worker costs.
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
//! Introduction, examples and benchmarks: the [repository README](https://github.com/justeff/mqtt-glide).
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
pub use ack::{
    Delivery, PublishError, PublishRejection, PublishResponse, RefusedSubscription, SubscribeResponse,
    UnsubscribeResponse,
};
pub use auth::{AuthExchange, Authenticator};
pub use bytes;
pub use bytestring;
pub use client::{
    AnonymousCredentials, ClientBuilder, CredentialsProvider, MqttClient, NoReconnect, Password, Publish,
    PublishBuilder, PublishCompletion, PublishWindow, ReconnectContext, ReconnectPolicy, StaticCredentials,
    Subscription, connect,
};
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
