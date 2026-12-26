//! Connect options: broker URL, client ID, keep-alive, receive maximum, TLS trust.

use std::num::{NonZeroU16, NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use nonzero_ext::nonzero;

use crate::auth::{Authenticator, SharedAuthenticator};
use crate::codec::WillMessage;
use crate::tls::TlsConfig;
use crate::util::{BrokerUrl, ClientId, HttpProxy};

/// Default capacity of the bounded application command/data path to the write task.
///
/// App → write-task admission queue (not PUBACK inflight). Sized for typical
/// single-flight / low-concurrency callers. Raise explicitly when keeping many
/// concurrent `publish().await` (or queued commands) in flight — otherwise the
/// queue fills: awaited calls wait up to [`ConnectOptions::ack_timeout`] for room
/// and then fail with [`crate::ClientError::Backpressure`], while
/// [`crate::MqttClient::try_start_publish`] fails at once.
///
/// Used as [`ConnectOptions::command_channel_capacity`] when not overridden.
pub const DEFAULT_COMMAND_CHANNEL_CAPACITY: NonZeroUsize = nonzero!(32usize);

/// Default Maximum Packet Size (1 MiB) the client advertises in CONNECT and enforces on inbound
/// packets ([`ConnectOptions::maximum_packet_size`]).
pub const DEFAULT_MAXIMUM_PACKET_SIZE: NonZeroU32 = nonzero!(1_048_576u32);

/// Default inbound QoS-1 pipelining window ([`ConnectOptions::receive_maximum`]).
///
/// Inbound QoS 1 throughput is at most this window per round trip to the broker (256 at 1 ms
/// is 256 000 msg/s, at 20 ms 12 800 msg/s). It does not bound client memory; the
/// [`crate::InboundSink`] capacity and [`ConnectOptions::maximum_packet_size`] do. Kept below the
/// protocol's default of 65 535 (what applies when CONNECT leaves the property out) so one slow member of a shared subscription cannot take a large share of
/// the group's messages.
pub const DEFAULT_RECEIVE_MAXIMUM: NonZeroU16 = nonzero!(256u16);

/// Default MQTT keep-alive interval when not overridden.
const DEFAULT_KEEP_ALIVE: u16 = 60;

/// Default deadline waiting for PUBACK / SUBACK / UNSUBACK after the matching request.
pub const DEFAULT_ACK_TIMEOUT: Duration = Duration::from_secs(5);

/// Default [`ConnectOptions::ack_stall_timeout`].
pub const DEFAULT_ACK_STALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Default budget for TCP dial + optional TLS + CONNACK ([`ConnectOptions::connect_timeout`]):
/// one shared deadline; a timeout names the stage (TCP / TLS / CONNACK).
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Default [`ConnectOptions::shutdown_timeout`]: the budget of the
/// [`crate::MqttClient::shutdown`] drain.
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

/// TCP keepalive probe timing for [`ConnectOptions::tcp_keepalive`].
///
/// After `idle` without traffic the operating system sends a probe every `interval`, and
/// after `retries` unanswered probes it closes the connection, which the client then sees as
/// a lost connection. On Linux and Android the same total also bounds how long written data
/// may stay unacknowledged (`TCP_USER_TIMEOUT`), because probes do not run while data is
/// outstanding; it then also ends a connection whose broker stopped reading. Where the
/// operating system has no setting for the interval or the retries (for example OpenBSD),
/// only `idle` applies.
///
/// Through an [`HttpProxy`](crate::HttpProxy) the probes reach only the proxy, and a broker
/// that is alive but no longer reads still answers them.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use mqtt_glide::{BrokerUrl, ConnectOptions, TcpKeepalive};
///
/// let options = ConnectOptions::new(BrokerUrl::parse("mqtt://127.0.0.1:1883").expect("valid"))
///     .keep_alive(0)
///     .tcp_keepalive(TcpKeepalive::new(Duration::from_secs(60), Duration::from_secs(10), 3));
/// # drop(options);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TcpKeepalive {
    idle: Duration,
    interval: Duration,
    retries: u32,
}

impl TcpKeepalive {
    /// The first probe after `idle` without traffic, then one every `interval`; the
    /// connection ends after `retries` unanswered probes. The operating system takes whole
    /// seconds from 1 to 32 767 for `idle` and `interval`, and 1 to 127 `retries`;
    /// [`crate::connect`] refuses other values.
    pub const fn new(idle: Duration, interval: Duration, retries: u32) -> Self {
        Self {
            idle,
            interval,
            retries,
        }
    }

    /// Time without traffic before the first probe.
    pub(crate) const fn idle(&self) -> Duration {
        self.idle
    }

    /// Time between probes.
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "ios",
        target_os = "windows",
        target_os = "freebsd",
        target_os = "netbsd"
    ))]
    pub(crate) const fn interval(&self) -> Duration {
        self.interval
    }

    /// Unanswered probes before the connection ends.
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "ios",
        target_os = "windows",
        target_os = "freebsd",
        target_os = "netbsd"
    ))]
    pub(crate) const fn retries(&self) -> u32 {
        self.retries
    }

    /// What the operating system would refuse on every connect, if anything.
    pub(crate) fn invalid_reason(&self) -> Option<&'static str> {
        let seconds = 1..=32_767;
        if !seconds.contains(&self.idle.as_secs()) || !seconds.contains(&self.interval.as_secs()) {
            Some("TCP keepalive idle and interval must be 1 to 32 767 seconds")
        } else if !(1..=127).contains(&self.retries) {
            Some("TCP keepalive retries must be 1 to 127")
        } else {
            None
        }
    }

    /// How long until a dead path ends the connection: `idle + interval × retries`, at most
    /// what `TCP_USER_TIMEOUT` takes (almost 25 days).
    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub(crate) fn give_up_after(&self) -> Duration {
        const MAX: Duration = Duration::from_millis(i32::MAX as u64);
        self.idle
            .saturating_add(self.interval.saturating_mul(self.retries))
            .min(MAX)
    }
}

/// Broker endpoint and session parameters for [`crate::connect`].
///
/// Built with the setters; a setting left unset keeps its default.
#[derive(Debug, Clone)]
pub struct ConnectOptions {
    /// Parsed broker endpoint (host, port, TLS requirement).
    pub(crate) broker_url: BrokerUrl,
    /// MQTT client identifier sent in CONNECT, if set.
    pub(crate) client_id: Option<ClientId>,
    /// MQTT Keep Alive in seconds; 0: off.
    pub(crate) keep_alive: u16,
    /// Client **Receive Maximum** (inbound QoS-1 pipelining window).
    pub(crate) receive_maximum: NonZeroU16,
    /// Clean Start; see [`Self::clean_start`](Self::clean_start()).
    pub(crate) clean_start: bool,
    /// **Session Expiry Interval** in seconds; 0: the session ends with the connection.
    pub(crate) session_expiry: u32,
    /// Whether `TCP_NODELAY` is enabled on the underlying socket.
    pub(crate) tcp_nodelay: bool,
    /// Socket send buffer (`SO_SNDBUF`) in bytes.
    pub(crate) tcp_send_buffer_size: Option<NonZeroU32>,
    /// Socket receive buffer (`SO_RCVBUF`) in bytes.
    pub(crate) tcp_recv_buffer_size: Option<NonZeroU32>,
    /// TCP keepalive probes on the socket.
    pub(crate) tcp_keepalive: Option<TcpKeepalive>,
    /// TLS settings; set, they turn on TLS even for an `mqtt://` / `ws://` URL. `None` with an
    /// `mqtts://` / `wss://` URL means [`TlsConfig::system_roots`].
    pub(crate) tls: Option<TlsConfig>,
    /// Deadline for awaiting PUBACK / SUBACK / UNSUBACK ([`DEFAULT_ACK_TIMEOUT`] when unset).
    pub(crate) ack_timeout: Duration,
    /// See [`Self::ack_stall_timeout`](Self::ack_stall_timeout()); `None`: never.
    pub(crate) ack_stall_timeout: Option<Duration>,
    /// Shared budget for TCP dial + optional TLS + waiting for CONNACK
    /// ([`DEFAULT_CONNECT_TIMEOUT`] when unset). Stage-specific timeout messages still apply.
    pub(crate) connect_timeout: Duration,
    /// Budget for the [`crate::MqttClient::shutdown`] drain; see
    /// [`Self::shutdown_timeout`](Self::shutdown_timeout()).
    pub(crate) shutdown_timeout: Duration,
    /// Capacity of the application → write-task command channel.
    pub(crate) command_channel_capacity: NonZeroUsize,
    /// Optional Will Message published by the broker on abnormal disconnect (§3.1.2.5).
    ///
    /// Default `None` (no Will Flag). Validated when connecting: Topic Name rules, QoS 0|1 only.
    /// CONNACK Maximum QoS / Retain Available apply to later PUBLISH, not to this CONNECT field
    /// (the Will is already on the wire before CONNACK).
    pub(crate) will_message: Option<WillMessage>,
    /// Client **Maximum Packet Size** advertised in CONNECT and enforced on the inbound decoder
    /// ([MQTT-3.1.2-24]). Default: [`DEFAULT_MAXIMUM_PACKET_SIZE`] (1 MiB). Broker CONNACK limits
    /// still apply only to outbound encode.
    pub(crate) max_packet_size: NonZeroU32,
    /// Inbound Topic Alias Maximum advertised in CONNECT.
    pub(crate) topic_alias_maximum: u16,
    /// Outbound Topic Aliases this client uses at most.
    pub(crate) outbound_topic_aliases: u16,
    /// Reject commands while no connection is up.
    pub(crate) fail_fast_when_disconnected: bool,
    /// Follow a broker's redirect (§4.11).
    pub(crate) follow_server_redirects: bool,
    /// Answer SUBSCRIBEs the CONNACK rules out on the client.
    pub(crate) enforce_server_subscription_capabilities: bool,
    /// Ask for Response Information in CONNACK.
    pub(crate) request_response_information: bool,
    /// HTTP proxy to reach the broker through.
    pub(crate) http_proxy: Option<HttpProxy>,
    /// Enhanced authentication (§4.12); see [`Self::authenticator`]. Default `None`: CONNECT
    /// carries no Authentication Method.
    pub(crate) authenticator: Option<SharedAuthenticator>,
    /// Counter incremented when the write task feeds an inbound QoS-1 PUBACK; set only by the
    /// benches (`__bench` feature). Does not change enqueue-before-ack semantics.
    pub(crate) bench_inbound_publish_ack_counter: Option<Arc<AtomicUsize>>,
}

impl ConnectOptions {
    /// Creates options for `broker_url` with documented defaults.
    ///
    /// Defaults: keep-alive 60 s, [`DEFAULT_RECEIVE_MAXIMUM`] (256), `clean_start`
    /// true, `tcp_nodelay` true, no explicit TLS config (see [`BrokerUrl`] scheme).
    pub fn new(broker_url: BrokerUrl) -> Self {
        Self {
            broker_url,
            client_id: None,
            keep_alive: DEFAULT_KEEP_ALIVE,
            receive_maximum: DEFAULT_RECEIVE_MAXIMUM,
            clean_start: true,
            session_expiry: 0,
            tcp_nodelay: true,
            tcp_send_buffer_size: None,
            tcp_recv_buffer_size: None,
            tcp_keepalive: None,
            tls: None,
            ack_timeout: DEFAULT_ACK_TIMEOUT,
            ack_stall_timeout: Some(DEFAULT_ACK_STALL_TIMEOUT),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            command_channel_capacity: DEFAULT_COMMAND_CHANNEL_CAPACITY,
            will_message: None,
            max_packet_size: DEFAULT_MAXIMUM_PACKET_SIZE,
            fail_fast_when_disconnected: false,
            follow_server_redirects: false,
            enforce_server_subscription_capabilities: true,
            request_response_information: false,
            http_proxy: None,
            topic_alias_maximum: 0,
            outbound_topic_aliases: 0,
            authenticator: None,
            bench_inbound_publish_ack_counter: None,
        }
    }

    /// Inbound **Topic Alias Maximum** advertised in CONNECT: how many Topic Aliases the
    /// broker may use towards this client (§3.1.2.11.5). Default 0 (none). Aliases are
    /// resolved before delivery, so the application always sees the full topic. Aliases belong
    /// to one connection and start over after a reconnect.
    pub fn topic_alias_maximum(mut self, maximum: u16) -> Self {
        self.topic_alias_maximum = maximum;
        self
    }

    /// Outbound Topic Aliases this client uses at most, further capped by the broker's
    /// CONNACK Topic Alias Maximum. Default 0 (off). The least recently used topic is
    /// rebound when all are taken; worth it for long topics published often. Aliases belong to
    /// one connection and start over after a reconnect.
    pub fn outbound_topic_alias_maximum(mut self, count: u16) -> Self {
        self.outbound_topic_aliases = count;
        self
    }

    /// Reject commands with [`crate::ClientError::NotConnected`] while no connection is up
    /// (connecting, reconnect backoff) instead of queueing them for the next connection.
    /// Commands are taken from the CONNACK on, also while the subscriptions are being restored
    /// and [`crate::MqttClient::is_connected`] is still `false`: they go out at once then.
    ///
    /// Commands still waiting to be sent when the connection drops fail with it too. A QoS 1
    /// publish already sent does not: the broker may have it.
    ///
    /// Default `false`: queueing is what a resumable session wants, and the caller's wait is
    /// still bounded by [`Self::ack_timeout`]. Set it when a publish that cannot go out now is
    /// worthless (live telemetry) or the application keeps its own buffer.
    pub fn fail_fast_when_disconnected(mut self, fail_fast: bool) -> Self {
        self.fail_fast_when_disconnected = fail_fast;
        self
    }

    /// Follow a broker's redirect (§4.11): a CONNACK or DISCONNECT with Reason Code 0x9C
    /// (Use another server) or 0x9D (Server moved) and a Server Reference.
    ///
    /// When set, the next connection goes to the referenced server at once, whatever the
    /// [`ReconnectPolicy`](crate::ReconnectPolicy) says; 0x9D keeps the new server for good,
    /// 0x9C only for that connection. The reference's host and port replace the configured
    /// ones; scheme, TLS and WebSocket path stay, and TLS verifies the new host's certificate.
    /// After five redirects in a row (a session that ran for a minute before its redirect ends
    /// the streak) the client stops following and leaves the next attempt to the reconnect
    /// policy, towards the configured broker or the last 0x9D target.
    ///
    /// On every change of server the client subscribes again to all it is subscribed to. A filter
    /// unsubscribed on one server can remain in a session kept on another.
    ///
    /// Default `false`: a redirect is then reported like any other refusal or disconnect (its
    /// Server Reference is in the error text).
    pub fn follow_server_redirects(mut self, follow: bool) -> Self {
        self.follow_server_redirects = follow;
        self
    }

    /// Hold back what the broker's CONNACK says it cannot take in a SUBSCRIBE: a shared filter
    /// (Shared Subscription Available 0), a wildcard filter (Wildcard Subscription Available 0)
    /// or a Subscription Identifier (Subscription Identifiers Available 0).
    ///
    /// Such a SUBSCRIBE is a Protocol Error for the broker, which ends the connection over it
    /// (§3.2.2.3.11 to §3.2.2.3.13), and the restore after the reconnect would send it again.
    /// So by default [`MqttClient::subscribe`](crate::MqttClient::subscribe) answers such a
    /// filter itself with the reason code the broker would give,
    /// [`MqttClient::subscribe_with_id`](crate::MqttClient::subscribe_with_id) fails with
    /// [`ClientError::Invalid`](crate::ClientError::Invalid), and the restore leaves the
    /// filter, or the identifier, out.
    ///
    /// `false` sends every SUBSCRIBE as asked and leaves the answer to the broker: for a broker
    /// that announces 0 for a feature it has. No normative statement binds the client here;
    /// Appendix C calls using such a feature an error.
    ///
    /// Default `true`.
    pub fn enforce_server_subscription_capabilities(mut self, enforce: bool) -> Self {
        self.enforce_server_subscription_capabilities = enforce;
        self
    }

    /// Ask the broker for Response Information in CONNACK (§3.1.2.11.6): a topic prefix for
    /// response topics, often one that only this client may subscribe to. The answer is
    /// [`SessionParams::response_information`](crate::SessionParams::response_information);
    /// a broker may send none.
    ///
    /// Default `false`.
    pub fn request_response_information(mut self, request: bool) -> Self {
        self.request_response_information = request;
        self
    }

    /// Reach the broker through an HTTP proxy (`CONNECT` tunnel); see [`HttpProxy`].
    ///
    /// Unset (default): connect directly. Not read from `HTTP(S)_PROXY`; set it explicitly. A
    /// proxy that refuses the tunnel ends the attempt with
    /// [`TransportError::ProxyRefused`](crate::TransportError::ProxyRefused);
    /// [`StandardReconnectPolicy`](crate::StandardReconnectPolicy) stops after three 407s in
    /// a row, as the proxy credentials cannot change.
    pub fn http_proxy(mut self, proxy: HttpProxy) -> Self {
        self.http_proxy = Some(proxy);
        self
    }

    /// Authenticates with `authenticator` (enhanced authentication, §4.12): every CONNECT
    /// carries its method and runs its challenge / response exchange, and
    /// [`MqttClient::reauthenticate`](crate::MqttClient::reauthenticate) can run one on the open
    /// connection. The method is checked when connecting (non-empty, at most 65535 bytes, no
    /// U+0000, control characters or non-characters).
    pub fn authenticator(mut self, authenticator: impl Authenticator + 'static) -> Self {
        self.authenticator = Some(SharedAuthenticator::new(authenticator));
        self
    }

    /// Increments `counter` each time the write task feeds an inbound QoS-1 PUBACK (bench hook).
    #[cfg(feature = "__bench")]
    #[doc(hidden)]
    pub fn bench_inbound_publish_ack_counter(mut self, counter: Arc<AtomicUsize>) -> Self {
        self.bench_inbound_publish_ack_counter = Some(counter);
        self
    }

    /// Sets the MQTT client identifier sent in CONNECT.
    ///
    /// Use [`ClientId::try_new`] for a stable ID across process restarts, or
    /// [`ClientId::from_prefix`] for a fresh random ID. Without one (only with [`crate::connect`];
    /// the builder generates one) the broker assigns an ID, which the client keeps for its later
    /// connections to that broker ([`SessionParams::client_id`](crate::SessionParams::client_id)).
    pub fn client_id(mut self, client_id: ClientId) -> Self {
        self.client_id = Some(client_id);
        self
    }

    /// Sets the MQTT Keep Alive in seconds (§3.1.2.10); `0` turns it off. With Keep Alive off a
    /// dead network path is not noticed; [`Self::tcp_keepalive`] can still notice it.
    ///
    /// A PINGRESP still missing one Keep Alive after its PINGREQ ends the connection as
    /// [`TransportError::Unresponsive`](crate::TransportError::Unresponsive), unless the client
    /// held things up itself: it waited for room in a full inbound sink, or a full socket kept
    /// draining. Bytes the kernel accepted but has not sent are invisible to the client: if such
    /// a burst takes longer than Keep Alive (or [`Self::ack_stall_timeout`], for a QoS 1 publish)
    /// to go out, set a longer one or a smaller [`Self::tcp_send_buffer_size`].
    pub fn keep_alive(mut self, seconds: u16) -> Self {
        self.keep_alive = seconds;
        self
    }

    /// Sets the client **Receive Maximum** (inbound QoS-1 pipelining window).
    ///
    /// Default: [`DEFAULT_RECEIVE_MAXIMUM`] (256).
    pub fn receive_maximum(mut self, receive_maximum: NonZeroU16) -> Self {
        self.receive_maximum = receive_maximum;
        self
    }

    /// Sets the client **Maximum Packet Size** advertised in CONNECT / enforced inbound.
    ///
    /// Default: [`DEFAULT_MAXIMUM_PACKET_SIZE`] (1 MiB).
    ///
    /// Together with the capacity of the inbound sink this bounds the memory inbound messages
    /// can pin. A decoded message costs about its wire size, except that every User Property
    /// costs about 70 bytes however short it is: a PUBLISH of this size made of empty User
    /// Properties decodes to roughly 17 to 26 times as much.
    ///
    /// Over WebSocket a server may put many packets into one message, which is taken in whole
    /// first: up to 64 MiB, or twice this size if that is more.
    pub fn maximum_packet_size(mut self, maximum_packet_size: NonZeroU32) -> Self {
        self.max_packet_size = maximum_packet_size;
        self
    }

    /// Sets the MQTT v5 **Clean Start** flag.
    ///
    /// `false` together with a non-zero [`Self::session_expiry_interval`] makes the session outlive the
    /// connection: unacknowledged QoS 1 publishes are resent after a reconnect into it
    /// ([MQTT-4.4.0-1]; held in memory, not across restarts) and subscriptions are re-issued
    /// when the broker answers `session_present = false`. The session lives as long as its
    /// [`Self::client_id`]: a set one across
    /// process restarts, one the broker assigned for the life of the driver. Some brokers
    /// (EMQX) refuse a CONNECT with neither (0x85).
    ///
    /// A resent publish carries what is left of its Message Expiry Interval, at least 1 s. With
    /// Clean Start, or when the CONNACK says the broker kept no session, a QoS 1 publish that was
    /// sent but not acknowledged fails with [`ClientError::ConnectionLost`](crate::ClientError::ConnectionLost)
    /// instead. Publishes not yet sent (queued, or waiting for the broker's Receive Maximum) go
    /// out on the next connection either way.
    ///
    /// A resumed session also keeps subscriptions the application no longer makes, for example
    /// after an upgrade dropped one: unsubscribe the old filters, or connect once with Clean
    /// Start to discard the session.
    pub fn clean_start(mut self, clean_start: bool) -> Self {
        self.clean_start = clean_start;
        self
    }

    /// Sets the **Session Expiry Interval** in seconds (§3.1.2.11.2): how long the broker keeps
    /// the session after the connection ends. `0` (the default) ends it with the connection,
    /// `u32::MAX` keeps it for good.
    pub fn session_expiry_interval(mut self, seconds: u32) -> Self {
        self.session_expiry = seconds;
        self
    }

    /// Enables or disables `TCP_NODELAY` on the underlying socket.
    pub fn tcp_nodelay(mut self, tcp_nodelay: bool) -> Self {
        self.tcp_nodelay = tcp_nodelay;
        self
    }

    /// Socket send buffer (`SO_SNDBUF`) in bytes, set before connecting. Unset (default):
    /// the operating system's default.
    ///
    /// On Linux a fixed size turns off the kernel's buffer autotuning for the socket, and the
    /// kernel doubles the value and caps it at `net.core.wmem_max`. Set it only when the
    /// default measurably limits throughput, for example on a link with a long round trip.
    pub fn tcp_send_buffer_size(mut self, bytes: NonZeroU32) -> Self {
        self.tcp_send_buffer_size = Some(bytes);
        self
    }

    /// Socket receive buffer (`SO_RCVBUF`) in bytes, set before connecting so the TCP window
    /// scale is negotiated for it. Unset (default): the operating system's default.
    ///
    /// On Linux a fixed size turns off receive buffer autotuning for the socket, and the
    /// kernel doubles the value and caps it at `net.core.rmem_max`.
    pub fn tcp_recv_buffer_size(mut self, bytes: NonZeroU32) -> Self {
        self.tcp_recv_buffer_size = Some(bytes);
        self
    }

    /// Turns TCP keepalive probes on the socket on (off by default): MQTT Keep Alive already
    /// notices a dead peer, unless it is off ([`Self::keep_alive`] zero).
    pub fn tcp_keepalive(mut self, keepalive: TcpKeepalive) -> Self {
        self.tcp_keepalive = Some(keepalive);
        self
    }

    /// Connects over TLS with these settings: custom CA, client certificate, ALPN, server name.
    ///
    /// Turns on TLS even for an `mqtt://` / `ws://` URL. Unset (default): TLS only for an
    /// `mqtts://` / `wss://` URL, with [`TlsConfig::system_roots`].
    pub fn tls(mut self, tls: TlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Sets the PUBACK / SUBACK / UNSUBACK await deadline (default: [`DEFAULT_ACK_TIMEOUT`]).
    ///
    /// Also bounds waiting for command-channel room. The deadline ends the caller's wait, not
    /// the publish: during a reconnect an unacknowledged publish of a resumed session is still
    /// resent after it, so keep it above the reconnect delay when duplicates matter. A publish's
    /// wait may end up to about 20 ms after it, never before.
    pub fn ack_timeout(mut self, ack_timeout: Duration) -> Self {
        self.ack_timeout = ack_timeout;
        self
    }

    /// Sets how long the broker may leave the oldest QoS 1 publish, SUBSCRIBE or UNSUBSCRIBE
    /// unanswered before the client ends the connection as
    /// [`TransportError::Unresponsive`](crate::TransportError::Unresponsive) and reconnects
    /// (default [`DEFAULT_ACK_STALL_TIMEOUT`], 30 s; `None` turns this off).
    ///
    /// It catches a broker that silently drops publishes while still answering pings: each lost
    /// publish would hold a slot of the send window until the connection ends. A resumed
    /// session resends the publish. A broker that answers, however slowly, is never blamed, nor
    /// is time the client itself held things up or the uplink was full: a request may then still
    /// wait in a send buffer, so a publish lost under such a load is only noticed after it. It fires after one to one and a half of the
    /// timeout, never sooner than [`Self::ack_timeout`], and closes without a DISCONNECT, so the
    /// broker publishes the Will.
    ///
    /// With Keep Alive off it also ends a connection whose broker stopped reading.
    pub fn ack_stall_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.ack_stall_timeout = timeout;
        self
    }

    /// Sets the TCP + TLS + CONNACK handshake budget (default: [`DEFAULT_CONNECT_TIMEOUT`]).
    pub fn connect_timeout(mut self, connect_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self
    }

    /// Sets the budget for the [`crate::MqttClient::shutdown`] drain (default:
    /// [`DEFAULT_SHUTDOWN_TIMEOUT`]).
    ///
    /// The drain sends the queued publishes, waits for the `PUBACK`s of outbound QoS 1
    /// publishes, then sends `DISCONNECT`; what is still unacknowledged when the budget
    /// runs out fails with [`crate::ClientError::ConnectionLost`].
    pub fn shutdown_timeout(mut self, shutdown_timeout: Duration) -> Self {
        self.shutdown_timeout = shutdown_timeout;
        self
    }

    /// Sets the bounded capacity of the application → write-task command channel.
    ///
    /// When full, awaited calls ([`crate::MqttClient::publish`], `send`, `subscribe`,
    /// `unsubscribe`, `PublishWindow::push`) wait up to [`Self::ack_timeout`] for room, then
    /// return [`crate::ClientError::Backpressure`]; [`crate::MqttClient::try_start_publish`] fails at
    /// once. This queue is independent of MQTT **Receive Maximum** (inbound QoS-1 pipelining)
    /// and outbound publish inflight limits.
    ///
    /// Default: [`DEFAULT_COMMAND_CHANNEL_CAPACITY`] (32). Zero is rejected (`NonZeroUsize`).
    pub fn command_channel_capacity(mut self, command_channel_capacity: NonZeroUsize) -> Self {
        self.command_channel_capacity = command_channel_capacity;
        self
    }

    /// Sets the Will Message the broker publishes when the connection ends other than with
    /// DISCONNECT 0x00 (§3.1.2.5): it is lost, or the last client handle is dropped (DISCONNECT
    /// 0x04); [`MqttClient::shutdown`](crate::MqttClient::shutdown) discards it. For example
    /// `WillMessage::new(topic, payload).qos(QoS::AtLeastOnce)`.
    /// Topic Name and QoS rules are checked at [`crate::connect`] / [`crate::ClientBuilder::connect`].
    pub fn will(mut self, will: WillMessage) -> Self {
        self.will_message = Some(will);
        self
    }

    /// What no connection attempt could work with, checked before the first.
    pub(crate) fn validate(&self) -> Result<(), crate::ErrorDetail> {
        if let Some(will) = self.will_message.as_ref() {
            crate::connection::validate_will_message(will)?;
        }
        if let Some(authenticator) = self.authenticator.as_ref() {
            authenticator.validate()?;
        }
        // Tokio's channel holds at most this many; it panics above.
        if self.command_channel_capacity.get() > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(detail!(
                "command_channel_capacity must be at most {}",
                tokio::sync::Semaphore::MAX_PERMITS
            ));
        }
        // Every attempt would fail the socket setup or the name lookup.
        if let Some(reason) = self.tcp_keepalive.as_ref().and_then(TcpKeepalive::invalid_reason) {
            return Err(reason.into());
        }
        if self.http_proxy.as_ref().is_some_and(|proxy| !proxy.has_valid_host()) {
            return Err("HTTP proxy host must be a host name or IP address, without port or brackets".into());
        }
        // Basic splits at the first ':'; `HttpProxy::parse` refuses such a name, `basic_auth`
        // cannot, and every attempt would send other credentials than the ones given.
        if let Some((user, _)) = self.http_proxy.as_ref().and_then(HttpProxy::credentials)
            && user.contains(':')
        {
            return Err("HTTP proxy user name must not contain ':' (Basic authentication)".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QoS;

    /// The longest valid probing still fits the kernel's signed 32-bit milliseconds.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn the_longest_keepalive_fits_the_user_timeout() {
        let longest = Duration::from_secs(32_767);
        let keepalive = TcpKeepalive::new(longest, longest, 127);
        assert_eq!(keepalive.invalid_reason(), None);
        assert!(i32::try_from(keepalive.give_up_after().as_millis()).is_ok());
    }

    /// [`ConnectOptions::new`] applies every documented default.
    #[test]
    fn connect_options_defaults_match_spec_constants() {
        let url = BrokerUrl::parse("ssl://broker.example").expect("valid url");
        let options = ConnectOptions::new(url);

        assert_eq!(options.keep_alive, 60);
        assert!(options.clean_start);
        assert!(options.tcp_nodelay);
        assert!(options.tcp_send_buffer_size.is_none());
        assert!(options.tcp_keepalive.is_none());
        assert!(options.tcp_recv_buffer_size.is_none());
        assert!(!options.request_response_information);
        assert_eq!(options.session_expiry, 0);
        assert!(options.tls.is_none());
        assert!(options.will_message.is_none());

        assert_eq!(options.receive_maximum, DEFAULT_RECEIVE_MAXIMUM);
        assert_eq!(DEFAULT_RECEIVE_MAXIMUM.get(), 256);

        assert_eq!(options.ack_timeout, DEFAULT_ACK_TIMEOUT);
        assert_eq!(DEFAULT_ACK_TIMEOUT, Duration::from_secs(5));

        assert_eq!(options.connect_timeout, DEFAULT_CONNECT_TIMEOUT);
        assert_eq!(DEFAULT_CONNECT_TIMEOUT, Duration::from_secs(5));

        assert_eq!(options.shutdown_timeout, DEFAULT_SHUTDOWN_TIMEOUT);
        assert_eq!(DEFAULT_SHUTDOWN_TIMEOUT, Duration::from_secs(2));

        assert_eq!(options.command_channel_capacity, DEFAULT_COMMAND_CHANNEL_CAPACITY);
        assert_eq!(DEFAULT_COMMAND_CHANNEL_CAPACITY.get(), 32);
        assert_eq!(options.max_packet_size, DEFAULT_MAXIMUM_PACKET_SIZE);
    }

    /// Each setter overrides its own field: every value differs from its default.
    #[test]
    fn builder_overrides_limits_and_timeouts() {
        let url = BrokerUrl::parse("mqtt://broker.example").expect("valid url");
        let receive_maximum = NonZeroU16::new(512).expect("non-zero");
        let command_channel_capacity = NonZeroUsize::new(128).expect("non-zero");
        let options = ConnectOptions::new(url)
            .receive_maximum(receive_maximum)
            .ack_timeout(Duration::from_millis(50))
            .connect_timeout(Duration::from_millis(25))
            .shutdown_timeout(Duration::from_millis(100))
            .command_channel_capacity(command_channel_capacity)
            .tcp_send_buffer_size(nonzero!(65_536u32))
            .tcp_recv_buffer_size(nonzero!(131_072u32));
        assert_eq!(options.receive_maximum, receive_maximum);
        assert_eq!(options.tcp_send_buffer_size, Some(nonzero!(65_536u32)));
        assert_eq!(options.tcp_recv_buffer_size, Some(nonzero!(131_072u32)));
        assert_eq!(options.ack_timeout, Duration::from_millis(50));
        assert_eq!(options.connect_timeout, Duration::from_millis(25));
        assert_eq!(options.shutdown_timeout, Duration::from_millis(100));
        assert_eq!(options.command_channel_capacity, command_channel_capacity);
    }

    #[test]
    fn will_fluent_sets_defaults_and_overrides() {
        let url = BrokerUrl::parse("mqtt://broker.example").expect("valid url");
        let options = ConnectOptions::new(url).will(
            WillMessage::new("status/offline", "gone")
                .qos(QoS::AtLeastOnce)
                .retain(true),
        );
        let will = options.will_message.expect("will");
        assert_eq!(&*will.topic, "status/offline");
        assert_eq!(will.payload.as_ref(), b"gone");
        assert_eq!(will.qos, QoS::AtLeastOnce);
        assert!(will.retain);

        let url = BrokerUrl::parse("mqtt://broker.example").expect("valid url");
        let will = ConnectOptions::new(url)
            .will(WillMessage::new("t", "p"))
            .will_message
            .expect("will");
        assert_eq!(will.qos, QoS::AtMostOnce);
        assert!(!will.retain);
    }
}
