//! [`MqttClient`] handle and [`connect`] entry point.

use std::future::Future;
use std::num::NonZeroU32;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;
use bytes::Bytes;
use bytestring::ByteString;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use zeroize::Zeroizing;

use crate::ack::{Delivery, PublishError, PublishResponse, SubscribeResponse, UnsubscribeResponse};
use crate::codec::{QoS, RetainHandling, SubscriptionOptions};
use crate::connection::{
    Abandoned, AckDeadlines, CONTROL_CHANNEL_CAPACITY, ClientCommand, CommandSender, Connection, ConnectionChannels,
    LifecycleHook, PublishTicket, SessionPhase, publish_reply,
};
use crate::error::{AuthError, ClientError, ConnectError, ConnectionOutcome};
use crate::inbound_sink::InboundSink;
use crate::options::ConnectOptions;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub use crate::builder::ClientBuilder;
pub use crate::publish::{Publish, PublishBuilder};
pub use crate::publish_window::PublishWindow;

/// One topic filter + options for [`MqttClient::subscribe`].
///
/// Build it with [`Subscription::new`] or from `(filter, QoS)`; the fields stay readable and
/// writable, and further per-filter settings can be added without a breaking change.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Subscription {
    /// Topic filter (may be a shared filter such as `$share/group/topic`).
    pub filter: ByteString,
    /// Per-filter subscription options (QoS, retain handling, …).
    pub options: SubscriptionOptions,
}

impl Subscription {
    /// Builds a subscription with the given filter and QoS; other options use defaults.
    pub fn new(filter: impl Into<ByteString>, qos: QoS) -> Self {
        Self {
            filter: filter.into(),
            options: SubscriptionOptions {
                qos,
                ..SubscriptionOptions::default()
            },
        }
    }

    /// Sets the No Local subscription option ([MQTT-3.8.3-3](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901169)).
    #[inline]
    pub fn no_local(mut self, no_local: bool) -> Self {
        self.options.no_local = no_local;
        self
    }

    /// Sets Retain As Published ([MQTT-3.8.3-3](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901169)).
    #[inline]
    pub fn retain_as_published(mut self, retain_as_published: bool) -> Self {
        self.options.retain_as_published = retain_as_published;
        self
    }

    /// Sets Retain Handling ([MQTT-3.8.3-3](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901169)).
    #[inline]
    pub fn retain_handling(mut self, retain_handling: RetainHandling) -> Self {
        self.options.retain_handling = retain_handling;
        self
    }
}

impl<S: Into<ByteString>> From<(S, QoS)> for Subscription {
    /// `(filter, qos)` → [`Subscription::new`] (other options default).
    #[inline]
    fn from((filter, qos): (S, QoS)) -> Self {
        Self::new(filter, qos)
    }
}

/// A password, for CONNECT or an HTTP proxy.
///
/// Opaque bytes: the MQTT Password is Binary Data (§3.1.3.5), so it need not be UTF-8.
/// Each copy wipes its bytes from memory when dropped, and [`Debug`] never prints them.
/// An empty password is not sent.
#[derive(Clone)]
pub struct Password(Zeroizing<Vec<u8>>);

impl Password {
    /// Wraps `bytes` (a `String`, `&str`, `Vec<u8>` or `&[u8]`).
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(Zeroizing::new(bytes.into()))
    }

    /// Whether the password is empty (and so left out of CONNECT).
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn expose(&self) -> &[u8] {
        &self.0
    }
}

impl std::fmt::Debug for Password {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Password([REDACTED])")
    }
}

impl From<String> for Password {
    fn from(password: String) -> Self {
        Self::new(password)
    }
}

impl From<&str> for Password {
    fn from(password: &str) -> Self {
        Self::new(password)
    }
}

impl From<Vec<u8>> for Password {
    fn from(password: Vec<u8>) -> Self {
        Self::new(password)
    }
}

impl From<&[u8]> for Password {
    fn from(password: &[u8]) -> Self {
        Self::new(password)
    }
}

/// Supplies MQTT username and password for CONNECT.
///
/// Implementations must be [`Send`] + [`Sync`] so the driver can share them across tasks.
/// For fixed passwords see [`StaticCredentials`]; apps with rotating tokens implement this
/// trait themselves (the crate has no token handling of its own).
pub trait CredentialsProvider: Send + Sync {
    /// Returns credentials for the next CONNECT attempt.
    fn credentials(&self) -> impl Future<Output = Result<(String, Password), AuthError>> + Send;

    /// Invalidates cached credentials after a broker auth rejection.
    ///
    /// Default is a no-op so static-password providers can omit this method.
    /// The driver calls this when the broker refuses the client with
    /// [`AuthError::NotAuthorized`], in a CONNACK or a DISCONNECT (never for a refused
    /// subscription, never for [`AuthError::Provider`]). Brokers also disconnect with 0x87 for
    /// an ACL violation with credentials that are fine, so this runs then too. It waits for it no longer than
    /// [`ConnectOptions::connect_timeout`], then reconnects without it.
    fn invalidate(&self) -> impl Future<Output = ()> + Send {
        async {}
    }
}

/// One provider shared by several clients, for example a token cache.
impl<T: CredentialsProvider> CredentialsProvider for Arc<T> {
    fn credentials(&self) -> impl Future<Output = Result<(String, Password), AuthError>> + Send {
        (**self).credentials()
    }

    fn invalidate(&self) -> impl Future<Output = ()> + Send {
        (**self).invalidate()
    }
}

/// Fixed username/password credentials that never invalidate.
///
/// Convenience helper for tests and simple deployments. Uses the default no-op
/// [`CredentialsProvider::invalidate`].
#[derive(Debug, Clone)]
pub struct StaticCredentials {
    username: String,
    password: Password,
}

impl StaticCredentials {
    /// Builds a provider that always returns the same `username` and `password`.
    pub fn new(username: impl Into<String>, password: impl Into<Password>) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
        }
    }
}

impl CredentialsProvider for StaticCredentials {
    async fn credentials(&self) -> Result<(String, Password), AuthError> {
        Ok((self.username.clone(), self.password.clone()))
    }
}

/// CONNECT without username or password (anonymous session).
///
/// Returns empty username/password; the driver omits both fields on CONNECT
/// (no USERNAME / PASSWORD flags). Default for [`ClientBuilder`].
#[derive(Debug, Default, Clone, Copy)]
pub struct AnonymousCredentials;

impl CredentialsProvider for AnonymousCredentials {
    async fn credentials(&self) -> Result<(String, Password), AuthError> {
        Ok((String::new(), Password::new(Vec::new())))
    }
}

/// Decides whether and when the driver connects again after a connection attempt or session
/// ended.
///
/// The driver keeps the count of attempts in a row and hands it in with [`ReconnectContext`],
/// so a policy needs no state of its own and one value can serve several clients. The
/// default is [`crate::StandardReconnectPolicy`] (exponential backoff with jitter). A policy
/// that retries every transport outcome also retries a proxy refusing its credentials
/// ([`TransportError::ProxyRefused`](crate::TransportError::ProxyRefused) with status 407),
/// which can lock the proxy account.
///
/// # Examples
///
/// Give up after five failures in a row, otherwise wait a fixed two seconds:
///
/// ```
/// use std::time::Duration;
/// use mqtt_glide::{ConnectionOutcome, ReconnectContext, ReconnectPolicy};
///
/// struct FiveTries;
///
/// impl ReconnectPolicy for FiveTries {
///     fn delay_after(&self, outcome: &ConnectionOutcome, ctx: &ReconnectContext) -> Option<Duration> {
///         match outcome {
///             ConnectionOutcome::Shutdown(_) | ConnectionOutcome::Fatal(_) => None,
///             _ if ctx.attempt > 5 => None,
///             _ => Some(Duration::from_secs(2)),
///         }
///     }
/// }
///
/// let ctx = ReconnectContext::new(6, None);
/// let outcome = ConnectionOutcome::Transport(mqtt_glide::TransportError::Connection("refused".into()));
/// assert_eq!(FiveTries.delay_after(&outcome, &ctx), None);
/// ```
pub trait ReconnectPolicy: Send + Sync {
    /// Delay before the next connect attempt after `outcome`; `None` stops the driver.
    ///
    /// Not called for a shutdown (asked for, or the last handle dropped), an application error
    /// (the driver stops), nor a broker redirect the client follows (it connects to the other
    /// server at once).
    fn delay_after(&self, outcome: &ConnectionOutcome, ctx: &ReconnectContext) -> Option<Duration>;

    /// How long a session must stay up to end a streak of failures: the next
    /// [`ReconnectContext::attempt`] is 1 again. A session that ends sooner (a broker that
    /// accepts the connection and drops it) counts as one more attempt in a row.
    fn stable_after(&self) -> Duration {
        crate::DEFAULT_MAX_DELAY
    }
}

impl<T: ReconnectPolicy + ?Sized> ReconnectPolicy for Arc<T> {
    fn delay_after(&self, outcome: &ConnectionOutcome, ctx: &ReconnectContext) -> Option<Duration> {
        (**self).delay_after(outcome, ctx)
    }

    fn stable_after(&self) -> Duration {
        (**self).stable_after()
    }
}

/// What the driver knows about the attempts in a row when it asks the [`ReconnectPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReconnectContext {
    /// Attempts in a row that ended, this one included, since a session last stayed up for
    /// [`ReconnectPolicy::stable_after`] (or since the driver started). 1 for the first.
    pub attempt: u32,
    /// How long the session this outcome ended was connected; `None` if the attempt ended
    /// before the session was ready (dial, CONNACK or subscription restore failed).
    pub session_lasted: Option<Duration>,
    /// Of those attempts, the last ones in a row that ended with this same outcome, this one
    /// included: 1 when the one before ended otherwise. The peer's wording does not count (a
    /// proxy's reason phrase, a broker's Reason String). A proxy that refuses the credentials
    /// after a network outage, say, counts from its first refusal.
    pub same_in_row: u32,
}

impl ReconnectContext {
    /// A context, for testing a policy: every attempt so far ended with this outcome.
    pub fn new(attempt: u32, session_lasted: Option<Duration>) -> Self {
        Self {
            attempt,
            session_lasted,
            same_in_row: attempt,
        }
    }

    /// The same context with `same_in_row` attempts in a row that ended with this outcome.
    pub fn same_in_row(mut self, same_in_row: u32) -> Self {
        self.same_in_row = same_in_row;
        self
    }
}

/// Never reconnects — a single connect attempt then stop.
///
/// For tests and one-shot tools whose dropped connection should stay dropped; pass it to
/// [`ClientBuilder::reconnect`], which otherwise uses [`crate::StandardReconnectPolicy::default`].
#[derive(Debug, Default, Clone, Copy)]
pub struct NoReconnect;

impl ReconnectPolicy for NoReconnect {
    fn delay_after(&self, _outcome: &ConnectionOutcome, _ctx: &ReconnectContext) -> Option<Duration> {
        None
    }
}

/// Erased credentials provider stored inside [`Connection`].
#[derive(Clone)]
pub(crate) struct SharedCredentials(Arc<dyn CredentialsErased>);

impl std::fmt::Debug for SharedCredentials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("SharedCredentials").finish_non_exhaustive()
    }
}

type CredentialFuture<'a> = Pin<Box<dyn Future<Output = Result<(String, Password), AuthError>> + Send + 'a>>;
type InvalidateFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

trait CredentialsErased: Send + Sync {
    fn credentials(&self) -> CredentialFuture<'_>;

    fn invalidate(&self) -> InvalidateFuture<'_>;
}

impl<T: CredentialsProvider + 'static> CredentialsErased for T {
    fn credentials(&self) -> CredentialFuture<'_> {
        Box::pin(CredentialsProvider::credentials(self))
    }

    fn invalidate(&self) -> InvalidateFuture<'_> {
        Box::pin(CredentialsProvider::invalidate(self))
    }
}

impl SharedCredentials {
    /// Boxes any [`CredentialsProvider`] for storage in the driver.
    pub(crate) fn new(provider: impl CredentialsProvider + 'static) -> Self {
        Self(Arc::new(provider))
    }

    /// Fetches credentials for the next CONNECT.
    pub(crate) async fn credentials(&self) -> Result<(String, Password), AuthError> {
        self.0.credentials().await
    }

    /// Invalidates cached credentials after a broker auth rejection.
    pub(crate) async fn invalidate(&self) {
        self.0.invalidate().await;
    }
}

/// Completion handle for an outbound PUBLISH started by [`MqttClient::start_publish`] or
/// [`MqttClient::try_start_publish`] (or the builder's `start` / `try_start`).
///
/// [`Self::wait`] completes after the frame is **encoded into the connection write buffer**
/// for QoS 0 (not necessarily flushed to the socket or received by the broker), or after
/// the matching PUBACK for QoS 1.
///
/// # Drop behavior
///
/// Dropping this handle without waiting means the publish result is discarded. A PUBLISH
/// still queued on the command channel at that point may be skipped without a packet id
/// being allocated; once the write task has encoded the frame, the publish proceeds —
/// for QoS 1 the driver-side waiter remains until PUBACK or session teardown, matching
/// the behavior of dropping a [`MqttClient::publish`] future while it awaits completion.
/// The acknowledgement timeout starts only when [`Self::wait`] is polled.
#[derive(Debug)]
pub struct PublishCompletion {
    ticket: PublishTicket,
    ack_timeout: Option<Duration>,
    ack_deadlines: AckDeadlines,
}

impl PublishCompletion {
    /// Waits for the outbound PUBLISH to complete and returns the broker's answer.
    ///
    /// QoS 0 completes after the PUBLISH is encoded into the connection write buffer (not
    /// necessarily flushed or broker-received). QoS 1 completes after the matching PUBACK.
    /// Waits up to the acknowledgement timeout ([`ConnectOptions::ack_timeout`], or the one
    /// set with [`PublishBuilder::ack_timeout`]), then fails with
    /// [`ClientError::Timeout`]. For QoS 1 the
    /// [`PublishError::delivery`](crate::PublishError::delivery) of a timeout says whether the
    /// publish had been written (QoS 0: always `Unknown`); one that had not is never written
    /// afterwards.
    // Not `async`: returns the `wait_for` future itself, so the hot path keeps one layer.
    #[inline]
    pub fn wait(self) -> impl Future<Output = Result<PublishResponse, PublishError>> + Send {
        let ack_timeout = self.ack_timeout;
        self.wait_for(ack_timeout)
    }

    /// Like [`Self::wait`] with its own timeout; `None` waits until the PUBACK arrives or the
    /// publish fails for good (connection given up, session ended, shutdown).
    pub async fn wait_for(self, ack_timeout: Option<Duration>) -> Result<PublishResponse, PublishError> {
        let PublishCompletion {
            mut ticket,
            ack_deadlines,
            ..
        } = self;
        wait_ticket(&mut ticket, ack_timeout, &ack_deadlines).await
    }
}

/// Waits for a publish's answer, at most `ack_timeout`.
// Not `async`: hands back the inner future itself, so the hot path keeps one layer.
#[inline]
fn wait_ticket<'a>(
    ticket: &'a mut PublishTicket,
    ack_timeout: Option<Duration>,
    ack_deadlines: &'a AckDeadlines,
) -> impl Future<Output = Result<PublishResponse, PublishError>> + Send + 'a {
    wait_ticket_within(ticket, ack_timeout, ack_timeout, ack_deadlines)
}

/// [`wait_ticket`] that waits `wait` of the timeout `ack_timeout` (what an earlier wait for
/// room left of it); a timeout names `ack_timeout`.
async fn wait_ticket_within(
    ticket: &mut PublishTicket,
    ack_timeout: Option<Duration>,
    wait: Option<Duration>,
    ack_deadlines: &AckDeadlines,
) -> Result<PublishResponse, PublishError> {
    let received = match ack_timeout.zip(wait) {
        Some((limit, wait)) => {
            // The driver's deadline sweeper while it runs, a runtime timer otherwise. Both look
            // at the answer first: one there already (the oldest publish of a window) starts no
            // timeout.
            let answer = if let Some(race) = ack_deadlines.race(wait, &mut ticket.rx) {
                race.await.ok()
            } else {
                timeout(wait, &mut ticket.rx).await.ok()
            };
            match answer {
                Some(received) => received,
                None => {
                    let delivery = match ticket.abandon() {
                        Abandoned::NotWritten => Delivery::NotSent,
                        Abandoned::MaybeWritten => Delivery::Unknown,
                        Abandoned::Completed(result) => return completed(result, ticket),
                    };
                    return Err(PublishError {
                        error: ClientError::Timeout(limit),
                        delivery,
                    });
                }
            }
        }
        None => (&mut ticket.rx).await,
    };
    match received {
        Ok(result) => completed(result, ticket),
        // The driver dropped the publish without an answer (its task ended).
        Err(_closed) => completed(Err(ClientError::Stopped), ticket),
    }
}

/// Turns the write task's answer into the caller's result, classifying a failure.
fn completed(
    result: Result<PublishResponse, ClientError>,
    ticket: &PublishTicket,
) -> Result<PublishResponse, PublishError> {
    result.map_err(|error| {
        let delivery = if let ClientError::PublishRejected(rejection) = &error {
            // A refused resend says nothing about the first transmission.
            if rejection.resent {
                Delivery::Unknown
            } else {
                Delivery::Rejected
            }
        } else if ticket.written() {
            Delivery::Unknown
        } else {
            Delivery::NotSent
        };
        PublishError { error, delivery }
    })
}

/// Cloneable command handle — sends application commands over a bounded channel.
///
/// Subscribe / unsubscribe await SUBACK / UNSUBACK with per-filter reason codes.
/// Publish: QoS 0 completes on encode; QoS 1 awaits PUBACK.
/// [`MqttClient::publish`] is the fluent entry point; [`MqttClient::send`] takes a ready
/// [`Publish`]; [`MqttClient::publish_window`] pipelines bursts.
///
/// Created by [`connect`], or by [`ClientBuilder`], which applies defaults and spawns the driver.
///
/// The connection lives as long as a handle: dropping the last one (clones and
/// [`Requester`](crate::Requester)s count) shuts the driver down like [`Self::shutdown`],
/// except that the broker still publishes the Will, and the session phase ends as
/// [`ShutdownError::ClientDropped`](crate::ShutdownError::ClientDropped). Keep a handle for as
/// long as you read the inbound sink. A handle the driver itself holds (inside an `on_inbound`
/// closure, a [`LifecycleHook`] or a credentials provider) keeps it running until
/// [`Self::shutdown`]. Dropping the last handle does not wait for the drain; at process exit
/// call [`Self::shutdown`], which returns once the driver has finished (bounded).
#[derive(Debug, Clone)]
#[must_use = "dropping the last handle shuts the connection down"]
pub struct MqttClient {
    /// Shared sender replaced by the driver on each reconnect session (lock-free load).
    command_tx: Arc<ArcSwap<CommandSender>>,
    /// Shared by the clones of this handle; the last one dropped shuts the driver down.
    handles: Arc<Handles>,
    /// Deadline waiting for PUBACK / SUBACK / UNSUBACK (from [`ConnectOptions::ack_timeout`]).
    pub(crate) ack_timeout: Duration,
    /// Set by the driver between Connected and Disconnected.
    connected: Arc<AtomicBool>,
    /// Set by the driver while a connection is up, also before Connected while subscriptions
    /// are restored: what [`ConnectOptions::fail_fast_when_disconnected`] asks.
    link_up: Arc<AtomicBool>,
    /// [`ConnectOptions::fail_fast_when_disconnected`].
    fail_fast_when_disconnected: bool,
    /// [`ConnectOptions::shutdown_timeout`] plus [`SHUTDOWN_WAIT_GRACE`].
    shutdown_wait: Duration,
    /// Session phase watch (the same one [`connect`] returns), for [`Self::session_phase`].
    phase: watch::Receiver<SessionPhase>,
    /// For [`Self::refused_subscriptions`].
    refused: watch::Receiver<Vec<crate::RefusedSubscription>>,
    /// Response routing for [`crate::Requester`] (shared with the driver's read path).
    router: Arc<crate::request::ResponseRouter>,
    /// Re-authentication requests to the read task; `None` without an authenticator.
    reauth: Option<Arc<crate::connection::reauth::ReauthRequests>>,
    /// Acknowledgement timeouts of publishes, swept by the driver.
    ack_deadlines: AckDeadlines,
    /// Counters kept by the driver.
    #[cfg(feature = "stats")]
    stats: crate::stats::Stats,
}

/// The shutdown signals every clone of a client handle shares. Dropped with the last handle,
/// which shuts the driver down as [`MqttClient::shutdown`] does, unless that ran already.
#[derive(Debug)]
struct Handles {
    /// Set by [`MqttClient::shutdown`]. Checked on every command, so it is a plain atomic:
    /// `CancellationToken::is_cancelled` takes a mutex.
    shutting_down: AtomicBool,
    /// Cancels the driver during connect/backoff when no write task is listening.
    cancel: CancellationToken,
    /// Priority graceful-shutdown signal — not starved by a full command channel. Only the
    /// write task may await it (it holds one waker); handles only signal it.
    shutdown_notify: crate::connection::StopSignal,
    /// Tells the driver the shutdown came from the last handle being dropped.
    dropped: Arc<AtomicBool>,
}

impl Handles {
    fn shut_down(&self) {
        self.shutdown_notify.cancel();
        self.cancel.cancel();
    }
}

impl Drop for Handles {
    fn drop(&mut self) {
        if !self.shutting_down.load(Ordering::Acquire) {
            // Before the tokens: the driver reads it once they woke it.
            self.dropped.store(true, Ordering::Release);
            self.shut_down();
        }
    }
}

/// Time [`MqttClient::shutdown`] gives the driver after the drain budget to write DISCONNECT
/// and close the connection.
const SHUTDOWN_WAIT_GRACE: Duration = Duration::from_secs(1);

impl MqttClient {
    /// Subscribes to `response_topic` (QoS 1) and returns a [`crate::Requester`] that sends
    /// requests and awaits their responses there (MQTT 5 request / response, §4.10).
    ///
    /// Pick a topic only this client uses (for example including its client id) that the
    /// broker's ACLs allow it to subscribe to; no wildcards and no `$share/` prefix. Responses
    /// on it are routed to the waiting requests and never reach the inbound sink. The
    /// subscription is restored on reconnect like any other. Requesters on one
    /// topic are made and closed one after another; a call waits up to
    /// [`ConnectOptions::ack_timeout`] for its turn.
    ///
    /// # Errors
    ///
    /// Those of [`Self::subscribe`], and [`ClientError::SubscribeRefused`] when the broker
    /// refuses the response topic. As there, a timeout is an unknown outcome: the broker may
    /// still grant the subscription, and the client then keeps and restores it while its
    /// messages reach the inbound sink. [`Self::unsubscribe`] the topic to be sure.
    pub async fn requester(&self, response_topic: impl Into<ByteString>) -> Result<crate::Requester, ClientError> {
        crate::Requester::subscribe(self, response_topic.into()).await
    }

    pub(crate) fn response_router(&self) -> Arc<crate::request::ResponseRouter> {
        Arc::clone(&self.router)
    }

    /// The command channel the driver takes commands from, without a client handle: holding
    /// it does not keep the driver running.
    pub(crate) fn command_channel(&self) -> Arc<ArcSwap<CommandSender>> {
        Arc::clone(&self.command_tx)
    }

    /// A receiver for the session phase: the current value plus every change.
    ///
    /// The same watch [`connect`] returns, also reachable when the client came from
    /// [`ClientBuilder::connect`]. Wait for readiness with
    /// `client.session_phase().wait_for(|p| matches!(p, SessionPhase::Connected { .. }))`.
    /// For a cheap snapshot use [`Self::is_connected`].
    pub fn session_phase(&self) -> watch::Receiver<SessionPhase> {
        self.phase.clone()
    }

    /// Subscriptions the broker refused to restore after a reconnect: the current list plus
    /// every change. Empty once every subscription is active, or while a restore still waits:
    /// a filter whose SUBACK a lost connection took along is not listed, and may or may not be
    /// active at the broker until it is asked for again.
    ///
    /// When the broker has no session for the client (Clean Start, or the session expired), the
    /// client subscribes again to everything the application subscribed to. A filter the broker
    /// refuses then (an ACL revoked meanwhile, a quota) does not end the connection: it stays
    /// listed here with the SUBACK reason code, and the client asks again on the same
    /// connection, first after about 5 s, then doubling up to every 5 min, until the broker
    /// grants it or the application calls [`Self::unsubscribe`] for it. Each refusal is also
    /// logged at `warn`. A filter the broker's CONNACK says it does not accept (Wildcard or
    /// Shared Subscription Available 0), or one too long for its Maximum Packet Size, is not
    /// sent on that connection at all; it is listed with a reason string saying why and
    /// restored on the next connection that takes it.
    ///
    /// A non-empty list means messages on those filters are not arriving, which makes it a
    /// natural health check:
    ///
    /// ```no_run
    /// # fn report_degraded(_: &[mqtt_glide::RefusedSubscription]) {}
    /// # async fn example(client: mqtt_glide::MqttClient) {
    /// let mut refused = client.refused_subscriptions();
    /// while refused.changed().await.is_ok() {
    ///     report_degraded(&refused.borrow_and_update());
    /// }
    /// # }
    /// ```
    ///
    /// A refusal of [`Self::subscribe`] itself is not listed: that answer goes to the caller.
    /// Only a broker that does not answer a restoring SUBSCRIBE at all within
    /// [`ConnectOptions::ack_timeout`] makes the client reconnect.
    pub fn refused_subscriptions(&self) -> watch::Receiver<Vec<crate::RefusedSubscription>> {
        self.refused.clone()
    }

    /// Re-authenticates on the open connection (§4.12.1): runs a fresh exchange of the
    /// [`Authenticator`](crate::Authenticator), for example with a renewed token, while
    /// publishes, subscriptions and inbound messages carry on. Resolves when the broker
    /// accepted (AUTH 0x00 Success, and [`AuthExchange::finish`](crate::AuthExchange::finish)
    /// agreed). Calls made during an exchange run after it.
    ///
    /// The exchange runs on the connection's read task. Each step (an authenticator call, the
    /// broker's answer counted from when the AUTH was written) has
    /// [`ConnectOptions::ack_timeout`], but time the read task waits for room in a full
    /// inbound sink does not count, so with a stalled consumer or a socket that takes nothing
    /// the call is not bounded in wall-clock time. When it must finish by a token's expiry, wrap it in your
    /// own timeout.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use bytes::Bytes;
    /// # use mqtt_glide::{AuthError, AuthExchange, Authenticator};
    /// # struct Scram;
    /// # struct ScramExchange;
    /// # impl Authenticator for Scram {
    /// #     type Exchange = ScramExchange;
    /// #     fn method(&self) -> &str { "SCRAM-SHA-256" }
    /// #     async fn start(&self) -> Result<(ScramExchange, Option<Bytes>), AuthError> { Ok((ScramExchange, None)) }
    /// # }
    /// # impl AuthExchange for ScramExchange {
    /// #     async fn respond(&mut self, _: Option<Bytes>) -> Result<Option<Bytes>, AuthError> { Ok(None) }
    /// # }
    /// # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
    /// use mqtt_glide::ClientBuilder;
    ///
    /// let client = ClientBuilder::new("mqtts://broker.internal:8883")?
    ///     .authenticator(Scram)
    ///     .discard_inbound()
    ///     .connect()
    ///     .await?;
    ///
    /// // Later, for example before a token runs out: a fresh exchange on the open connection.
    /// client.reauthenticate().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// - [`ClientError::Invalid`]: no [`ConnectOptions::authenticator`] is set.
    /// - [`ClientError::NotConnected`]: no connection is up, or a new one is still restoring
    ///   the subscriptions (before [`SessionPhase::Connected`](crate::SessionPhase::Connected));
    ///   the next one authenticates afresh.
    /// - [`ClientError::Backpressure`]: several re-authentications are waiting already.
    /// - [`ClientError::Auth`]: the authenticator failed, or the broker refused the client
    ///   (DISCONNECT 0x87 Not authorized, or 0x8C Bad authentication method as
    ///   [`AuthError::BadAuthenticationMethod`](crate::AuthError::BadAuthenticationMethod)). The connection was
    ///   closed, unless [`Authenticator::start`](crate::Authenticator::start) failed or its
    ///   AUTH would exceed the broker's Maximum Packet Size (nothing was sent then); the
    ///   client reconnects per its [`ReconnectPolicy`] and authenticates anew.
    /// - [`ClientError::Timeout`]: the broker did not answer an AUTH within
    ///   [`ConnectOptions::ack_timeout`]; the connection was closed.
    /// - [`ClientError::ConnectionLost`]: the connection ended otherwise during the exchange,
    ///   also by a [`Self::shutdown`] that came while it ran.
    /// - [`ClientError::ShuttingDown`]: [`Self::shutdown`] was called before.
    pub async fn reauthenticate(&self) -> Result<(), ClientError> {
        let Some(requests) = &self.reauth else {
            return Err(ClientError::Invalid(
                "re-authentication needs an authenticator (ConnectOptions::authenticator)".into(),
            ));
        };
        if self.handles.shutting_down.load(Ordering::Acquire) {
            return Err(ClientError::ShuttingDown);
        }
        // The request belongs to this connection: when it ends, the caller learns at once,
        // not after the next connection came up and dropped the stale request.
        let mut phase = self.phase.clone();
        let generation = match &*phase.borrow_and_update() {
            SessionPhase::Connected { generation, .. } => *generation,
            _ => return Err(ClientError::NotConnected),
        };
        let (reply, mut answer) = oneshot::channel();
        requests
            .push(generation, reply)
            .map_err(|_| ClientError::Backpressure(crate::BackpressureKind::Reauthentication))?;
        let ended = phase.wait_for(
            |phase| !matches!(phase, SessionPhase::Connected { generation: current, .. } if *current == generation),
        );
        tokio::select! {
            // The read task answers before the driver publishes the end of the connection,
            // so a broker's refusal still wins over the plain loss.
            biased;
            answered = &mut answer => answered.unwrap_or(Err(ClientError::ConnectionLost)),
            // The answer may have come between the two polls of this select.
            _ = ended => answer.try_recv().unwrap_or(Err(ClientError::ConnectionLost)),
        }
    }

    /// Whether a session is currently up (between `Connected` and `Disconnected`). After a
    /// reconnect that restores subscriptions, only once the broker answered them (see
    /// [`SessionPhase::Connected`]). `Disconnected` follows
    /// [`CredentialsProvider::invalidate`](crate::CredentialsProvider::invalidate), so this stays
    /// `true` while that runs.
    ///
    /// A snapshot: the connection can drop right after this returns. For readiness waits use
    /// the [`SessionPhase`] watch or a [`LifecycleHook`].
    #[inline]
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    /// What the connection has done since [`connect`], across reconnects: sessions,
    /// publishes in and out, acknowledgements, the outbound window, bytes (`stats` feature).
    ///
    /// Cheap enough to call on every metrics scrape: a few dozen relaxed atomic loads. The
    /// crate does not pick a metrics system; export the fields to whichever the application
    /// uses. Errors the caller already sees (a publish ack timeout, backpressure) are not
    /// counted here.
    ///
    /// Counting costs a relaxed load and store per event, on a counter only the task that
    /// owns it writes: no lock, no read-modify-write, no cache line shared with other
    /// connections. An interleaved comparison with the feature on and off found no difference
    /// beyond the run-to-run spread.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn demo(client: mqtt_glide::MqttClient) {
    /// let mut every = tokio::time::interval(std::time::Duration::from_secs(15));
    /// loop {
    ///     every.tick().await;
    ///     let stats = client.stats();
    ///     tracing::info!(
    ///         reconnects = stats.connection.connects.saturating_sub(1),
    ///         sent = stats.outbound.publishes_qos1,
    ///         rejected = stats.outbound.publishes_rejected,
    ///         awaiting_ack = stats.outbound.awaiting_ack,
    ///         sink_stalls = stats.inbound.handoff_stalls,
    ///         "mqtt"
    ///     );
    /// }
    /// # }
    /// ```
    #[cfg(feature = "stats")]
    pub fn stats(&self) -> crate::ClientStats {
        let commands = self.command_tx.load();
        self.stats.snapshot(commands.max_capacity() - commands.capacity())
    }

    /// Whether the driver has a connection up (see [`Self::check_accepting`]).
    #[cfg(test)]
    pub(crate) fn link_up_for_test(&self) -> bool {
        self.link_up.load(Ordering::Acquire)
    }

    /// Refuses a command before it is queued: shutting down, or disconnected in fail-fast mode.
    #[inline]
    pub(crate) fn check_accepting(&self) -> Result<(), ClientError> {
        if self.handles.shutting_down.load(Ordering::Acquire) {
            return Err(ClientError::ShuttingDown);
        }
        // The link, not Connected: while subscriptions are restored, commands go out at once.
        if self.fail_fast_when_disconnected && !self.link_up.load(Ordering::Acquire) {
            return Err(ClientError::NotConnected);
        }
        Ok(())
    }

    /// Sends a command without waiting, mapping a full channel to [`ClientError::Backpressure`].
    #[inline]
    fn try_send_command(&self, command: ClientCommand) -> Result<(), ClientError> {
        self.check_accepting()?;
        // ArcSwap load — no lock across await; sender is only swapped on reconnect.
        self.command_tx.load().try_send(command).map_err(|error| match error {
            TrySendError::Full(_) => ClientError::Backpressure(crate::BackpressureKind::CommandQueue),
            TrySendError::Closed(_) => ClientError::Stopped,
        })
    }

    /// Sends a command, waiting up to [`ConnectOptions::ack_timeout`] for channel room.
    ///
    /// Fast path is a plain `try_send`. When full, reserves a slot on the current sender;
    /// if that sender closes because the driver swapped it on reconnect, retries on the
    /// new one. Times out with [`ClientError::Backpressure`]. Returns what is left of the timeout
    /// for the acknowledgement: one deadline bounds both waits.
    async fn send_command_within(&self, command: ClientCommand) -> Result<Duration, ClientError> {
        match self.try_send_or_return(command)? {
            None => Ok(self.ack_timeout),
            // Boxed so the rare wait state (timer + reserve) does not inflate every
            // publish future on the hot path.
            #[allow(clippy::expect_used, reason = "a limit leaves a rest")]
            Some(command) => Ok(Box::pin(self.wait_for_room(command, Some(self.ack_timeout)))
                .await?
                .expect("a limit leaves a rest")),
        }
    }

    /// `try_send`, handing the command back when the channel is full.
    #[inline]
    fn try_send_or_return(&self, command: ClientCommand) -> Result<Option<ClientCommand>, ClientError> {
        self.check_accepting()?;
        match self.command_tx.load().try_send(command) {
            Ok(()) => Ok(None),
            Err(TrySendError::Full(command)) => Ok(Some(command)),
            Err(TrySendError::Closed(_)) => Err(ClientError::Stopped),
        }
    }

    /// Waits for room in the command channel, up to `limit` (`None`: without one), and returns
    /// what is left of it.
    #[cold]
    async fn wait_for_room(
        &self,
        command: ClientCommand,
        limit: Option<Duration>,
    ) -> Result<Option<Duration>, ClientError> {
        let deadline = limit.map(crate::util::deadline_after);
        loop {
            let sender = self.command_tx.load_full();
            // No select on the shutdown signal: it holds one waker, the write task's. Shutdown
            // closes the channel instead, which ends `reserve` here.
            let reserved = match deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, sender.reserve()).await,
                None => Ok(sender.reserve().await),
            };
            match reserved {
                Ok(Ok(permit)) => {
                    permit.send(command);
                    return Ok(deadline.map(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now())));
                }
                Ok(Err(_closed)) if self.handles.shutting_down.load(Ordering::Acquire) => {
                    return Err(ClientError::ShuttingDown);
                }
                Ok(Err(_closed)) if !Arc::ptr_eq(&sender, &self.command_tx.load_full()) => continue,
                Ok(Err(_closed)) => return Err(ClientError::Stopped),
                Err(_elapsed) => {
                    return Err(ClientError::Backpressure(crate::BackpressureKind::CommandQueue));
                }
            }
        }
    }

    /// Starts a fluent PUBLISH of `payload` to `topic`; `.await` it to send.
    ///
    /// Defaults: QoS 0, retain `false`, no properties. Awaiting waits for room in the
    /// command channel, then for completion — encoded into the write buffer for QoS 0
    /// (not necessarily flushed or broker-received), the matching `PUBACK` for QoS 1.
    /// QoS 1 publishes beyond the broker's Receive Maximum wait in order for a free slot, without
    /// holding up subscribe and unsubscribe; once 32 wait, the command channel fills. Publishes
    /// still waiting when the connection drops go out on the next one, if their caller still
    /// waits for them.
    /// Both waits together are bounded by one [`ConnectOptions::ack_timeout`], or the one set
    /// per publish with [`PublishBuilder::ack_timeout`]: [`ClientError::Backpressure`] when it ran
    /// out before there was room, [`ClientError::Timeout`] after. Returns the broker's
    /// [`PublishResponse`](crate::PublishResponse), or a [`PublishError`](crate::PublishError)
    /// that says whether the broker can have the message.
    ///
    /// `topic` / `payload` take the same types as [`Publish::new`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use mqtt_glide::QoS;
    ///
    /// # async fn demo(client: mqtt_glide::MqttClient) -> Result<(), mqtt_glide::ClientError> {
    /// client.publish("t/example", "hello").await?;
    /// client
    ///     .publish("t/status", "online")
    ///     .qos(QoS::AtLeastOnce)
    ///     .retain(true)
    ///     .user_property("source", "edge-01")
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    #[inline]
    pub fn publish(&self, topic: impl Into<ByteString>, payload: impl Into<Bytes>) -> PublishBuilder<'_> {
        PublishBuilder::new(self, Publish::new(topic, payload))
    }

    /// Sends a ready [`Publish`] (or a [`PublishMessage`](crate::PublishMessage) as QoS 0) and waits for completion.
    ///
    /// Same waiting and errors as awaiting [`Self::publish`].
    // Not `async`: returns the `send_with` future itself, so the hot path keeps one layer.
    #[inline]
    pub fn send(
        &self,
        publish: impl Into<Publish>,
    ) -> impl Future<Output = Result<PublishResponse, PublishError>> + Send + '_ {
        self.send_with(publish.into(), Some(self.ack_timeout))
    }

    /// [`Self::send`] with the completion bounded by `ack_timeout` (see
    /// [`PublishCompletion::wait_for`]).
    pub(crate) async fn send_with(
        &self,
        publish: Publish,
        ack_timeout: Option<Duration>,
    ) -> Result<PublishResponse, PublishError> {
        // Flat on purpose: one future layer and a sync `try_send` on the hot path.
        let (command, mut ticket) = Self::publish_command(publish).map_err(PublishError::not_sent)?;
        if let Some(command) = self.try_send_or_return(command).map_err(PublishError::not_sent)? {
            // One deadline for both waits: the acknowledgement gets what the room left.
            let left = Box::pin(self.wait_for_room(command, ack_timeout))
                .await
                .map_err(PublishError::not_sent)?;
            return wait_ticket_within(&mut ticket, ack_timeout, left, &self.ack_deadlines).await;
        }
        wait_ticket(&mut ticket, ack_timeout, &self.ack_deadlines).await
    }

    /// Enqueues a PUBLISH without waiting at all and returns its completion handle; the
    /// non-blocking form of [`Self::start_publish`] (like `try_send` and `send` on a channel).
    ///
    /// A full command channel returns [`ClientError::Backpressure`] immediately (no handle is
    /// created). QoS 2 returns
    /// [`ClientError::Invalid`]. Call [`PublishCompletion::wait`] to observe the
    /// result; `packet_id` / `dup` are assigned by the connection driver.
    #[inline]
    pub fn try_start_publish(&self, publish: impl Into<Publish>) -> Result<PublishCompletion, PublishError> {
        self.try_start_publish_with(publish.into(), Some(self.ack_timeout))
    }

    pub(crate) fn try_start_publish_with(
        &self,
        publish: Publish,
        ack_timeout: Option<Duration>,
    ) -> Result<PublishCompletion, PublishError> {
        let enqueue = || {
            let (command, ticket) = Self::publish_command(publish)?;
            self.try_send_command(command)?;
            Ok(self.completion(ticket, ack_timeout))
        };
        enqueue().map_err(PublishError::not_sent)
    }

    /// Enqueues a PUBLISH and returns its completion handle without waiting for the
    /// completion itself: waits up to [`ConnectOptions::ack_timeout`] for room in the command
    /// channel ([`ClientError::Backpressure`] after that), then returns. Call
    /// [`PublishCompletion::wait`] to observe the result. [`Self::try_start_publish`] fails at
    /// once on a full channel instead.
    #[inline]
    pub fn start_publish(
        &self,
        publish: impl Into<Publish>,
    ) -> impl Future<Output = Result<PublishCompletion, PublishError>> + Send + '_ {
        self.start_publish_with(publish.into(), Some(self.ack_timeout))
    }

    pub(crate) async fn start_publish_with(
        &self,
        publish: Publish,
        ack_timeout: Option<Duration>,
    ) -> Result<PublishCompletion, PublishError> {
        let ticket = self.start_publish_ticket(publish, ack_timeout).await?;
        Ok(self.completion(ticket, ack_timeout))
    }

    /// [`Self::start_publish_with`] without the handle: [`PublishWindow`] keeps the ticket.
    pub(crate) async fn start_publish_ticket(
        &self,
        publish: Publish,
        ack_timeout: Option<Duration>,
    ) -> Result<PublishTicket, PublishError> {
        let (command, ticket) = Self::publish_command(publish).map_err(PublishError::not_sent)?;
        if let Some(command) = self.try_send_or_return(command).map_err(PublishError::not_sent)? {
            Box::pin(self.wait_for_room(command, ack_timeout))
                .await
                .map_err(PublishError::not_sent)?;
        }
        Ok(ticket)
    }

    /// Waits on a ticket of [`Self::start_publish_ticket`], at most the acknowledgement timeout.
    pub(crate) fn wait_window_ticket<'a>(
        &'a self,
        ticket: &'a mut PublishTicket,
    ) -> impl Future<Output = Result<PublishResponse, PublishError>> + Send + 'a {
        wait_ticket(ticket, Some(self.ack_timeout), &self.ack_deadlines)
    }

    fn publish_command(publish: Publish) -> Result<(ClientCommand, PublishTicket), ClientError> {
        if publish.qos == QoS::ExactlyOnce {
            return Err(ClientError::Invalid("QoS 2 publish is not supported".into()));
        }
        let (reply, ticket) = publish_reply(publish.qos == QoS::AtLeastOnce);
        let command = ClientCommand::Publish {
            message: publish.message,
            qos: publish.qos,
            retain: publish.retain,
            reply,
        };
        Ok((command, ticket))
    }

    /// The handle the caller waits on; [`Self::send_with`] waits on the ticket itself.
    fn completion(&self, ticket: PublishTicket, ack_timeout: Option<Duration>) -> PublishCompletion {
        PublishCompletion {
            ticket,
            ack_timeout,
            ack_deadlines: self.ack_deadlines.clone(),
        }
    }

    /// Starts a sliding-window pipeline over [`Self::start_publish`] (no task per message).
    ///
    /// [`PublishWindow::push`] enqueues, then [`PublishWindow::drain`] after the burst.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::num::NonZeroUsize;
    ///
    /// use mqtt_glide::{Publish, QoS};
    ///
    /// # async fn demo(client: mqtt_glide::MqttClient) -> Result<(), mqtt_glide::ClientError> {
    /// let mut pipe = client.publish_window(NonZeroUsize::new(64).expect("nz"));
    /// for i in 0..1_000 {
    ///     pipe.push(Publish::new(format!("out/{i}"), "x").qos(QoS::AtLeastOnce)).await?;
    /// }
    /// pipe.drain().await?;
    /// # Ok(())
    /// # }
    /// ```
    #[inline]
    pub fn publish_window(&self, capacity: NonZeroUsize) -> PublishWindow<'_> {
        PublishWindow::new(self, capacity)
    }

    /// Publishes every message through an internal [`PublishWindow`] of `window` capacity.
    ///
    /// Each item carries its own QoS / retain / properties ([`Publish`]; a bare
    /// [`PublishMessage`](crate::PublishMessage) is QoS 0). An empty iterator completes immediately. Stops at the
    /// first error (same as [`PublishWindow::drain`]); which message failed, and what became of the
    /// later ones, the error does not say. Start the publishes yourself
    /// ([`Self::start_publish`]) and wait on each completion where that matters.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::num::NonZeroUsize;
    ///
    /// use mqtt_glide::{Publish, QoS};
    ///
    /// # async fn demo(client: mqtt_glide::MqttClient) -> Result<(), mqtt_glide::ClientError> {
    /// let messages = ["a", "b"].map(|p| Publish::new("out", p).qos(QoS::AtLeastOnce));
    /// client.publish_batch(messages, NonZeroUsize::new(64).expect("nz")).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn publish_batch(
        &self,
        messages: impl IntoIterator<Item = impl Into<Publish>>,
        window: NonZeroUsize,
    ) -> Result<(), PublishError> {
        let mut pipe = self.publish_window(window);
        for message in messages {
            pipe.push(message).await?;
        }
        pipe.drain().await
    }

    /// Subscribes to one or more topic filters and returns **per-filter** reason codes plus
    /// the broker's Reason String and User Properties from its SUBACK
    /// ([`SubscribeResponse`](crate::SubscribeResponse), which reads like the reason list).
    ///
    /// Reason codes are not collapsed to a single bool — callers must inspect each entry
    /// (e.g. [`SubscribeAckReason::NotAuthorized`](crate::SubscribeAckReason::NotAuthorized) vs granted QoS).
    ///
    /// A filter the broker's CONNACK says it does not accept (Wildcard or Shared Subscription
    /// Available 0) is not sent: the broker would end the connection over it. It gets the
    /// reason code the broker would give
    /// ([`WildcardSubscriptionsNotSupported`](crate::SubscribeAckReason::WildcardSubscriptionsNotSupported),
    /// [`SharedSubscriptionNotSupported`](crate::SubscribeAckReason::SharedSubscriptionNotSupported))
    /// in its place in the list, and the other filters go out as usual;
    /// [`ConnectOptions::enforce_server_subscription_capabilities`] turns this off.
    ///
    /// Accepts any [`IntoIterator`] of values convertible to [`Subscription`] — for example
    /// `[("topic", QoS::AtLeastOnce)]`, `[Subscription::new(...)]`, or a `Vec`.
    ///
    /// Awaits a matching SUBACK until [`ConnectOptions::ack_timeout`] elapses, then
    /// returns [`ClientError::Timeout`].
    ///
    /// On timeout the broker may still apply the subscription; a late SUBACK is then
    /// still recorded in the resubscribe registry (the packet id stays allocated until
    /// the ack, §2.2.1). Treat a timeout as "unknown outcome", not as "failed".
    pub async fn subscribe(
        &self,
        filters: impl IntoIterator<Item = impl Into<Subscription>>,
    ) -> Result<SubscribeResponse, ClientError> {
        self.subscribe_inner(filters, None).await
    }

    /// Like [`Self::subscribe`], tagging the subscriptions with Subscription Identifier `id`
    /// (§3.8.2.1.2): every inbound message they match carries `id` in
    /// [`InboundMessage::subscription_ids`](crate::InboundMessage::subscription_ids), so an
    /// application can route by subscription instead of re-matching topics. One identifier
    /// covers all `filters` of the call. The identifier survives reconnects (restored
    /// subscriptions keep it).
    ///
    /// `id` is at most 268 435 455 (the largest Variable Byte Integer); a larger one, or a
    /// broker that announced no support for identifiers (CONNACK; see
    /// [`ConnectOptions::enforce_server_subscription_capabilities`]), makes this fail with
    /// [`ClientError::Invalid`]. It has the type of the identifiers on inbound messages, so the
    /// same constant matches them.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::num::NonZeroU32;
    ///
    /// use mqtt_glide::{InboundMessage, QoS};
    ///
    /// const ALERTS: NonZeroU32 = NonZeroU32::new(1).unwrap();
    ///
    /// # async fn demo(client: mqtt_glide::MqttClient) -> Result<(), mqtt_glide::ClientError> {
    /// client.subscribe_with_id(ALERTS, [("site/+/alarm", QoS::AtLeastOnce)]).await?;
    /// # Ok(())
    /// # }
    /// fn is_alert(message: &InboundMessage) -> bool {
    ///     message.subscription_ids.contains(&ALERTS)
    /// }
    /// ```
    pub async fn subscribe_with_id(
        &self,
        id: NonZeroU32,
        filters: impl IntoIterator<Item = impl Into<Subscription>>,
    ) -> Result<SubscribeResponse, ClientError> {
        // The identifier is a Variable Byte Integer (§1.5.5).
        if id.get() > crate::codec::MAX_VARIABLE_LENGTH {
            return Err(ClientError::Invalid(detail!(
                "Subscription Identifier {id} above 268435455"
            )));
        }
        self.subscribe_inner(filters, Some(id)).await
    }

    async fn subscribe_inner(
        &self,
        filters: impl IntoIterator<Item = impl Into<Subscription>>,
        id: Option<NonZeroU32>,
    ) -> Result<SubscribeResponse, ClientError> {
        let filters: Vec<_> = filters
            .into_iter()
            .map(|sub| {
                let sub = sub.into();
                (sub.filter, sub.options)
            })
            .collect();
        let (reply_tx, reply_rx) = oneshot::channel();
        let command = ClientCommand::Subscribe {
            filters,
            id,
            reply: reply_tx,
        };
        let left = self.send_command_within(command).await?;
        await_ack(left, self.ack_timeout, reply_rx).await
    }

    /// Unsubscribes from topic filters and returns the UNSUBACK: **per-filter** reason codes
    /// plus Reason String and User Properties ([`UnsubscribeResponse`](crate::UnsubscribeResponse)).
    ///
    /// Accepts any [`IntoIterator`] of values convertible to [`ByteString`] (e.g. `["a/b"]`,
    /// `vec![…]`).
    ///
    /// Awaits a matching UNSUBACK until [`ConnectOptions::ack_timeout`] elapses, then
    /// returns [`ClientError::Timeout`].
    ///
    /// On timeout the broker may still apply the removal; a late UNSUBACK is then still
    /// recorded in the resubscribe registry. Treat a timeout as "unknown outcome".
    ///
    /// Await a [`Self::subscribe`] of the same filter before this, and this before another
    /// subscribe of it: the client applies acknowledgements in the order they arrive, and a
    /// SUBACK the broker sends after this call's UNSUBACK has the filter restored after the
    /// next reconnect.
    pub async fn unsubscribe(
        &self,
        filters: impl IntoIterator<Item = impl Into<ByteString>>,
    ) -> Result<UnsubscribeResponse, ClientError> {
        let filters: Vec<_> = filters.into_iter().map(Into::into).collect();
        let (reply_tx, reply_rx) = oneshot::channel();
        let left = self
            .send_command_within(ClientCommand::Unsubscribe {
                filters,
                reply: reply_tx,
            })
            .await?;
        await_ack(left, self.ack_timeout, reply_rx).await
    }

    /// The signal of [`Self::shutdown`], without waiting for the driver.
    pub(crate) fn request_shutdown(&self) {
        // Signalled via tokens, not the command channel, so a full channel cannot delay it.
        self.handles.shutting_down.store(true, Ordering::Release);
        self.handles.shut_down();
    }

    /// Requests graceful shutdown of the connection driver.
    ///
    /// From this call on, every client command fails with [`ClientError::ShuttingDown`]. An
    /// active session then drains, bounded by
    /// [`ConnectOptions::shutdown_timeout`]: queued publishes are sent (queued
    /// subscribes and unsubscribes fail with [`ClientError::ShuttingDown`]), QoS 1 publishes get
    /// their `PUBACK`s, a SUBSCRIBE or UNSUBSCRIBE already sent its acknowledgement, and the
    /// read task keeps delivering (and acknowledging) inbound messages until that is done.
    /// Then the client sends DISCONNECT
    /// and closes the connection. Whatever is still unacknowledged when the budget runs out
    /// fails with [`ClientError::ConnectionLost`].
    ///
    /// Only this discards the Will (DISCONNECT 0x00); dropping the last handle ends the
    /// connection the same way but has the broker publish it.
    ///
    /// Returns when the driver has finished: DISCONNECT sent and the connection closed, or at
    /// once from the connect and backoff phases. It waits no longer than the drain budget
    /// plus one second, so a driver that is not running (a [`Connection::run`] never
    /// spawned) or an `InboundSink` that awaits this call cannot make it hang; the drain then
    /// goes on without the caller. Every clone may call it; all of them wait. Like the other
    /// awaited calls it needs a Tokio runtime with the time driver, unless the driver has
    /// finished already.
    pub async fn shutdown(&self) {
        self.request_shutdown();
        // The driver holds the only sender of the phase watch: it closes when `run` returns
        // (after joining the session tasks) or its future is dropped.
        let mut phase = self.phase.clone();
        // Gone already: nothing to wait for, and no timer needed.
        if phase.has_changed().is_err() {
            return;
        }
        let finished = async { while phase.changed().await.is_ok() {} };
        let _ = timeout(self.shutdown_wait, finished).await;
    }

    /// Whether [`Self::shutdown`] was called.
    pub(crate) fn is_shutting_down(&self) -> bool {
        self.handles.shutting_down.load(Ordering::Acquire)
    }

    /// Test hook: fills the command channel with no-op commands.
    #[cfg(test)]
    #[inline]
    pub(crate) fn try_send_noop(&self) -> Result<(), ClientError> {
        self.try_send_command(ClientCommand::Noop)
    }

    /// Test hook: registers a QoS-1 publish waiter on the live write task (no encode).
    #[cfg(test)]
    #[inline]
    pub(crate) fn try_insert_publish_waiter(
        &self,
        packet_id: std::num::NonZeroU16,
        reply: crate::connection::PublishReply,
    ) -> Result<(), ClientError> {
        self.try_send_command(ClientCommand::InsertPublishWaiter { packet_id, reply })
    }

    /// Test hook: registers a subscribe waiter on the live write task (no encode).
    #[cfg(test)]
    #[inline]
    pub(crate) fn try_insert_subscribe_waiter(
        &self,
        packet_id: std::num::NonZeroU16,
        reply: crate::connection::SubscribeReply,
    ) -> Result<(), ClientError> {
        self.try_send_command(ClientCommand::InsertSubscribeWaiter { packet_id, reply })
    }

    /// Test hook: registers an unsubscribe waiter on the live write task (no encode).
    #[cfg(test)]
    #[inline]
    pub(crate) fn try_insert_unsubscribe_waiter(
        &self,
        packet_id: std::num::NonZeroU16,
        reply: crate::connection::UnsubscribeReply,
    ) -> Result<(), ClientError> {
        self.try_send_command(ClientCommand::InsertUnsubscribeWaiter { packet_id, reply })
    }
}

/// Waits `wait` for the acknowledgement; a timeout names `limit`, the whole budget.
async fn await_ack<T>(
    wait: Duration,
    limit: Duration,
    reply_rx: oneshot::Receiver<Result<T, ClientError>>,
) -> Result<T, ClientError> {
    match timeout(wait, reply_rx).await {
        Ok(Ok(result)) => result,
        Ok(Err(_closed)) => Err(ClientError::Stopped),
        Err(_elapsed) => Err(ClientError::Timeout(limit)),
    }
}

/// Establishes an MQTT 5 session and returns a client handle, driver, and phase watch.
///
/// `inbound` is the injectable [`InboundSink`] for inbound PUBLISH delivery (for example
/// a bounded `tokio::sync::mpsc::Sender`, or `flume::Sender` with the `flume` feature).
///
/// `lifecycle` is a required [`LifecycleHook`] (pass [`crate::NoopLifecycle`] for no side
/// effects). It receives synchronous [`SessionPhase`] callbacks (`Connected` /
/// `Disconnected` only); the returned [`watch::Receiver`] is the source of truth for
/// the current phase. Applications **SHOULD** use the hook **or** the watch for side
/// effects, not both.
///
/// Wires per-connection channels and returns immediately; the caller must spawn and
/// await [`Connection::run`], which performs TCP + CONNECT/CONNACK.
pub fn connect<H: InboundSink>(
    options: ConnectOptions,
    credentials: impl CredentialsProvider + 'static,
    reconnect: impl ReconnectPolicy + 'static,
    inbound: H,
    lifecycle: impl LifecycleHook + 'static,
) -> Result<(MqttClient, Connection<H>, watch::Receiver<SessionPhase>), ConnectError> {
    connect_with_shared(
        options,
        SharedCredentials::new(credentials),
        Arc::new(reconnect),
        inbound,
        Arc::new(lifecycle),
    )
}

/// Like [`connect`], but takes already-erased credentials / policy / lifecycle arcs.
///
/// Used by [`ClientBuilder`] to avoid double-wrapping providers that are already shared.
pub(crate) fn connect_with_shared<H: InboundSink>(
    options: ConnectOptions,
    credentials: SharedCredentials,
    reconnect: Arc<dyn ReconnectPolicy>,
    inbound: H,
    lifecycle: Arc<dyn LifecycleHook>,
) -> Result<(MqttClient, Connection<H>, watch::Receiver<SessionPhase>), ConnectError> {
    if inbound.is_closed() {
        return Err(ConnectError::InvalidOptions("inbound sink closed".into()));
    }
    if let Some(will) = options.will_message.as_ref() {
        crate::connection::validate_will_message(will).map_err(ConnectError::InvalidOptions)?;
    }
    if let Some(authenticator) = options.authenticator.as_ref() {
        authenticator.validate().map_err(ConnectError::InvalidOptions)?;
    }
    // Tokio's channel holds at most this many; it panics above.
    if options.command_channel_capacity.get() > tokio::sync::Semaphore::MAX_PERMITS {
        return Err(ConnectError::InvalidOptions(detail!(
            "command_channel_capacity must be at most {}",
            tokio::sync::Semaphore::MAX_PERMITS
        )));
    }
    // Every attempt would fail the socket setup or the name lookup.
    if let Some(reason) = options
        .tcp_keepalive
        .as_ref()
        .and_then(crate::TcpKeepalive::invalid_reason)
    {
        return Err(ConnectError::InvalidOptions(reason.into()));
    }
    if options.http_proxy.as_ref().is_some_and(|proxy| !proxy.has_valid_host()) {
        return Err(ConnectError::InvalidOptions(
            "HTTP proxy host must be a host name or IP address, without port or brackets".into(),
        ));
    }
    // Basic splits at the first ':'; `HttpProxy::parse` refuses such a name, `basic_auth`
    // cannot, and every attempt would send other credentials than the ones given.
    if let Some((user, _)) = options.http_proxy.as_ref().and_then(crate::HttpProxy::credentials)
        && user.contains(':')
    {
        return Err(ConnectError::InvalidOptions(
            "HTTP proxy user name must not contain ':' (Basic authentication)".into(),
        ));
    }
    let (reauth_tx, reauth_link) = match options.authenticator.clone() {
        Some(authenticator) => {
            let (tx, link) = crate::connection::reauth::reauth_channel(authenticator, options.ack_timeout);
            (Some(tx), Some(link))
        }
        None => (None, None),
    };

    let command_channel_capacity = options.command_channel_capacity.get();
    let (command_tx, command_rx) = mpsc::channel(command_channel_capacity);
    let command_tx = Arc::new(ArcSwap::from_pointee(command_tx));
    let (control_tx, control_rx) = mpsc::channel(CONTROL_CHANNEL_CAPACITY);
    let (phase_tx, phase_rx) = watch::channel(SessionPhase::initial());
    let (refused_tx, refused_rx) = watch::channel(Vec::new());
    #[cfg(test)]
    let (read_stub_exit_tx, read_stub_exit_rx) = mpsc::channel(1);
    #[cfg(test)]
    let (write_stub_exit_tx, write_stub_exit_rx) = mpsc::channel(1);
    let cancel = CancellationToken::new();
    let shutdown_notify = crate::connection::StopSignal::new();
    let handles_dropped = Arc::new(AtomicBool::new(false));
    let connected = Arc::new(AtomicBool::new(false));
    let link_up = Arc::new(AtomicBool::new(false));
    let router = Arc::new(crate::request::ResponseRouter::default());
    let stats = crate::stats::Stats::default();
    let ack_deadlines = AckDeadlines::default();
    // Read before the options move into the driver.
    let ack_timeout = options.ack_timeout;
    let fail_fast_when_disconnected = options.fail_fast_when_disconnected;
    let shutdown_wait = options.shutdown_timeout.saturating_add(SHUTDOWN_WAIT_GRACE);

    let channels = ConnectionChannels {
        control_tx,
        control_rx,
        command_tx: Arc::clone(&command_tx),
        command_rx: Some(command_rx),
        handoff: inbound,
        phase_tx,
        lifecycle,
        connected: Arc::clone(&connected),
        link_up: Arc::clone(&link_up),
        response_router: Arc::clone(&router),
        reauth: reauth_link,
        refused_subscriptions: refused_tx,
        handles_dropped: Arc::clone(&handles_dropped),
        #[cfg(feature = "stats")]
        stats: stats.clone(),
        #[cfg(not(feature = "stats"))]
        stats,
        #[cfg(test)]
        read_stub_exit_tx,
        #[cfg(test)]
        read_stub_exit_rx,
        #[cfg(test)]
        write_stub_exit_tx,
        #[cfg(test)]
        write_stub_exit_rx,
    };

    let connection = Connection::new(
        options,
        credentials,
        reconnect,
        channels,
        cancel.clone(),
        shutdown_notify.clone(),
        ack_deadlines.clone(),
    );

    Ok((
        MqttClient {
            command_tx,
            handles: Arc::new(Handles {
                shutting_down: AtomicBool::new(false),
                cancel,
                shutdown_notify,
                dropped: handles_dropped,
            }),
            ack_timeout,
            connected,
            link_up,
            fail_fast_when_disconnected,
            shutdown_wait,
            phase: phase_rx.clone(),
            refused: refused_rx,
            router,
            reauth: reauth_tx,
            ack_deadlines,
            #[cfg(feature = "stats")]
            stats,
        },
        connection,
        phase_rx,
    ))
}

#[cfg(test)]
#[allow(
    clippy::field_reassign_with_default,
    clippy::type_complexity,
    reason = "test fixtures favour spelling things out"
)]
mod tests;
