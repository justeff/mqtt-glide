//! MQTT 5 request / response (§4.10): [`Requester`] on the asking side,
//! [`Publish::reply_to`](crate::Publish::reply_to) on the answering side.

use std::collections::HashMap;
use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use bytestring::ByteString;
use tokio::sync::oneshot;

use crate::client::MqttClient;
use crate::codec::{InboundMessage, QoS};
use crate::connection::ClientCommand;
use crate::error::ClientError;
use crate::publish::Publish;

/// How long [`RequestBuilder`] waits for the response unless [`RequestBuilder::timeout`] says
/// otherwise.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Routes responses (messages on a requester's response topic with Correlation Data) to the
/// request waiting for them. Shared by the client handles and the driver's read path.
#[derive(Debug, Default)]
pub(crate) struct ResponseRouter {
    /// Fast path: no requester exists, nothing to route.
    active: AtomicBool,
    state: std::sync::Mutex<RouterState>,
}

#[derive(Debug, Default)]
struct RouterState {
    /// Response topics, with how many requesters use each.
    topics: HashMap<ByteString, usize>,
    /// Per topic, held while a requester takes or gives it back, through its SUBSCRIBE or
    /// UNSUBSCRIBE: an UNSUBSCRIBE of one requester must not overtake the SUBSCRIBE of the
    /// next on the same topic, which would leave that one routed but not subscribed.
    turns: HashMap<ByteString, Arc<tokio::sync::Mutex<()>>>,
    /// Each request's Correlation Data, with the Response Topic it was sent with.
    pending: HashMap<Bytes, (ByteString, oneshot::Sender<InboundMessage>)>,
}

impl ResponseRouter {
    fn lock(&self) -> std::sync::MutexGuard<'_, RouterState> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn add_topic(&self, topic: ByteString) {
        *self.lock().topics.entry(topic).or_default() += 1;
        self.active.store(true, Ordering::Release);
    }

    /// Waits for the turn to change `topic`.
    async fn turn(&self, topic: &ByteString) -> tokio::sync::OwnedMutexGuard<()> {
        let turn = {
            let turns = &mut self.lock().turns;
            // Those nobody holds or waits for.
            turns.retain(|_, turn| Arc::strong_count(turn) > 1);
            Arc::clone(turns.entry(topic.clone()).or_default())
        };
        turn.lock_owned().await
    }

    /// [`Self::turn`] within `within`: the changes before this one may each wait out their own
    /// time.
    async fn turn_within(
        &self,
        topic: &ByteString,
        within: Duration,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, ClientError> {
        tokio::time::timeout(within, self.turn(topic))
            .await
            .map_err(|_elapsed| ClientError::Timeout(within))
    }

    /// Whether a requester uses `topic`.
    fn has_topic(&self, topic: &ByteString) -> bool {
        self.lock().topics.contains_key(topic)
    }

    /// Drops one requester's use of `topic`; returns whether it was the last one.
    fn remove_topic(&self, topic: &ByteString) -> bool {
        let mut state = self.lock();
        let last = match state.topics.get_mut(topic) {
            Some(users) if *users > 1 => {
                *users -= 1;
                false
            }
            Some(_) => {
                state.topics.remove(topic);
                true
            }
            None => false,
        };
        self.active.store(!state.topics.is_empty(), Ordering::Release);
        last
    }

    fn register(&self, correlation: Bytes, topic: ByteString, reply: oneshot::Sender<InboundMessage>) {
        self.lock().pending.insert(correlation, (topic, reply));
    }

    fn forget(&self, correlation: &Bytes) {
        self.lock().pending.remove(correlation);
    }

    /// Ends every request still waiting for its response: the driver stopped, so none will come.
    pub(crate) fn fail_all(&self) {
        let pending = std::mem::take(&mut self.lock().pending);
        drop(pending);
    }

    /// Takes `message` if it is a response on a requester topic (handing it to its request,
    /// or dropping a late one); otherwise gives it back for normal delivery.
    #[inline]
    pub(crate) fn route(&self, message: InboundMessage) -> Option<InboundMessage> {
        if !self.active.load(Ordering::Acquire) {
            return Some(message);
        }
        let Some(correlation) = message.properties.correlation_data.as_ref() else {
            return Some(message);
        };
        let mut state = self.lock();
        if !state.topics.contains_key(&message.topic) {
            return Some(message);
        }
        // Only on the topic its request named: another requester's topic is not its answer.
        let answers = state
            .pending
            .get(correlation)
            .is_some_and(|(topic, _)| *topic == message.topic);
        match answers.then(|| state.pending.remove(correlation)).flatten() {
            Some((_, reply)) => {
                drop(state);
                let _ = reply.send(message);
            }
            None => tracing::debug!(
                topic = %crate::util::printable(&message.topic, crate::connection::BROKER_TEXT_MAX),
                "dropping response nobody waits for (late or unknown)"
            ),
        }
        None
    }
}

/// Removes a request's routing entry however its future ends (response, timeout, drop).
struct PendingGuard {
    router: Arc<ResponseRouter>,
    correlation: Bytes,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.router.forget(&self.correlation);
    }
}

/// Sends requests and awaits their responses on one response topic. Cheap to clone and
/// safe to use from many tasks at once.
///
/// A requester subscribes once to its own response topic. Every request carries that topic as
/// Response Topic plus fresh Correlation Data; the driver hands a matching response straight
/// to the waiting request instead of the application's inbound sink.
///
/// [`Self::close`] gives the topic back and reports the broker's answer. Dropping the last
/// clone without it does the same in the background on the current Tokio runtime, best
/// effort: the UNSUBSCRIBE is not sent when the command channel is full or the client has
/// stopped, and outside a runtime the topic is only no longer routed.
///
/// # Examples
///
/// ```no_run
/// use std::time::Duration;
///
/// use mqtt_glide::{MqttClient, Publish, QoS};
///
/// # async fn demo(client: MqttClient) -> Result<(), mqtt_glide::ClientError> {
/// // Asking side.
/// let requester = client.requester("svc/replies/edge-01").await?;
/// let reply = requester
///     .request("svc/time", "now?")
///     .qos(QoS::AtLeastOnce)
///     .timeout(Duration::from_secs(2))
///     .await?;
/// println!("{:?}", reply.payload);
/// # Ok(())
/// # }
///
/// # async fn answer(client: MqttClient, request: mqtt_glide::InboundMessage) -> Result<(), mqtt_glide::ClientError> {
/// // Answering side, for each request taken from the inbound sink.
/// if let Some(reply) = Publish::reply_to(&request, "12:00") {
///     client.send(reply).await?;
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct Requester {
    /// Shared by the clones: they hold one use of the topic between them, given back once.
    inner: Arc<RequesterInner>,
}

#[derive(Debug)]
struct RequesterInner {
    client: MqttClient,
    response_topic: ByteString,
    closed: AtomicBool,
}

/// The last clone dropped without [`Requester::close`]: gives the topic back and unsubscribes
/// from it if no other requester uses it, best effort, so its responses do not stay
/// swallowed and the subscription is not restored on every reconnect.
impl Drop for RequesterInner {
    fn drop(&mut self) {
        if *self.closed.get_mut() {
            return;
        }
        let router = self.client.response_router();
        let topic = self.response_topic.clone();
        // At once, not in the task below: a runtime that ends may never run it. Another user
        // left is no reason to stop here: one being made may still be given up, and the task
        // decides under the lock.
        router.remove_topic(&topic);
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        // The command channel only: a client handle would keep the driver running.
        let commands = self.client.command_channel();
        let ack_timeout = self.client.ack_timeout;
        runtime.spawn(async move {
            let _turn = router.turn(&topic).await;
            // A requester made since took the topic again: its subscription stays.
            if router.has_topic(&topic) {
                return;
            }
            let unsubscribed = async {
                loop {
                    let (reply, answered) = oneshot::channel();
                    let unsubscribe = ClientCommand::Unsubscribe {
                        filters: vec![topic.clone()],
                        reply,
                    };
                    // A full channel or a stopped client: the subscription stays, as before.
                    if commands.load().try_send(unsubscribe).is_err() {
                        return;
                    }
                    // Fail-fast mode refuses what waited out an outage: once more, on the
                    // connection that is up now.
                    if !matches!(answered.await, Ok(Err(ClientError::NotConnected))) {
                        return;
                    }
                }
            };
            let _ = tokio::time::timeout(ack_timeout, unsubscribed).await;
        });
    }
}

impl Requester {
    pub(crate) async fn subscribe(client: &MqttClient, response_topic: ByteString) -> Result<Self, ClientError> {
        if crate::codec::topic_name_problem(&response_topic).is_some() {
            return Err(ClientError::Invalid(
                "response topic must be a non-empty topic name without wildcards or control characters".into(),
            ));
        }
        // Subscribing to `$share/{group}/{topic}` subscribes to `{topic}`, so the responses,
        // published to the Response Topic itself, would never arrive (§4.8.2).
        if crate::util::is_shared_subscription_filter(&response_topic) {
            return Err(ClientError::Invalid(
                "response topic must not be a shared subscription ($share/...)".into(),
            ));
        }
        // Before the lock, which a dropped requester's UNSUBSCRIBE may hold until the link is
        // back: a fail-fast client says so at once.
        client.check_accepting()?;
        let router = client.response_router();
        let _turn = router.turn_within(&response_topic, client.ack_timeout).await?;
        // Route before the subscription exists, so an early response is never missed. The
        // guard takes the route back unless the subscription is granted, also when the caller
        // drops this future mid-way (a timeout around it): the topic would stay routed for
        // good, its messages swallowed, and the count one too high for `close`.
        router.add_topic(response_topic.clone());
        // Dropped before `_turn` on every return, so the route goes while the lock is held.
        let mut route = RouteGuard {
            router: &router,
            topic: Some(response_topic.clone()),
        };
        let response = client.subscribe([(response_topic.clone(), QoS::AtLeastOnce)]).await?;
        if let Some(&reason) = response.iter().find(|reason| !reason.is_success()) {
            return Err(ClientError::SubscribeRefused(Box::new(crate::RefusedSubscription {
                filter: response_topic,
                reason,
                reason_string: response.reason_string,
            })));
        }
        route.topic = None;
        Ok(Self {
            inner: Arc::new(RequesterInner {
                client: client.clone(),
                response_topic,
                closed: AtomicBool::new(false),
            }),
        })
    }

    /// The response topic this requester listens on.
    pub fn response_topic(&self) -> &str {
        &self.inner.response_topic
    }

    /// Starts a request of `payload` to `topic`; `.await` it for the response.
    ///
    /// QoS 0 by default; the builder sets QoS, User Properties, Content Type, Message Expiry
    /// and [`RequestBuilder::timeout`]. Response Topic and Correlation Data are set by the
    /// requester.
    pub fn request(&self, topic: impl Into<ByteString>, payload: impl Into<Bytes>) -> RequestBuilder<'_> {
        RequestBuilder {
            requester: self,
            publish: Publish::new(topic, payload),
            timeout: DEFAULT_REQUEST_TIMEOUT,
        }
    }

    /// Stops routing the response topic and unsubscribes from it. Requests still in flight
    /// on other clones of this requester will time out, and closing one of them does nothing.
    /// Another requester the client made for the same topic keeps working: the topic stays
    /// routed and subscribed until the last one closes. A close given up while its UNSUBSCRIBE
    /// waits to be sent leaves the subscription in place, as a given-up
    /// [`MqttClient::unsubscribe`] does.
    ///
    /// # Errors
    ///
    /// Those of [`MqttClient::unsubscribe`], and [`ClientError::UnsubscribeRefused`] when the
    /// broker refuses: the subscription remains, and later messages on the topic reach the
    /// inbound sink; [`MqttClient::unsubscribe`] can try again.
    pub async fn close(self) -> Result<(), ClientError> {
        let inner = &self.inner;
        // Another clone closed it: nothing to do, even once the client stopped taking commands.
        if inner.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        inner.client.check_accepting()?;
        let router = inner.client.response_router();
        let _turn = router
            .turn_within(&inner.response_topic, inner.client.ack_timeout)
            .await?;
        // Marked only now: a close given up while it waited leaves the topic to the drop.
        // Another clone closed it already: the topic may be another requester's now.
        if inner.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        if !router.remove_topic(&inner.response_topic) {
            return Ok(());
        }
        let response = inner.client.unsubscribe([inner.response_topic.clone()]).await?;
        match response.iter().find(|reason| !reason.is_success()) {
            Some(&reason) => Err(ClientError::UnsubscribeRefused {
                reason,
                reason_string: response.reason_string,
            }),
            None => Ok(()),
        }
    }
}

/// Takes a response topic's route back when dropped, unless `topic` was cleared.
struct RouteGuard<'a> {
    router: &'a ResponseRouter,
    topic: Option<ByteString>,
}

impl Drop for RouteGuard<'_> {
    fn drop(&mut self) {
        if let Some(topic) = &self.topic {
            self.router.remove_topic(topic);
        }
    }
}

/// One request, returned by [`Requester::request`]. Awaiting it publishes the request and
/// resolves with the response.
#[derive(Debug)]
#[must_use = "a request does nothing until it is awaited or sent"]
pub struct RequestBuilder<'a> {
    requester: &'a Requester,
    publish: Publish,
    timeout: Duration,
}

impl RequestBuilder<'_> {
    /// How long to wait for the response after the request went out (default
    /// [`DEFAULT_REQUEST_TIMEOUT`]); then [`ClientError::ResponseTimeout`].
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets the request's QoS (default [`QoS::AtMostOnce`]).
    pub fn qos(mut self, qos: QoS) -> Self {
        self.publish = self.publish.qos(qos);
        self
    }

    /// Appends one MQTT User Property to the request.
    pub fn user_property(mut self, name: impl Into<ByteString>, value: impl Into<ByteString>) -> Self {
        self.publish = self.publish.user_property(name, value);
        self
    }

    /// Appends MQTT User Properties to the request.
    pub fn user_properties<K, V>(mut self, properties: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<ByteString>,
        V: Into<ByteString>,
    {
        self.publish = self.publish.user_properties(properties);
        self
    }

    /// Sets the request's Content Type.
    pub fn content_type(mut self, content_type: impl Into<ByteString>) -> Self {
        self.publish = self.publish.content_type(content_type);
        self
    }

    /// Sets the request's Message Expiry Interval in seconds; `0` omits it, so the request
    /// does not expire. Make a remaining lifetime you computed at least `1`: at `0` a request
    /// that should expire at once never does.
    pub fn message_expiry(mut self, seconds: u32) -> Self {
        self.publish = self.publish.message_expiry(seconds);
        self
    }

    /// Publishes the request and waits for its response (same as `.await`, without boxing).
    ///
    /// # Errors
    ///
    /// Those of [`MqttClient::send`]; [`ClientError::ResponseTimeout`] when no response came in
    /// time; [`ClientError::ShuttingDown`] or [`ClientError::ConnectionLost`] as soon as the driver
    /// stops for good (after [`MqttClient::shutdown`], or when its reconnect policy gives up),
    /// not after the timeout. A response may still arrive after a reconnect, so a lost
    /// connection alone does not end the wait.
    ///
    /// Whether the request went out, by error:
    ///
    /// | Error | Request sent? |
    /// |---|---|
    /// | [`ClientError::NotConnected`], [`ClientError::Backpressure`] | No: sending it again does not duplicate it |
    /// | [`ClientError::Invalid`] | No, unless a QoS 1 request written before a reconnect cannot be resent after it (the resumed session's broker lowered its limits): then the responder may have it |
    /// | [`ClientError::Stopped`] | No, unless the driver stopped after it wrote a QoS 1 request: then the responder may have it |
    /// | [`ClientError::PublishRejected`] | The broker refused it: not delivered, unless the refused one was a resend after a reconnect (the error does not tell): then the responder may have the first one |
    /// | [`ClientError::ResponseTimeout`] | Yes; the response may still come, too late |
    /// | [`ClientError::Timeout`], [`ClientError::ConnectionLost`] | Unknown: the responder may have it |
    /// | [`ClientError::PublishRefusedByDisconnect`], [`ClientError::PublishUnanswered`] | Sent on three connections, not acknowledged: the responder may have it |
    /// | [`ClientError::ShuttingDown`] | No when it came at once; unknown when it ended the wait for the response |
    pub async fn send(self) -> Result<InboundMessage, ClientError> {
        let requester = &*self.requester.inner;
        // After `close()` nobody routes the response topic: the request would only time out.
        if requester.closed.load(Ordering::Acquire) {
            return Err(ClientError::Invalid("requester is closed".into()));
        }
        let router = requester.client.response_router();
        let correlation = Bytes::copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        let (reply_tx, mut reply_rx) = oneshot::channel();
        // Registered before the request leaves, so even an instant response finds it.
        router.register(correlation.clone(), requester.response_topic.clone(), reply_tx);
        let _pending = PendingGuard {
            router,
            correlation: correlation.clone(),
        };
        let publish = self
            .publish
            .response_topic(requester.response_topic.clone())
            .correlation_data(correlation);
        if let Err(error) = requester.client.send(publish).await {
            // The answer says more than a PUBACK that never came.
            return reply_rx.try_recv().map_err(|_| error.into());
        }
        match tokio::time::timeout(self.timeout, reply_rx).await {
            Ok(Ok(response)) => Ok(response),
            // The driver stopped and dropped every waiting request.
            Ok(Err(_closed)) if requester.client.is_shutting_down() => Err(ClientError::ShuttingDown),
            Ok(Err(_closed)) => Err(ClientError::ConnectionLost),
            Err(_elapsed) => Err(ClientError::ResponseTimeout(self.timeout)),
        }
    }
}

impl<'a> IntoFuture for RequestBuilder<'a> {
    type Output = Result<InboundMessage, ClientError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.send())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(topic: &'static str, correlation: Option<&'static [u8]>) -> InboundMessage {
        let mut message = InboundMessage::new(topic, "r");
        message.properties.correlation_data = correlation.map(Bytes::from_static);
        message
    }

    #[test]
    fn router_passes_everything_through_until_a_requester_exists() {
        let router = ResponseRouter::default();
        assert!(router.route(response("rr/replies", Some(b"c"))).is_some());
    }

    #[test]
    fn router_takes_responses_and_drops_late_ones() {
        let router = ResponseRouter::default();
        router.add_topic("rr/replies".into());
        let (tx, mut rx) = oneshot::channel();
        router.register(Bytes::from_static(b"c1"), "rr/replies".into(), tx);

        assert!(
            router.route(response("other/topic", Some(b"c1"))).is_some(),
            "other topics pass"
        );
        assert!(
            router.route(response("rr/replies", None)).is_some(),
            "no correlation passes"
        );
        assert!(router.route(response("rr/replies", Some(b"c1"))).is_none(), "routed");
        assert_eq!(&*rx.try_recv().expect("delivered").payload, b"r");
        assert!(
            router.route(response("rr/replies", Some(b"c1"))).is_none(),
            "late duplicate dropped"
        );

        router.remove_topic(&"rr/replies".into());
        assert!(
            router.route(response("rr/replies", Some(b"c2"))).is_some(),
            "routing off again"
        );
    }

    /// Two requesters on one topic: closing or failing one leaves the other routed.
    #[test]
    fn router_keeps_a_topic_until_its_last_requester_leaves() {
        let router = ResponseRouter::default();
        let topic: ByteString = "rr/replies".into();
        router.add_topic(topic.clone());
        router.add_topic(topic.clone());
        assert!(!router.remove_topic(&topic), "another requester still uses it");
        let (tx, mut rx) = oneshot::channel();
        router.register(Bytes::from_static(b"c1"), topic.clone(), tx);
        assert!(
            router.route(response("rr/replies", Some(b"c1"))).is_none(),
            "still routed"
        );
        assert!(rx.try_recv().is_ok());
        assert!(router.remove_topic(&topic), "last requester");
        assert!(router.route(response("rr/replies", Some(b"c2"))).is_some());
    }

    /// A response answers its request only on the Response Topic that request named, not on
    /// another requester's topic carrying the same Correlation Data.
    #[test]
    fn a_response_on_another_requesters_topic_is_not_the_answer() {
        let router = ResponseRouter::default();
        router.add_topic("rr/a".into());
        router.add_topic("rr/b".into());
        let (tx, mut rx) = oneshot::channel();
        router.register(Bytes::from_static(b"c1"), "rr/a".into(), tx);

        assert!(
            router.route(response("rr/b", Some(b"c1"))).is_none(),
            "a requester topic"
        );
        assert!(rx.try_recv().is_err(), "not delivered");
        assert!(router.route(response("rr/a", Some(b"c1"))).is_none());
        assert!(rx.try_recv().is_ok(), "the request still waited for it");
    }

    #[test]
    fn reply_to_copies_response_topic_and_correlation() {
        let mut request = response("svc/time", Some(b"id-9"));
        assert!(
            Publish::reply_to(&request, "x").is_none(),
            "no response topic: no reply"
        );
        request.properties.response_topic = Some("rr/replies".into());
        let reply = Publish::reply_to(&request, "12:00").expect("reply");
        assert_eq!(&**reply.topic(), "rr/replies");
        assert_eq!(
            reply.publish_properties().correlation_data.as_deref(),
            Some(&b"id-9"[..])
        );
    }
}
