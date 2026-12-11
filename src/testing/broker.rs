//! Minimal in-process MQTT 5 broker for application tests.

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU16;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use bytestring::ByteString;
use futures_util::StreamExt;
use tokio::io::AsyncWriteExt;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio_util::codec::FramedRead;

use crate::Publish;
use crate::codec::v5::ToReasonCode;
use crate::codec::{
    Auth, AuthReasonCode, ConnectAck, ConnectAckReason, DecodeError, DecodedFrame, Disconnect, DisconnectReason,
    Packet, PublishAck, PublishAckReason, PublishDelivery, PublishMessage, PublishProperties, QoS, RetainHandling,
    SubscribeAck, SubscribeAckReason, UnsubscribeAck, UnsubscribeAckReason, UserProperties, UserProperty, V5Codec,
    WillMessage, encode_publish,
};
use crate::codec::{topic_filter_bytes_invalid, utf8_disallowed};
use crate::util::{topic_matches, validate_share_name};

/// The PUBACK a [`TestBroker`] answers a QoS 1 PUBLISH with; see [`TestBroker::ack_publishes`].
///
/// A Reason String or User Property with U+0000, which no MQTT string may hold
/// ([MQTT-1.5.4-2]), is left out of the PUBACK.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PubAck {
    /// Reason code: 0x00 or 0x10 accept the message, 0x80 and above reject it.
    pub reason: PublishAckReason,
    /// Reason String.
    pub reason_string: Option<ByteString>,
    /// User Properties.
    pub user_properties: UserProperties,
}

impl PubAck {
    /// A PUBACK with `reason` and no properties.
    pub fn new(reason: PublishAckReason) -> Self {
        Self {
            reason,
            reason_string: None,
            user_properties: Vec::new(),
        }
    }

    /// Sets the Reason String.
    #[must_use]
    pub fn reason_string(mut self, reason_string: impl Into<ByteString>) -> Self {
        self.reason_string = Some(reason_string.into());
        self
    }

    /// Adds a User Property.
    #[must_use]
    pub fn user_property(mut self, name: impl Into<ByteString>, value: impl Into<ByteString>) -> Self {
        self.user_properties
            .push(UserProperty::from((name.into(), value.into())));
        self
    }
}

type AckFn = Arc<dyn Fn(&ReceivedPublish) -> PubAck + Send + Sync>;

/// One step of enhanced authentication a [`TestBroker`] is asked to answer; see
/// [`TestBroker::enhanced_auth`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AuthRequest {
    /// Client Identifier (the assigned one if it connected without).
    pub client_id: String,
    /// The client's Authentication Data: from CONNECT, AUTH 0x19 (Re-authenticate) or its
    /// AUTH 0x18 answer to a challenge.
    pub data: Option<Bytes>,
    /// Part of a re-authentication on an open connection (§4.12.1), not of CONNECT.
    pub reauthentication: bool,
}

/// How a [`TestBroker`] answers an [`AuthRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AuthStep {
    /// AUTH 0x18 (Continue authentication) with this challenge; the client's answer is the
    /// next request.
    Continue(Bytes),
    /// Accept: CONNACK 0x00, or AUTH 0x00 (Success) ending a re-authentication, with this
    /// Authentication Data.
    Accept(Option<Bytes>),
    /// Refuse with 0x87 Not authorized: in the CONNACK, or in a DISCONNECT during a
    /// re-authentication.
    Refuse,
}

type AuthFn = Arc<dyn Fn(&AuthRequest) -> AuthStep + Send + Sync>;

/// A PUBLISH a client sent to the [`TestBroker`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReceivedPublish {
    /// Client Identifier of the publisher (the assigned one if it connected without).
    pub client_id: String,
    /// Topic Name.
    pub topic: ByteString,
    /// Payload.
    pub payload: Bytes,
    /// QoS it was published with.
    pub qos: QoS,
    /// RETAIN flag.
    pub retain: bool,
    /// DUP flag: the client sent it again after a reconnect into a resumed session.
    pub dup: bool,
    /// MQTT 5 properties (User Properties, Content Type, Correlation Data, ...).
    pub properties: PublishProperties,
}

/// In-process MQTT 5 broker on `127.0.0.1` for tests; see the [module docs](super).
///
/// Dropping it stops the broker and closes every connection.
pub struct TestBroker {
    port: u16,
    shared: Arc<Shared>,
    accept_task: JoinHandle<()>,
}

struct Shared {
    state: Mutex<State>,
    /// Woken whenever a publish is recorded, a client connects, or its subscriptions change.
    changed: Notify,
    /// The broker's runtime: `drop_client` may be called from outside it, and a delayed Will
    /// still needs its timer.
    runtime: tokio::runtime::Handle,
}

#[derive(Default)]
struct State {
    /// The broker was dropped: a connection accepted meanwhile is closed, not served.
    stopped: bool,
    next_connection: u64,
    connections: HashMap<u64, Conn>,
    /// Client Identifiers of connections still in their CONNECT (assigned or their own), by
    /// connection: taken for assigning, though those connections are not connected yet.
    connecting: HashMap<u64, String>,
    retained: BTreeMap<ByteString, Delivery>,
    received: Vec<ReceivedPublish>,
    connects: usize,
    refuse_with: Option<ConnectAckReason>,
    /// Answer to QoS 1 PUBLISHes; `None`: Success.
    ack_with: Option<AckFn>,
    /// Topic filters every SUBSCRIBE gets refused, with the reason code to answer.
    refused_filters: HashMap<String, SubscribeAckReason>,
    /// Topic filters every UNSUBSCRIBE gets refused, with the reason code to answer.
    refused_unsubscribes: HashMap<String, UnsubscribeAckReason>,
    shared_cursor: usize,
    /// Sessions of disconnected clients, by Client Identifier.
    sessions: HashMap<String, Session>,
    /// Accept QoS 1 PUBLISHes without answering them (PUBACKs lost on the way).
    withhold_pubacks: bool,
    /// Session Expiry Interval the broker answers every CONNECT with instead of the client's.
    session_expiry: Option<u32>,
    /// Enhanced authentication: the method it accepts and how it answers.
    enhanced_auth: Option<(ByteString, AuthFn)>,
    /// Wills waiting out their Will Delay Interval, by Client Identifier.
    pending_wills: HashMap<String, PendingWill>,
    /// The last [`PendingWill::generation`] given out.
    will_generation: u64,
}

/// The Will of a connection that ended without DISCONNECT 0x00.
struct LostWill {
    client_id: String,
    will: WillMessage,
    /// Seconds until it is published: the Will Delay Interval, or less if the session ends
    /// first (§3.1.2.5).
    delay: u32,
}

/// A [`LostWill`] waiting out its delay.
struct PendingWill {
    will: WillMessage,
    task: JoinHandle<()>,
    /// Tells this Will from a later one of the same client, which its timer must not take.
    generation: u64,
}

/// Holds `lost` back for its delay unless a new connection resumes the session first
/// ([MQTT-3.1.3-9]); returns it when it has none, to be routed once the lock is released.
/// Under the lock that ended the connection: a resuming CONNECT finds the Will held.
fn hold_will(shared: &Arc<Shared>, state: &mut State, lost: LostWill) -> Option<WillMessage> {
    if lost.delay == 0 {
        return Some(lost.will);
    }
    state.will_generation += 1;
    let generation = state.will_generation;
    let task = shared.runtime.spawn({
        let shared = Arc::clone(shared);
        let client_id = lost.client_id.clone();
        async move {
            tokio::time::sleep(Duration::from_secs(u64::from(lost.delay))).await;
            let pending = {
                let mut state = lock(&shared);
                let ours = state
                    .pending_wills
                    .get(&client_id)
                    .is_some_and(|pending| pending.generation == generation);
                ours.then(|| state.pending_wills.remove(&client_id)).flatten()
            };
            if let Some(pending) = pending {
                route(&shared, None, will_delivery(pending.will));
            }
        }
    });
    let held = PendingWill {
        will: lost.will,
        task,
        generation,
    };
    if let Some(replaced) = state.pending_wills.insert(lost.client_id, held) {
        replaced.task.abort();
    }
    None
}

struct Conn {
    client_id: String,
    tx: mpsc::UnboundedSender<Outgoing>,
    subscriptions: Vec<Subscription>,
    will: Option<WillMessage>,
    task: Option<JoinHandle<()>>,
    /// QoS 1 deliveries to this client not yet acknowledged, in send order.
    unacked: Vec<(NonZeroU16, Delivery)>,
    /// Those of `unacked` a resumed session has yet to send again, in order: they wait for
    /// room in the Receive Maximum like new ones.
    replay: std::collections::VecDeque<NonZeroU16>,
    /// The client's Receive Maximum: at most this many in `unacked` ([MQTT-3.3.4-9]).
    receive_max: usize,
    /// QoS 1 deliveries waiting for a PUBACK to make room, in order.
    waiting: std::collections::VecDeque<Delivery>,
    next_packet_id: u16,
    /// The client's Maximum Packet Size from CONNECT; 0: none.
    max_packet_size: u32,
    /// Session Expiry Interval from CONNECT (or a later DISCONNECT); 0 ends the session with
    /// the connection.
    session_expiry: u32,
}

/// What a broker keeps of a client while it is disconnected (§4.1).
struct Session {
    subscriptions: Vec<Subscription>,
    unacked: Vec<(NonZeroU16, Delivery)>,
    next_packet_id: u16,
    /// QoS 1 messages that matched while the client was away.
    queued: Vec<Delivery>,
    /// `None`: never (Session Expiry Interval 0xFFFFFFFF).
    expires_at: Option<tokio::time::Instant>,
}

impl Session {
    fn expired(&self, now: tokio::time::Instant) -> bool {
        self.expires_at.is_some_and(|at| at <= now)
    }
}

impl Conn {
    fn new(client_id: String, tx: mpsc::UnboundedSender<Outgoing>, task: Option<JoinHandle<()>>) -> Self {
        Self {
            client_id,
            tx,
            subscriptions: Vec::new(),
            will: None,
            task,
            unacked: Vec::new(),
            replay: std::collections::VecDeque::new(),
            receive_max: usize::from(u16::MAX),
            waiting: std::collections::VecDeque::new(),
            next_packet_id: 0,
            max_packet_size: 0,
            session_expiry: 0,
        }
    }

    /// Sends a PUBLISH; a QoS 1 one gets a free Packet Identifier and waits for its PUBACK,
    /// or, while the client's Receive Maximum are unacknowledged, for room.
    fn deliver(&mut self, delivery: Delivery) {
        if delivery.qos != QoS::AtMostOnce && (self.unacked.len() >= self.receive_max || !self.waiting.is_empty()) {
            self.waiting.push_back(delivery);
            return;
        }
        self.send(delivery);
    }

    /// A PUBACK for `packet_id`: frees its slot and sends what waited for one, the replay of
    /// a resumed session first.
    fn acknowledged(&mut self, packet_id: NonZeroU16) {
        self.unacked.retain(|(id, _)| *id != packet_id);
        self.replay.retain(|id| *id != packet_id);
        self.send_replay();
        while self.unacked.len() < self.receive_max
            && let Some(delivery) = self.waiting.pop_front()
        {
            self.send(delivery);
        }
    }

    /// Takes over the unacknowledged deliveries of a resumed session and sends them again with
    /// their Packet Identifiers and DUP, in order, as far as the Receive Maximum allows
    /// ([MQTT-4.4.0-1], [MQTT-3.3.4-9]).
    fn resume(&mut self, unacked: Vec<(NonZeroU16, Delivery)>) {
        self.replay = unacked.iter().map(|(id, _)| *id).collect();
        self.unacked = unacked;
        self.send_replay();
    }

    fn send_replay(&mut self) {
        while self.unacked.len() - self.replay.len() < self.receive_max
            && let Some(packet_id) = self.replay.pop_front()
        {
            let Some(index) = self.unacked.iter().position(|(id, _)| *id == packet_id) else {
                continue;
            };
            let delivery = self.unacked[index].1.clone();
            if !fits(&delivery, self.max_packet_size) {
                // Fitted the last connection's Maximum Packet Size, not this one's: dropped as
                // if sent, as a new one would be.
                self.unacked.remove(index);
                continue;
            }
            let _ = self.tx.send(Outgoing::Publish {
                delivery,
                packet_id: Some(packet_id),
                dup: true,
            });
        }
    }

    fn send(&mut self, delivery: Delivery) {
        // Too large for the client: dropped as if sent ([MQTT-3.1.2-25]), so not resent either.
        if !fits(&delivery, self.max_packet_size) {
            return;
        }
        let packet_id = (delivery.qos != QoS::AtMostOnce).then(|| {
            loop {
                self.next_packet_id = self.next_packet_id.checked_add(1).unwrap_or(1);
                #[allow(clippy::expect_used, reason = "the counter wraps to 1, not 0")]
                let id = NonZeroU16::new(self.next_packet_id).expect("non-zero");
                if !self.unacked.iter().any(|(used, _)| *used == id) {
                    break id;
                }
            }
        });
        if let Some(id) = packet_id {
            self.unacked.push((id, delivery.clone()));
        }
        let _ = self.tx.send(Outgoing::Publish {
            delivery,
            packet_id,
            dup: false,
        });
    }

    /// Ends the connection; returns the session to keep, if its expiry allows one.
    fn into_session(self, now: tokio::time::Instant) -> Option<(String, Session)> {
        if self.session_expiry == 0 || self.client_id.is_empty() {
            return None;
        }
        let expires_at =
            (self.session_expiry != u32::MAX).then(|| now + Duration::from_secs(u64::from(self.session_expiry)));
        Some((
            self.client_id,
            Session {
                subscriptions: self.subscriptions,
                unacked: self.unacked,
                next_packet_id: self.next_packet_id,
                queued: self.waiting.into(),
                expires_at,
            },
        ))
    }
}

impl State {
    /// Removes connection `id`, keeping its session; returns its task and its Will.
    fn end_connection(&mut self, id: u64) -> Option<(Option<JoinHandle<()>>, Option<LostWill>)> {
        // A connection aborted while it authenticates never reaches its own removal.
        self.connecting.remove(&id);
        let mut conn = self.connections.remove(&id)?;
        let will = conn.will.take().map(|will| LostWill {
            client_id: conn.client_id.clone(),
            delay: will.will_delay_interval.unwrap_or(0).min(conn.session_expiry),
            will,
        });
        let task = conn.task.take();
        if let Some((client_id, session)) = conn.into_session(tokio::time::Instant::now()) {
            self.sessions.insert(client_id, session);
        }
        Some((task, will))
    }
}

#[derive(Clone)]
struct Subscription {
    filter: ByteString,
    /// `$share/<group>/` stripped; `Some(group)` for a shared subscription.
    group: Option<ByteString>,
    qos: QoS,
    no_local: bool,
    /// Forwarded messages keep their RETAIN flag ([MQTT-3.3.1-13]); otherwise it is 0.
    retain_as_published: bool,
}

#[derive(Clone)]
struct Delivery {
    message: PublishMessage,
    qos: QoS,
    retain: bool,
}

enum Outgoing {
    Packet(Packet),
    Publish {
        delivery: Delivery,
        packet_id: Option<NonZeroU16>,
        dup: bool,
    },
    /// The client's Maximum Packet Size (0: none): the codec leaves out optional properties
    /// that would exceed it ([MQTT-3.1.2-25]).
    Limit(u32),
    Close,
}

fn lock(shared: &Shared) -> MutexGuard<'_, State> {
    shared.state.lock().unwrap_or_else(PoisonError::into_inner)
}

impl TestBroker {
    /// Starts the broker on an ephemeral local port.
    pub async fn start() -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let shared = Arc::new(Shared {
            state: Mutex::default(),
            changed: Notify::new(),
            runtime: tokio::runtime::Handle::current(),
        });
        let accept_task = tokio::spawn({
            let shared = Arc::clone(&shared);
            async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let _ = stream.set_nodelay(true);
                    // Registered with its task before it runs, so dropping the connections
                    // aborts it also while it waits for the CONNECT; the CONNECT fills it in.
                    let mut state = lock(&shared);
                    // Accepted while the broker was dropped: not served.
                    if state.stopped {
                        break;
                    }
                    state.next_connection += 1;
                    let id = state.next_connection;
                    let task = tokio::spawn(serve(Arc::clone(&shared), id, stream));
                    let conn = Conn::new(String::new(), mpsc::unbounded_channel().0, Some(task));
                    state.connections.insert(id, conn);
                }
            }
        });
        Ok(Self {
            port,
            shared,
            accept_task,
        })
    }

    /// Broker URL for [`ClientBuilder::new`](crate::ClientBuilder::new) /
    /// [`BrokerUrl::parse`](crate::BrokerUrl::parse), e.g. `mqtt://127.0.0.1:41234`.
    pub fn url(&self) -> String {
        format!("mqtt://127.0.0.1:{}", self.port)
    }

    /// The local port the broker listens on.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Publishes `publish` to every matching subscriber, as if another client had sent it
    /// (a retained one is also stored for later subscribers).
    pub fn publish(&self, publish: impl Into<Publish>) {
        let (message, qos, retain) = publish.into().into_parts();
        route(&self.shared, None, Delivery { message, qos, retain });
    }

    /// Everything clients have published so far, in arrival order.
    pub fn received(&self) -> Vec<ReceivedPublish> {
        lock(&self.shared).received.clone()
    }

    /// Waits until clients have published at least `count` messages or `timeout` passes, and
    /// returns what arrived by then (possibly fewer than `count`).
    pub async fn wait_for_publishes(&self, count: usize, timeout: Duration) -> Vec<ReceivedPublish> {
        self.wait_until(timeout, || lock(&self.shared).received.len() >= count)
            .await;
        self.received()
    }

    /// Client Identifiers of the clients connected right now.
    pub fn connected_clients(&self) -> Vec<String> {
        let state = lock(&self.shared);
        let mut ids: Vec<_> = state
            .connections
            .values()
            .filter(|conn| !conn.client_id.is_empty())
            .map(|conn| conn.client_id.clone())
            .collect();
        ids.sort();
        ids
    }

    /// CONNECT packets accepted so far (reconnects count again).
    pub fn connect_count(&self) -> usize {
        lock(&self.shared).connects
    }

    /// Waits until at least `count` CONNECTs were accepted or `timeout` passes; returns whether
    /// they were.
    pub async fn wait_for_connects(&self, count: usize, timeout: Duration) -> bool {
        self.wait_until(timeout, || self.connect_count() >= count).await
    }

    /// Topic Filters `client_id` is subscribed to right now (shared ones with their
    /// `$share/<group>/` prefix).
    pub fn subscriptions(&self, client_id: &str) -> Vec<String> {
        let state = lock(&self.shared);
        state
            .connections
            .values()
            .filter(|conn| conn.client_id == client_id)
            .flat_map(|conn| conn.subscriptions.iter())
            .map(|sub| match &sub.group {
                Some(group) => format!("$share/{group}/{}", sub.filter),
                None => sub.filter.to_string(),
            })
            .collect()
    }

    /// Waits until `client_id` is subscribed to `filter` (written as in
    /// [`subscriptions`](Self::subscriptions)) or `timeout` passes; returns whether it is. Use it
    /// before [`publish`](Self::publish) so the message does not go out before the code under
    /// test has subscribed, also after a reconnect.
    pub async fn wait_for_subscription(&self, client_id: &str, filter: &str, timeout: Duration) -> bool {
        self.wait_until(timeout, || {
            self.subscriptions(client_id).iter().any(|sub| sub == filter)
        })
        .await
    }

    /// Waits until `done` holds or `timeout` passes; returns whether it holds.
    async fn wait_until(&self, timeout: Duration, done: impl Fn() -> bool) -> bool {
        let deadline = crate::util::deadline_after(timeout);
        loop {
            // Registered before the check, so a change in between still wakes this wait.
            let changed = self.shared.changed.notified();
            if done() {
                return true;
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                return done();
            }
        }
    }

    /// Refuses every following CONNECT with `reason` (`None`: accept again).
    pub fn refuse_connections(&self, reason: Option<ConnectAckReason>) {
        lock(&self.shared).refuse_with = reason;
    }

    /// Answers every following QoS 1 PUBLISH with the PUBACK `answer` returns for it, for
    /// example to test how an application reads a Reason String, User Properties or 0x10
    /// No Matching Subscribers. A reason code of 0x80 or above rejects the message: it is
    /// neither recorded nor routed. Replaces any earlier answer; [`Self::reject_publishes`]
    /// with `None` goes back to plain Success.
    ///
    /// ```
    /// use mqtt_glide::PublishAckReason;
    /// use mqtt_glide::testing::{PubAck, TestBroker};
    ///
    /// # async fn demo(broker: TestBroker) {
    /// broker.ack_publishes(|publish| {
    ///     if publish.topic.starts_with("vehicle/offline/") {
    ///         PubAck::new(PublishAckReason::Success).reason_string("Q")
    ///     } else {
    ///         PubAck::new(PublishAckReason::NoMatchingSubscribers)
    ///     }
    /// });
    /// # }
    /// ```
    pub fn ack_publishes(&self, answer: impl Fn(&ReceivedPublish) -> PubAck + Send + Sync + 'static) {
        lock(&self.shared).ack_with = Some(Arc::new(answer));
    }

    /// Answers every following QoS 1 PUBLISH with `reason` instead of Success (`None`: accept
    /// again). A code of 0x80 or above rejects: the message is neither recorded nor routed.
    pub fn reject_publishes(&self, reason: Option<PublishAckReason>) {
        lock(&self.shared).ack_with = reason.map(|reason| -> AckFn { Arc::new(move |_| PubAck::new(reason)) });
    }

    /// Answers every following SUBSCRIBE to exactly `filter` (as the client sends it, with any
    /// `$share/<group>/` prefix) with `reason` and does not add the subscription, like a broker
    /// whose ACL denies it (`None`: grant it again). Use a code of 0x80 or above, such as
    /// [`SubscribeAckReason::NotAuthorized`].
    pub fn refuse_subscription(&self, filter: &str, reason: Option<SubscribeAckReason>) {
        let mut state = lock(&self.shared);
        match reason {
            Some(reason) => state.refused_filters.insert(filter.to_owned(), reason),
            None => state.refused_filters.remove(filter),
        };
    }

    /// Answers every following UNSUBSCRIBE of exactly `filter` (as the client sends it) with
    /// `reason` and keeps the subscription, like a broker whose ACL denies it (`None`: remove it
    /// again). Use a code of 0x80 or above, such as [`UnsubscribeAckReason::NotAuthorized`].
    pub fn refuse_unsubscribe(&self, filter: &str, reason: Option<UnsubscribeAckReason>) {
        let mut state = lock(&self.shared);
        match reason {
            Some(reason) => state.refused_unsubscribes.insert(filter.to_owned(), reason),
            None => state.refused_unsubscribes.remove(filter),
        };
    }

    /// Drops every connection without a DISCONNECT, like a broker restart or a network cut.
    /// Nobody is left to receive the dropped clients' Wills; use [`Self::drop_client`] to test
    /// a Will.
    pub fn drop_connections(&self) {
        self.drop_where(|_| true);
    }

    /// Drops the connection of `client_id` without a DISCONNECT, as if that client's network
    /// failed, and publishes its Will to the remaining clients. Returns whether it was
    /// connected.
    pub fn drop_client(&self, client_id: &str) -> bool {
        self.drop_where(|conn| conn.client_id == client_id) > 0
    }

    fn drop_where(&self, mut select: impl FnMut(&Conn) -> bool) -> usize {
        let (count, dropped) = {
            let mut state = lock(&self.shared);
            let ids: Vec<u64> = state
                .connections
                .iter()
                .filter(|(_, conn)| select(conn))
                .map(|(id, _)| *id)
                .collect();
            let count = ids
                .iter()
                .filter(|id| state.connections.get(id).is_some_and(|conn| !conn.client_id.is_empty()))
                .count();
            let mut dropped = Vec::new();
            for id in ids {
                if let Some((task, will)) = state.end_connection(id) {
                    let now = will.and_then(|will| hold_will(&self.shared, &mut state, will));
                    dropped.push((task, now));
                }
            }
            (count, dropped)
        };
        for (task, will) in dropped {
            if let Some(task) = task {
                task.abort();
            }
            if let Some(will) = will {
                route(&self.shared, None, will_delivery(will));
            }
        }
        count
    }

    /// Keeps accepting QoS 1 PUBLISHes but stops answering them (`false`: answer again), as if
    /// every PUBACK got lost on the way. Messages are still recorded and routed. Drop the
    /// client afterwards to see it resend them, with DUP, into its resumed session.
    pub fn withhold_pubacks(&self, withhold: bool) {
        lock(&self.shared).withhold_pubacks = withhold;
    }

    /// Answers every following CONNECT with this Session Expiry Interval in CONNACK and keeps
    /// sessions that long, whatever the client asked for, like a broker that caps or raises it
    /// (§3.2.2.3.2), in seconds. `None`: the client's value again.
    pub fn session_expiry_interval(&self, seconds: Option<u32>) {
        lock(&self.shared).session_expiry = seconds;
    }

    /// Whether the broker keeps a session for the disconnected client `client_id`: it
    /// connected with a Session Expiry Interval above 0, and that interval has not run out.
    pub fn has_session(&self, client_id: &str) -> bool {
        lock(&self.shared)
            .sessions
            .get(client_id)
            .is_some_and(|session| !session.expired(tokio::time::Instant::now()))
    }

    /// Runs enhanced authentication (§4.12) for clients whose CONNECT names `method`: `answer`
    /// gets each step's client data and decides how the broker replies, for the CONNECT and
    /// for re-authentications on an open connection. A CONNECT with another method is refused
    /// with 0x8C (Bad authentication method), as without this call; one without a method still
    /// connects. Replaces any earlier answer.
    ///
    /// ```
    /// use bytes::Bytes;
    /// use mqtt_glide::testing::{AuthStep, TestBroker};
    ///
    /// # async fn demo(broker: TestBroker) {
    /// // One challenge, then the client must have answered it with "signed:nonce".
    /// broker.enhanced_auth("example-nonce-token", |request| match request.data.as_deref() {
    ///     None => AuthStep::Continue(Bytes::from_static(b"nonce")),
    ///     Some(b"signed:nonce") => AuthStep::Accept(None),
    ///     Some(_) => AuthStep::Refuse,
    /// });
    /// # }
    /// ```
    pub fn enhanced_auth(
        &self,
        method: impl Into<ByteString>,
        answer: impl Fn(&AuthRequest) -> AuthStep + Send + Sync + 'static,
    ) {
        lock(&self.shared).enhanced_auth = Some((method.into(), Arc::new(answer)));
    }

    /// Sends every connected client a DISCONNECT with `reason`, then closes the connections.
    pub fn disconnect_all(&self, reason: DisconnectReason) {
        let state = lock(&self.shared);
        for conn in state.connections.values() {
            let _ = conn
                .tx
                .send(Outgoing::Packet(Packet::Disconnect(Disconnect::new(reason))));
            let _ = conn.tx.send(Outgoing::Close);
        }
    }
}

impl Drop for TestBroker {
    fn drop(&mut self) {
        self.accept_task.abort();
        let mut state = lock(&self.shared);
        state.stopped = true;
        for (_, mut conn) in state.connections.drain() {
            if let Some(task) = conn.task.take() {
                task.abort();
            }
        }
        for (_, pending) in state.pending_wills.drain() {
            pending.task.abort();
        }
    }
}

impl std::fmt::Debug for TestBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TestBroker")
            .field("port", &self.port)
            .finish_non_exhaustive()
    }
}

fn will_delivery(will: WillMessage) -> Delivery {
    Delivery {
        message: PublishMessage {
            topic: will.topic,
            payload: will.payload,
            properties: PublishProperties {
                correlation_data: will.correlation_data,
                message_expiry_interval: will.message_expiry_interval,
                content_type: will.content_type,
                user_properties: will.user_properties,
                payload_format_indicator: will.payload_format_indicator,
                response_topic: will.response_topic,
            }
            .into(),
        },
        qos: will.qos,
        retain: will.retain,
    }
}

/// One client connection: CONNECT handshake, then packets until it closes.
async fn serve(shared: Arc<Shared>, id: u64, stream: TcpStream) {
    let (read, write) = stream.into_split();
    let mut frames = FramedRead::new(read, V5Codec::default());
    let Some(Ok((DecodedFrame::Control(Packet::Connect(connect)), _))) = frames.next().await else {
        unregister(&shared, id);
        return;
    };
    let (tx, rx) = mpsc::unbounded_channel();
    let mut writer = AbortOnDrop(tokio::spawn(write_loop(write, rx)));
    // The client's limit holds from its CONNECT on, for AUTH challenges and a refusal too.
    let max_packet_size = connect.max_packet_size.map_or(0, std::num::NonZeroU32::get);
    let _ = tx.send(Outgoing::Limit(max_packet_size));

    // Unique ([MQTT-3.1.3-6]): a client may have chosen such an id itself, also one still
    // authenticating. Noted at once, so one assigned meanwhile skips it.
    let (client_id, assigned) = {
        let mut state = lock(&shared);
        let assigned = connect.client_id.is_empty().then(|| {
            let mut n = id;
            loop {
                let candidate = format!("test-broker-{n}");
                if !state.sessions.contains_key(&candidate)
                    && !state.connections.values().any(|conn| conn.client_id == candidate)
                    && !state.connecting.values().any(|taken| *taken == candidate)
                {
                    break candidate;
                }
                n += 1;
            }
        });
        let client_id = assigned.clone().unwrap_or_else(|| connect.client_id.to_string());
        state.connecting.insert(id, client_id.clone());
        (client_id, assigned)
    };
    // A refusal set on the broker wins; then enhanced authentication before the CONNACK (§4.12).
    let refuse_with = lock(&shared).refuse_with;
    let accepted = match (refuse_with, connect.auth_method.clone()) {
        (Some(reason), _) => Err(reason),
        (None, None) => Ok(None),
        (None, Some(method)) => {
            let configured = lock(&shared).enhanced_auth.clone();
            match configured.filter(|(accepted, _)| *accepted == method) {
                None => Err(ConnectAckReason::BadAuthenticationMethod),
                Some((_, answer)) => authenticate_connect(
                    &answer,
                    &method,
                    &client_id,
                    connect.auth_data.clone(),
                    &tx,
                    &mut frames,
                )
                .await
                .map(|data| Some((method, data))),
            }
        }
    };
    let (auth_method, auth_data) = match accepted {
        Ok(auth) => auth.map_or((None, None), |(method, data)| (Some(method), data)),
        Err(reason) => {
            let _ = tx.send(Outgoing::Packet(Packet::ConnectAck(Box::new(ConnectAck {
                reason_code: reason,
                ..ConnectAck::default()
            }))));
            let _ = tx.send(Outgoing::Close);
            let _ = (&mut writer.0).await;
            unregister(&shared, id);
            return;
        }
    };
    let wills_now = {
        let mut state = lock(&shared);
        state.connecting.remove(&id);
        // No placeholder: the connection was dropped while its CONNECT was read.
        let Some(mut placeholder) = state.connections.remove(&id) else {
            return;
        };
        let task = placeholder.task.take();
        // A new connection with the same Client Identifier takes the session over (§3.1.4).
        let taken_over: Vec<u64> = state
            .connections
            .iter()
            .filter(|(_, conn)| conn.client_id == client_id)
            .map(|(other, _)| *other)
            .collect();
        let mut lost_wills = Vec::new();
        for other in taken_over {
            if let Some(conn) = state.connections.get(&other) {
                let _ = conn.tx.send(Outgoing::Packet(Packet::Disconnect(Disconnect::new(
                    DisconnectReason::SessionTakenOver,
                ))));
                let _ = conn.tx.send(Outgoing::Close);
            }
            lost_wills.extend(state.end_connection(other).and_then(|(_, will)| will));
        }
        // Clean Start discards a kept session; otherwise an unexpired one resumes (§3.1.2.4).
        let kept = state.sessions.remove(&client_id);
        let resumed = kept.filter(|session| !connect.clean_start && !session.expired(tokio::time::Instant::now()));
        // The Will of the connection taken over (§3.1.4), or one still delayed from a lost
        // connection: published now, unless it has a delay and this connection resumes the
        // session, which cancels it ([MQTT-3.1.3-9]); a new session ends the old one first.
        if let Some(pending) = state.pending_wills.remove(&client_id) {
            pending.task.abort();
            lost_wills.push(LostWill {
                client_id: client_id.clone(),
                will: pending.will,
                delay: 1,
            });
        }
        let wills_now: Vec<_> = lost_wills
            .into_iter()
            .filter(|lost| lost.delay == 0 || resumed.is_none())
            .map(|lost| lost.will)
            .collect();
        let mut conn = Conn::new(client_id.clone(), tx.clone(), task);
        conn.will = connect.will_message.clone();
        let session_expiry = state.session_expiry;
        conn.session_expiry = session_expiry.unwrap_or(connect.session_expiry_interval);
        conn.receive_max = connect
            .receive_max
            .map_or(usize::from(u16::MAX), |max| usize::from(max.get()));
        conn.max_packet_size = max_packet_size;
        let _ = tx.send(Outgoing::Packet(Packet::ConnectAck(Box::new(ConnectAck {
            session_present: resumed.is_some(),
            max_qos: QoS::AtLeastOnce,
            assigned_client_id: assigned.map(ByteString::from),
            response_info: connect
                .request_response_info
                .then(|| ByteString::from(format!("responses/{client_id}"))),
            auth_method: auth_method.clone(),
            auth_data,
            session_expiry_interval: session_expiry,
            // Delivered messages never carry them (see the module documentation).
            subscription_identifiers_available: false,
            ..ConnectAck::default()
        }))));
        if let Some(session) = resumed {
            conn.subscriptions = session.subscriptions;
            conn.next_packet_id = session.next_packet_id;
            // Unacknowledged deliveries again, then what queued up meanwhile.
            conn.resume(session.unacked);
            for delivery in session.queued {
                conn.deliver(delivery);
            }
        }
        state.connections.insert(id, conn);
        state.connects += 1;
        wills_now
    };
    for will in wills_now {
        route(&shared, None, will_delivery(will));
    }
    shared.changed.notify_waiters();

    let mut clean_disconnect = false;
    let mut reauthenticating = false;
    loop {
        let frame = tokio::select! {
            frame = frames.next() => frame,
            // The broker ended the connection with a DISCONNECT of its own: it reads nothing
            // after it ([MQTT-3.14.4-2]).
            _ = &mut writer.0 => break,
        };
        let frame = match frame {
            Some(Ok((frame, _))) => frame,
            // A Malformed Packet or Protocol Error: a DISCONNECT with its reason (§4.13).
            Some(Err(error)) => {
                if !matches!(error, DecodeError::Io(_)) {
                    let reason = error.to_reason_code();
                    let _ = tx.send(Outgoing::Packet(Packet::Disconnect(Disconnect::new(reason))));
                }
                break;
            }
            None => break,
        };
        match frame {
            DecodedFrame::Publish(packet) => {
                // What the broker could not forward, a control character in the topic for one
                // (§1.5.4), ends the connection as at Mosquitto and HiveMQ: taken and then
                // dropped, it would look delivered to the publisher.
                let delivery = Delivery {
                    message: packet.message,
                    qos: packet.meta.qos,
                    retain: packet.meta.retain,
                };
                if !fits(&delivery, 0) {
                    let refusal = Disconnect::new(DisconnectReason::MalformedPacket);
                    let _ = tx.send(Outgoing::Packet(Packet::Disconnect(refusal)));
                    break;
                }
                let received = ReceivedPublish {
                    client_id: client_id.clone(),
                    topic: delivery.message.topic.clone(),
                    payload: delivery.message.payload.clone(),
                    qos: delivery.qos,
                    retain: delivery.retain,
                    dup: packet.meta.dup,
                    properties: delivery.message.properties.clone().into(),
                };
                let (answer, withhold) = {
                    let state = lock(&shared);
                    (state.ack_with.clone(), state.withhold_pubacks)
                };
                let ack = packet.meta.packet_id.map(|packet_id| {
                    let ack = answer.map_or_else(|| PubAck::new(PublishAckReason::Success), |answer| answer(&received));
                    (packet_id, ack)
                });
                // Routed, then recorded, both before the PUBACK: a client that saw it
                // acknowledged finds it in `received()`, and one found there is at the
                // subscribers too.
                if ack.as_ref().is_none_or(|(_, ack)| ack.reason.is_success()) {
                    route(&shared, Some(id), delivery);
                    lock(&shared).received.push(received);
                    shared.changed.notify_waiters();
                }
                if let Some((packet_id, ack)) = ack.filter(|_| !withhold) {
                    let _ = tx.send(Outgoing::Packet(Packet::PublishAck(PublishAck {
                        packet_id,
                        reason_code: ack.reason,
                        reason_string: ack.reason_string.filter(|text| !text.contains('\0')),
                        properties: ack
                            .user_properties
                            .into_iter()
                            .filter(|property| !property.name.contains('\0') && !property.value.contains('\0'))
                            .collect(),
                    })));
                }
            }
            DecodedFrame::Control(Packet::Subscribe(subscribe)) => {
                let mut status = Vec::with_capacity(subscribe.topic_filters.len());
                let mut retained = Vec::new();
                {
                    let mut state = lock(&shared);
                    for (filter, options) in &subscribe.topic_filters {
                        if filter_invalid(filter) {
                            status.push(SubscribeAckReason::TopicFilterInvalid);
                            continue;
                        }
                        if let Some(reason) = state.refused_filters.get(&**filter) {
                            status.push(*reason);
                            continue;
                        }
                        let (group, filter) = split_shared(filter);
                        let qos = options.qos.min(QoS::AtLeastOnce);
                        status.push(if qos == QoS::AtMostOnce {
                            SubscribeAckReason::GrantedQos0
                        } else {
                            SubscribeAckReason::GrantedQos1
                        });
                        // Retain Handling (§3.8.3.1): 0 always, 1 only for a new subscription,
                        // 2 never; a shared subscription gets none ([MQTT-3.8.4-4]).
                        let existed = state.connections.get(&id).is_some_and(|conn| {
                            conn.subscriptions
                                .iter()
                                .any(|sub| sub.filter == filter && sub.group == group)
                        });
                        let send_retained = match options.retain_handling {
                            RetainHandling::AtSubscribe => true,
                            RetainHandling::AtSubscribeNew => !existed,
                            RetainHandling::NoAtSubscribe => false,
                        };
                        if group.is_none() && send_retained {
                            retained.extend(
                                state
                                    .retained
                                    .iter()
                                    .filter(|(topic, _)| topic_matches(&filter, topic))
                                    .map(|(_, delivery)| Delivery {
                                        qos: delivery.qos.min(qos),
                                        ..delivery.clone()
                                    }),
                            );
                        }
                        if let Some(conn) = state.connections.get_mut(&id) {
                            conn.subscriptions
                                .retain(|sub| !(sub.filter == filter && sub.group == group));
                            conn.subscriptions.push(Subscription {
                                filter,
                                group,
                                qos,
                                no_local: options.no_local,
                                retain_as_published: options.retain_as_published,
                            });
                        }
                    }
                    // The SUBACK, then the retained messages, under the lock: a message routed
                    // meanwhile comes after them, not before.
                    let _ = tx.send(Outgoing::Packet(Packet::SubscribeAck(SubscribeAck {
                        packet_id: subscribe.packet_id,
                        status,
                        properties: Vec::new(),
                        reason_string: None,
                    })));
                    if let Some(conn) = state.connections.get_mut(&id) {
                        for delivery in retained {
                            conn.deliver(delivery);
                        }
                    }
                }
                shared.changed.notify_waiters();
            }
            DecodedFrame::Control(Packet::Unsubscribe(unsubscribe)) => {
                let status = {
                    let mut state = lock(&shared);
                    let state = &mut *state;
                    let conn = state.connections.get_mut(&id);
                    let mut status = Vec::new();
                    if let Some(conn) = conn {
                        for filter in &unsubscribe.topic_filters {
                            if filter_invalid(filter) {
                                status.push(UnsubscribeAckReason::TopicFilterInvalid);
                                continue;
                            }
                            if let Some(&reason) = state.refused_unsubscribes.get(&**filter) {
                                status.push(reason);
                                continue;
                            }
                            let (group, filter) = split_shared(filter);
                            let before = conn.subscriptions.len();
                            conn.subscriptions
                                .retain(|sub| !(sub.filter == filter && sub.group == group));
                            status.push(if conn.subscriptions.len() < before {
                                UnsubscribeAckReason::Success
                            } else {
                                UnsubscribeAckReason::NoSubscriptionExisted
                            });
                        }
                    }
                    status
                };
                let _ = tx.send(Outgoing::Packet(Packet::UnsubscribeAck(UnsubscribeAck {
                    packet_id: unsubscribe.packet_id,
                    status,
                    properties: Vec::new(),
                    reason_string: None,
                })));
                shared.changed.notify_waiters();
            }
            DecodedFrame::Control(Packet::PingRequest) => {
                let _ = tx.send(Outgoing::Packet(Packet::PingResponse));
            }
            DecodedFrame::Control(Packet::Auth(auth)) => {
                let answer = lock(&shared).enhanced_auth.clone();
                let expected = if reauthenticating {
                    AuthReasonCode::ContinueAuth
                } else {
                    AuthReasonCode::ReAuth
                };
                let valid =
                    auth.reason_code == expected && auth.auth_method.is_some() && auth.auth_method == auth_method;
                // Configured meanwhile for another method: this connection's is not accepted any more.
                if valid
                    && answer
                        .as_ref()
                        .is_none_or(|(method, _)| Some(method) != auth_method.as_ref())
                {
                    let _ = tx.send(Outgoing::Packet(Packet::Disconnect(Disconnect::new(
                        DisconnectReason::BadAuthenticationMethod,
                    ))));
                    break;
                }
                let step = answer.filter(|_| valid).map(|(_, answer)| {
                    answer(&AuthRequest {
                        client_id: client_id.clone(),
                        data: auth.auth_data,
                        reauthentication: true,
                    })
                });
                let method = auth.auth_method;
                match step {
                    Some(AuthStep::Continue(challenge)) => {
                        reauthenticating = true;
                        let _ = tx.send(Outgoing::Packet(auth_packet(
                            AuthReasonCode::ContinueAuth,
                            method,
                            Some(challenge),
                        )));
                    }
                    Some(AuthStep::Accept(data)) => {
                        reauthenticating = false;
                        let _ = tx.send(Outgoing::Packet(auth_packet(AuthReasonCode::Success, method, data)));
                    }
                    Some(AuthStep::Refuse) => {
                        let _ = tx.send(Outgoing::Packet(Packet::Disconnect(Disconnect::new(
                            DisconnectReason::NotAuthorized,
                        ))));
                        break;
                    }
                    // AUTH without an exchange to belong to ([MQTT-4.12.0-7], [MQTT-4.12.1-1]).
                    None => {
                        let _ = tx.send(Outgoing::Packet(Packet::Disconnect(Disconnect::new(
                            DisconnectReason::ProtocolError,
                        ))));
                        break;
                    }
                }
            }
            DecodedFrame::Control(Packet::PublishAck(ack)) => {
                if let Some(conn) = lock(&shared).connections.get_mut(&id) {
                    conn.acknowledged(ack.packet_id);
                }
            }
            DecodedFrame::Control(Packet::Disconnect(disconnect)) => {
                // Only Normal disconnection discards the Will ([MQTT-3.14.4-3]); any other
                // reason, 0x04 and the error codes alike, keeps it.
                clean_disconnect = disconnect.reason_code == DisconnectReason::NormalDisconnection;
                // The client may change its Session Expiry Interval when it leaves (§3.14.2.2.2).
                if let Some(expiry) = disconnect.session_expiry_interval
                    && let Some(conn) = lock(&shared).connections.get_mut(&id)
                {
                    conn.session_expiry = expiry;
                }
                break;
            }
            DecodedFrame::Control(_) => {}
        }
    }

    let will = {
        let mut state = lock(&shared);
        let lost = state.end_connection(id).and_then(|(_, will)| will);
        lost.filter(|_| !clean_disconnect)
            .and_then(|lost| hold_will(&shared, &mut state, lost))
    };
    if let Some(will) = will {
        route(&shared, None, will_delivery(will));
    }
    let _ = tx.send(Outgoing::Close);
    // A finished writer has nothing left to wait for, and one that ended the connection
    // itself was awaited above: polled again, its handle would panic.
    if !writer.0.is_finished() {
        let _ = (&mut writer.0).await;
    }
}

/// The CONNECT part of enhanced authentication: challenges until `answer` accepts (its
/// CONNACK data) or refuses (0x87), or the client sends anything but the AUTH answer (0x82,
/// [MQTT-3.1.2-30]).
async fn authenticate_connect(
    answer: &AuthFn,
    method: &ByteString,
    client_id: &str,
    mut data: Option<Bytes>,
    tx: &mpsc::UnboundedSender<Outgoing>,
    frames: &mut FramedRead<tokio::net::tcp::OwnedReadHalf, V5Codec>,
) -> Result<Option<Bytes>, ConnectAckReason> {
    loop {
        let request = AuthRequest {
            client_id: client_id.to_owned(),
            data,
            reauthentication: false,
        };
        match answer(&request) {
            AuthStep::Accept(data) => return Ok(data),
            AuthStep::Refuse => return Err(ConnectAckReason::NotAuthorized),
            AuthStep::Continue(challenge) => {
                let challenge = auth_packet(AuthReasonCode::ContinueAuth, Some(method.clone()), Some(challenge));
                let _ = tx.send(Outgoing::Packet(challenge));
                match frames.next().await {
                    Some(Ok((DecodedFrame::Control(Packet::Auth(auth)), _)))
                        if auth.reason_code == AuthReasonCode::ContinueAuth
                            && auth.auth_method.as_ref() == Some(method) =>
                    {
                        data = auth.auth_data;
                    }
                    _ => return Err(ConnectAckReason::ProtocolError),
                }
            }
        }
    }
}

fn auth_packet(reason_code: AuthReasonCode, method: Option<ByteString>, data: Option<Bytes>) -> Packet {
    Packet::Auth(Auth {
        reason_code,
        auth_method: method,
        auth_data: data,
        ..Auth::default()
    })
}

/// Whether `delivery` can be encoded within `max_packet_size` (0: no limit beyond the
/// protocol's): a client's Maximum Packet Size, or a topic the broker could not forward.
fn fits(delivery: &Delivery, max_packet_size: u32) -> bool {
    let wire = PublishDelivery {
        dup: false,
        retain: delivery.retain,
        qos: delivery.qos,
        packet_id: (delivery.qos != QoS::AtMostOnce).then_some(NonZeroU16::MAX),
    };
    encode_publish(&delivery.message, wire, max_packet_size, &mut BytesMut::new()).is_ok()
}

/// Aborts the writer when the connection's task ends early (aborted: a network cut sends
/// nothing more, not what is still queued).
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn unregister(shared: &Shared, id: u64) {
    let mut state = lock(shared);
    state.connections.remove(&id);
    state.connecting.remove(&id);
}

async fn write_loop(mut write: OwnedWriteHalf, mut rx: mpsc::UnboundedReceiver<Outgoing>) {
    let mut codec = V5Codec::default();
    let mut buf = BytesMut::new();
    while let Some(outgoing) = rx.recv().await {
        buf.clear();
        let encoded = match outgoing {
            Outgoing::Limit(max_packet_size) => {
                codec.set_max_outbound_size(max_packet_size);
                false
            }
            Outgoing::Packet(packet) => codec.encode_packet(packet, &mut buf).is_ok(),
            Outgoing::Publish {
                delivery,
                packet_id,
                dup,
            } => {
                let wire = PublishDelivery {
                    dup,
                    retain: delivery.retain,
                    qos: delivery.qos,
                    packet_id,
                };
                encode_publish(&delivery.message, wire, codec.max_outbound_size(), &mut buf).is_ok()
            }
            Outgoing::Close => break,
        };
        if encoded && write.write_all(&buf).await.is_err() {
            break;
        }
    }
    let _ = write.shutdown().await;
}

/// A connection to deliver to, at a QoS, and whether RETAIN is kept (Retain As Published).
type Target = (u64, QoS, bool);

/// Delivers `delivery` to every matching subscription (one member per shared group) and
/// updates the retained store. `from` is the publishing connection, for No Local.
fn route(shared: &Shared, from: Option<u64>, delivery: Delivery) {
    let mut state = lock(shared);
    if delivery.retain {
        if delivery.message.payload.is_empty() {
            state.retained.remove(&delivery.message.topic);
        } else {
            state.retained.insert(delivery.message.topic.clone(), delivery.clone());
        }
    }
    let topic = delivery.message.topic.clone();
    // A shared subscription is its share name and its filter ([MQTT-4.8.2]): two filters in one
    // group are two subscriptions, each delivering a copy.
    let mut groups: BTreeMap<(ByteString, ByteString), Vec<Target>> = BTreeMap::new();
    let mut targets = Vec::new();
    for (id, conn) in &state.connections {
        let mut best: Option<(QoS, bool)> = None;
        for sub in &conn.subscriptions {
            if !topic_matches(&sub.filter, &topic) || (sub.no_local && from == Some(*id)) {
                continue;
            }
            match &sub.group {
                Some(group) => groups.entry((group.clone(), sub.filter.clone())).or_default().push((
                    *id,
                    sub.qos,
                    sub.retain_as_published,
                )),
                None => best = merge_matches(best, sub),
            }
        }
        if let Some((qos, rap)) = best {
            targets.push((*id, qos, rap));
        }
    }
    for members in groups.values_mut() {
        members.sort_by_key(|(id, _, _)| *id);
        let pick = state.shared_cursor % members.len();
        targets.push(members[pick]);
    }
    if !groups.is_empty() {
        state.shared_cursor += 1;
    }
    // Forwarded as a live message: RETAIN only for Retain As Published ([MQTT-3.3.1-12], [MQTT-3.3.1-13]).
    let forward = |qos: QoS, rap: bool| Delivery {
        qos: delivery.qos.min(qos),
        retain: delivery.retain && rap,
        message: delivery.message.clone(),
    };
    for (id, qos, rap) in targets {
        if let Some(conn) = state.connections.get_mut(&id) {
            conn.deliver(forward(qos, rap));
        }
    }
    // Disconnected clients with a session keep their QoS 1 messages until they return
    // (shared groups deliver to their connected members only).
    let now = tokio::time::Instant::now();
    state.sessions.retain(|_, session| !session.expired(now));
    for session in state.sessions.values_mut() {
        let matching = session
            .subscriptions
            .iter()
            .filter(|sub| sub.group.is_none() && topic_matches(&sub.filter, &topic));
        let best = matching.fold(None, merge_matches);
        if let Some((qos, rap)) = best
            && delivery.qos.min(qos) == QoS::AtLeastOnce
        {
            session.queued.push(forward(qos, rap));
        }
    }
}

/// Several matching subscriptions of one client deliver one copy: at the highest QoS, with
/// RETAIN kept if any of them asks for it (the spec leaves this open).
fn merge_matches(best: Option<(QoS, bool)>, sub: &Subscription) -> Option<(QoS, bool)> {
    Some(best.map_or((sub.qos, sub.retain_as_published), |(qos, rap)| {
        (qos.max(sub.qos), rap || sub.retain_as_published)
    }))
}

/// Whether `filter` breaks the Topic Filter rules (§4.7.1, §4.7.3, §1.5.4) or, for a shared
/// subscription, those of §4.8.2: answered with 0x8F Topic Filter invalid.
fn filter_invalid(filter: &str) -> bool {
    if filter.is_empty() || topic_filter_bytes_invalid(filter.as_bytes()) || utf8_disallowed(filter) {
        return true;
    }
    let Some(shared) = filter.strip_prefix("$share/") else {
        return false;
    };
    shared
        .split_once('/')
        .is_none_or(|(share_name, topic)| validate_share_name(share_name).is_err() || topic.is_empty())
}

/// `$share/<group>/<filter>` → `(Some(group), filter)`; anything else → `(None, filter)`.
fn split_shared(filter: &ByteString) -> (Option<ByteString>, ByteString) {
    if let Some(rest) = filter.strip_prefix("$share/")
        && let Some((group, inner)) = rest.split_once('/')
    {
        return (Some(group.into()), inner.into());
    }
    (None, filter.clone())
}
