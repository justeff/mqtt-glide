//! Write task: prioritized control over commands; encode + batched flush on `FramedWrite`.
//!
//! Inbound PUBACKs and outbound PUBLISH frames are fed via [`SinkExt::feed`] (or encoded into the
//! write buffer) and flushed once after draining ready siblings — fewer TCP syscalls under load.
//! PING / DISCONNECT still flush immediately.

mod ack_watch;
mod acks;
mod commands;
mod io;
mod keepalive;
mod restore;

#[cfg(test)]
mod tests;

use std::collections::VecDeque;
use std::num::NonZeroU16;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use futures_util::SinkExt;
use tokio::io::AsyncWrite;
use tokio::sync::oneshot;
use tokio_util::codec::FramedWrite;

use bytestring::ByteString;

use crate::codec::{DisconnectReason, Packet, PublishMessage, QoS, SubscriptionOptions, V5Codec};
use crate::connection::packet_id::{InflightPots, PacketIdMap};
use crate::connection::subscriptions::SubscriptionRegistry;
use crate::connection::{
    CommandReceiver, ControlMessage, ControlReceiver, Generation, PublishReply, StopSignal, SubscribeReply,
    UnsubscribeReply,
};
use crate::error::{ProtocolError, TransportError};

use self::acks::{complete_subscribe_ack, complete_unsubscribe_ack, fail_waiters_for_outcome};
use self::commands::{
    CommandDispatch, CommandDispatchCtx, dispatch_client_command, resend_carried, send_parked_publishes,
};
use self::io::{
    ControlCoalesceCtx, FlushAbort, GracefulDisconnectCtx, apply_queued_acks, coalesce_ready_control_and_flush,
    flush_writes, graceful_disconnect, send_disconnect_best_effort, send_packet,
};
use self::keepalive::keep_alive_ping_timer;

pub(crate) use self::io::feed_inbound_publish_ack;

/// The session's framed writer. The write task holds it while it writes; the read task takes it
/// when free to write PUBACKs itself instead of waking the write task for them.
///
/// PUBACKs the read task could not write because the writer was taken wait in
/// [`PendingAcks`] next to it, and whoever holds the writer next feeds them before any newer
/// PUBACK, so inbound PUBACKs leave in the order the PUBLISHes came in ([MQTT-4.6.0-2]).
pub(crate) struct SharedWriter<W>(Arc<SharedWriterInner<W>>);

struct SharedWriterInner<W> {
    framed: tokio::sync::Mutex<FramedWrite<W, V5Codec>>,
    pending_acks: PendingAcks,
}

impl<W> Clone for SharedWriter<W> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<W> SharedWriter<W> {
    pub(crate) fn new(framed: FramedWrite<W, V5Codec>) -> Self {
        Self(Arc::new(SharedWriterInner {
            framed: tokio::sync::Mutex::new(framed),
            pending_acks: PendingAcks::default(),
        }))
    }

    pub(crate) fn try_lock(
        &self,
    ) -> Result<tokio::sync::MutexGuard<'_, FramedWrite<W, V5Codec>>, tokio::sync::TryLockError> {
        self.0.framed.try_lock()
    }

    pub(crate) async fn lock(&self) -> tokio::sync::MutexGuard<'_, FramedWrite<W, V5Codec>> {
        self.0.framed.lock().await
    }

    pub(crate) fn pending_acks(&self) -> &PendingAcks {
        &self.0.pending_acks
    }
}

/// Inbound PUBACKs, oldest first, that the read task queued while the writer was taken.
///
/// The read task appends and sends [`ControlMessage::AcksPending`] when the queue was empty;
/// every holder of the writer that feeds PUBACKs feeds these first.
#[derive(Default)]
pub(crate) struct PendingAcks {
    ids: std::sync::Mutex<Vec<NonZeroU16>>,
    /// `ids.len()`, readable without the lock: the read task checks it per QoS 1 publish.
    queued: AtomicUsize,
    /// The write task sent its last DISCONNECT: nothing may follow it ([MQTT-3.14.4-1]).
    closed: AtomicBool,
    /// Reason code of a DISCONNECT the read task asked for over a broken packet, from the
    /// moment the write task took up the request (0: none). A `shutdown()` that cuts the
    /// write short still sends it instead of a Normal Disconnection.
    owed: std::sync::atomic::AtomicU8,
}

impl PendingAcks {
    /// Called by the write task, holding the writer, after its last DISCONNECT. A read task
    /// still running (a graceful drain whose budget ran out) then writes no PUBACK after it.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    /// Whether [`Self::close`] was called; read while holding the writer.
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Records that the connection ends with a DISCONNECT with `reason` (a protocol error).
    pub(crate) fn owe_disconnect(&self, reason: DisconnectReason) {
        self.owed.store(u8::from(reason), Ordering::Release);
    }

    /// The DISCONNECT recorded by [`Self::owe_disconnect`], if any.
    pub(crate) fn owed_disconnect(&self) -> Option<DisconnectReason> {
        match self.owed.load(Ordering::Acquire) {
            0 => None,
            code => DisconnectReason::try_from(code).ok(),
        }
    }

    /// Queues `ids` (emptied) behind the PUBACKs already waiting. `true` when the queue was
    /// empty: the write task has no [`ControlMessage::AcksPending`] for them yet.
    pub(crate) fn push(&self, ids: &mut Vec<NonZeroU16>) -> bool {
        let mut queue = self.ids.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let was_empty = queue.is_empty();
        self.queued.fetch_add(ids.len(), Ordering::AcqRel);
        queue.append(ids);
        was_empty
    }

    /// PUBACKs queued and not yet fed to the writer.
    pub(crate) fn len(&self) -> usize {
        self.queued.load(Ordering::Acquire)
    }

    /// Feeds every queued PUBACK into `framed`, without flushing; returns how many. The caller
    /// holds the writer. On an encoder error the refused PUBACK and the ones after it stay
    /// queued.
    pub(crate) fn feed<W>(
        &self,
        framed: &mut FramedWrite<W, V5Codec>,
        counter: Option<&Arc<AtomicUsize>>,
    ) -> Result<usize, WriteOutcome>
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let mut queue = self.ids.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        for (fed, &packet_id) in queue.iter().enumerate() {
            if let Err(outcome) = feed_inbound_publish_ack(framed, packet_id, counter) {
                queue.drain(..fed);
                self.queued.fetch_sub(fed, Ordering::AcqRel);
                return Err(outcome);
            }
        }
        let fed = queue.len();
        if fed > 0 {
            queue.clear();
            self.queued.fetch_sub(fed, Ordering::AcqRel);
        }
        Ok(fed)
    }

    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> Vec<NonZeroU16> {
        self.ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

/// Takes the writer, without waiting when it is free. `Mutex::lock` counts against the task's
/// cooperative budget even when uncontended, which made a busy write task yield more often.
async fn lock_writer<W>(shared: &SharedWriter<W>) -> tokio::sync::MutexGuard<'_, FramedWrite<W, V5Codec>> {
    match shared.try_lock() {
        Ok(writer) => writer,
        Err(_) => shared.lock().await,
    }
}

#[allow(unused_imports, reason = "re-exported for crate callers and write::tests")]
pub(crate) use self::acks::{ack_generation_applies, complete_publish_ack};

// Bring submodule helpers into this module's namespace so `write::tests` can `use super::*`.
#[cfg(test)]
#[allow(unused_imports, reason = "write::tests reaches these through super::*")]
use self::acks::{app_error_from_write_outcome, fail_all_waiters};
#[cfg(test)]
#[allow(unused_imports, reason = "write::tests reaches these through super::*")]
use self::commands::{
    finish_publish_encode_error, handle_publish, validate_subscribe_request, validate_unsubscribe_request,
};
#[cfg(test)]
#[allow(unused_imports, reason = "write::tests reaches these through super::*")]
use crate::codec::PublishAck;
#[cfg(test)]
#[allow(unused_imports, reason = "write::tests reaches these through super::*")]
use crate::error::ClientError;
#[cfg(test)]
#[allow(unused_imports, reason = "write::tests reaches these through super::*")]
use tokio::sync::mpsc;

/// Soft threshold: flush the write buffer once it reaches this many encoded bytes
/// mid-coalesce (still followed by an explicit flush at the end of each batch).
///
/// Larger values reduce syscall count on pipelined/large-payload bursts; the
/// adaptive coalesce path still flushes every batch, so sparse serial publishes
/// are not held waiting for this threshold.
pub(super) const WRITE_BUFFER_SOFT_FLUSH_BYTES: usize = 16 * 1024;

/// Write buffer capacity an idle buffer returns to: what `FramedWrite::new` starts with. A start
/// of 16 KiB (one soft flush) measured 5% slower at 512 callers with 16 KiB payloads.
pub(crate) const WRITE_BUFFER_START_BYTES: usize = 8 * 1024;

/// An empty write buffer larger than this goes back to [`WRITE_BUFFER_START_BYTES`] at the next
/// keep-alive tick.
const WRITE_BUFFER_RETAIN_BYTES: usize = 64 * 1024;

/// Whether a flush found the socket full and got bytes out since the watchdog that keeps
/// `seen` last asked: the broker's TCP acknowledged data, so the broker is alive.
fn peer_drained_socket(blocked_progress: &AtomicU32, seen: &mut u32) -> bool {
    let now = blocked_progress.load(Ordering::Relaxed);
    std::mem::replace(seen, now) != now
}

/// Gives back the memory a burst of large publishes left in the empty write buffer.
///
/// The buffer keeps its largest capacity after a write (up to [`WRITE_BUFFER_HARD_FLUSH_BYTES`]
/// plus one publish). Called on the keep-alive tick, never on the publish path: a connection
/// that keeps sending large bursts shrinks and regrows once per keep-alive interval.
///
/// `capacity()` leaves out the bytes a flush wrote and advanced past, so a buffer just emptied
/// reports little or nothing however large its allocation is. `try_reclaim` takes that space
/// back without allocating, and succeeds only when the allocation holds more than asked.
fn release_idle_write_buffer(buffer: &mut bytes::BytesMut) -> bool {
    if buffer.is_empty() && buffer.try_reclaim(WRITE_BUFFER_RETAIN_BYTES + 1) {
        *buffer = bytes::BytesMut::with_capacity(WRITE_BUFFER_START_BYTES);
        return true;
    }
    false
}

/// Fewest publishes a burst puts in the write buffer before a mid-burst flush. With payloads of
/// [`WRITE_BUFFER_SOFT_FLUSH_BYTES`] or more, the byte threshold alone flushed after every
/// publish; small publishes reach the byte threshold first and flush as before.
pub(super) const PUBLISHES_PER_SOFT_FLUSH: usize = 16;

/// Flush mid-burst at this size whatever the publish count (bounds the buffer for large
/// payloads).
pub(super) const WRITE_BUFFER_HARD_FLUSH_BYTES: usize = 1024 * 1024;

pub(super) use crate::connection::io_batch::MAX_READY_DRAIN;

/// Upper bound on QoS-1 PUBLISHes held while the broker's Receive Maximum window is full.
pub(super) const MAX_PARKED_PUBLISHES: usize = crate::options::DEFAULT_COMMAND_CHANNEL_CAPACITY.get();

/// How often the write task looks whether callers of parked publishes gave up while the
/// command gate is closed ([`PublishWaiters::parked_full`]).
const GATE_RECHECK: Duration = Duration::from_millis(200);

/// Outcome of the write task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WriteOutcome {
    /// Cancelled by the coordinator.
    Cancelled,
    /// Graceful shutdown command received (DISCONNECT sent when possible).
    Shutdown,
    /// Test/skeleton forced exit (supervision hook).
    #[cfg(test)]
    StubExit,
    /// Command channel closed.
    CommandChannelClosed,
    /// Control channel closed.
    ControlChannelClosed,
    /// Socket / encode I/O failure.
    Transport(TransportError),
    /// Encode / protocol failure while writing.
    Protocol(ProtocolError),
    /// The broker broke the protocol in a way only the write task sees (an acknowledgement
    /// that does not answer its request): DISCONNECT 0x82 goes out, then this ends as
    /// [`Self::Protocol`].
    BrokerViolation(ProtocolError),
}

/// Outstanding subscribe/unsubscribe waiters keyed by Packet Identifier.
pub(super) struct SubUnsubWaiters {
    pub(super) subscribe: PacketIdMap<PendingSubscribe>,
    pub(super) unsubscribe: PacketIdMap<PendingUnsubscribe>,
    /// A request left the maps since [`Self::take_changed`]: answered or failed to send. The
    /// subscription restore looks again then (see [`restore::Restore`]), whichever path removed
    /// it. Set at the start, so it looks once at first.
    changed: bool,
}

pub(super) struct PendingSubscribe {
    /// `None` for the driver's own SUBSCRIBEs restoring subscriptions ([`restore::Restore`]).
    pub(super) reply: Option<SubscribeReply>,
    pub(super) filters: Vec<(ByteString, SubscriptionOptions)>,
    /// Subscription Identifier the SUBSCRIBE carried (kept in the registry for resubscribe).
    pub(super) id: Option<std::num::NonZeroU32>,
    /// The ack watchdog's look that first saw it unanswered ([`ack_watch::AckWatch`]).
    pub(super) watched_since: Option<u32>,
    /// Filters of the call not sent, as the broker rules them out (CONNACK), with their
    /// positions in the call and the reason the response gives them.
    pub(super) local: Vec<(usize, crate::codec::SubscribeAckReason)>,
}

pub(super) struct PendingUnsubscribe {
    pub(super) reply: UnsubscribeReply,
    pub(super) filters: Vec<ByteString>,
    /// As [`PendingSubscribe::watched_since`].
    pub(super) watched_since: Option<u32>,
}

impl PendingSubscribe {
    pub(super) fn new(
        reply: Option<SubscribeReply>,
        filters: Vec<(ByteString, SubscriptionOptions)>,
        id: Option<std::num::NonZeroU32>,
    ) -> Self {
        Self {
            reply,
            filters,
            id,
            watched_since: None,
            local: Vec::new(),
        }
    }
}

impl PendingUnsubscribe {
    pub(super) fn new(reply: UnsubscribeReply, filters: Vec<ByteString>) -> Self {
        Self {
            reply,
            filters,
            watched_since: None,
        }
    }
}

impl SubUnsubWaiters {
    fn new() -> Self {
        Self {
            subscribe: PacketIdMap::default(),
            unsubscribe: PacketIdMap::default(),
            changed: true,
        }
    }

    /// Takes the SUBSCRIBE waiter of `packet_id` out, if any.
    pub(super) fn remove_subscribe(&mut self, packet_id: NonZeroU16) -> Option<PendingSubscribe> {
        let removed = self.subscribe.remove(&packet_id);
        self.changed |= removed.is_some();
        removed
    }

    /// Takes the UNSUBSCRIBE waiter of `packet_id` out, if any.
    pub(super) fn remove_unsubscribe(&mut self, packet_id: NonZeroU16) -> Option<PendingUnsubscribe> {
        let removed = self.unsubscribe.remove(&packet_id);
        self.changed |= removed.is_some();
        removed
    }

    /// Whether a request left the maps since the last call.
    pub(super) fn take_changed(&mut self) -> bool {
        std::mem::take(&mut self.changed)
    }

    fn is_empty(&self) -> bool {
        self.subscribe.is_empty() && self.unsubscribe.is_empty()
    }

    /// Whether a request still has a caller waiting for its acknowledgement (the driver's own
    /// restore retries and requests whose caller gave up have none).
    pub(super) fn have_callers(&self) -> bool {
        self.subscribe
            .values()
            .any(|pending| pending.reply.as_ref().is_some_and(|reply| !reply.is_closed()))
            || self.unsubscribe.values().any(|pending| !pending.reply.is_closed())
    }

    /// Every request with the ack watchdog's mark, for [`ack_watch::AckWatch::look`].
    fn watched(&mut self) -> impl Iterator<Item = (&mut Option<u32>, crate::error::Awaited)> {
        let subscribes = self
            .subscribe
            .values_mut()
            .map(|pending| (&mut pending.watched_since, crate::error::Awaited::SubAck));
        let unsubscribes = self
            .unsubscribe
            .values_mut()
            .map(|pending| (&mut pending.watched_since, crate::error::Awaited::UnsubAck));
        subscribes.chain(unsubscribes)
    }
}

/// Outstanding outbound QoS-1 publish waiters keyed by Packet Identifier.
///
/// Waiters are completed only by a [`ControlMessage::PublishAck`] whose `generation`
/// matches the write task's live [`Generation`].
///
/// After a PUBLISH is encoded, the Packet Identifier stays reserved until that PUBACK
/// (or session teardown) even if the caller drops the oneshot ([MQTT-2.2.1-3]).
///
/// `parked` is a FIFO of QoS-1 PUBLISHes that arrived while the broker's Receive Maximum
/// window was full ([MQTT-4.9.0-2]). They are sent in order as PUBACKs free slots.
/// SUBSCRIBE / UNSUBSCRIBE keep flowing past them; only when the queue reaches
/// [`MAX_PARKED_PUBLISHES`] does the write task stop reading commands, so backpressure
/// reaches the bounded command channel instead of growing memory.
///
/// With a resumable session each in-flight entry also keeps its message, so that a
/// connection loss can hand it to the next connection for resending. Carried ones that do not
/// fit the new connection's Receive Maximum wait in `resend_parked`, ahead of `parked`.
#[derive(Debug, Default)]
pub(crate) struct PublishWaiters {
    pub(super) by_id: PacketIdMap<InflightPublish>,
    pub(super) parked: VecDeque<PendingOutboundPublish>,
    /// Unacknowledged publishes of a resumed session still to be resent (DUP, original id).
    pub(super) resend_parked: VecDeque<CarriedPublish>,
    pub(super) carry: Option<SessionCarry>,
    /// Keep each in-flight message for a resend (resumable session).
    keep_messages: bool,
    /// Send order of in-flight publishes, for ordered resend after reconnect.
    next_seq: u64,
    /// Outbound Topic Alias bindings of this connection.
    pub(super) aliases: crate::connection::topic_alias::OutboundTopicAliases,
    /// Counters behind [`crate::MqttClient::stats`] (travels with the publish paths).
    pub(super) stats: crate::stats::Stats,
}

/// One QoS-1 PUBLISH on the wire awaiting its PUBACK.
#[derive(Debug)]
pub(crate) struct InflightPublish {
    pub(super) reply: PublishReply,
    /// Sent again with DUP after a reconnect ([`crate::PublishResponse::resent`]).
    pub(super) resent: bool,
    /// Message + retain flag, kept only for resumable sessions.
    pub(super) resend: Option<(PublishMessage, bool)>,
    /// Lifetime the message started with, to count down on a resend.
    pub(super) expiry: Option<ExpiryClock>,
    /// Position in send order (see [`PublishWaiters`]).
    pub(super) seq: u64,
    /// Connections in a row that ended with a broker DISCONNECT while this was the oldest
    /// unacknowledged publish ([`CarriedPublish::refusals`]).
    pub(super) refusals: u8,
}

/// The Message Expiry Interval a publish was first sent with, and when. A resend carries what
/// is left of it, as a broker does when it forwards a message ([MQTT-3.3.2-6]): resending the
/// full interval would let the message outlive its lifetime by the time the reconnect took.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExpiryClock {
    first_sent: tokio::time::Instant,
    interval: u32,
}

impl ExpiryClock {
    /// For a message about to be sent for the first time, if it has an expiry.
    fn start(message: &PublishMessage) -> Option<Self> {
        message.properties.message_expiry_interval.map(|interval| Self {
            first_sent: tokio::time::Instant::now(),
            interval,
        })
    }

    /// Seconds left, at least 1: a resend is owed to the session ([MQTT-4.4.0-1]) even when
    /// the lifetime has run out (0 would mean "deliver only at once"), so it lives a second
    /// more at the broker.
    pub(crate) fn remaining(self) -> u32 {
        let elapsed = u32::try_from(self.first_sent.elapsed().as_secs()).unwrap_or(u32::MAX);
        self.interval.saturating_sub(elapsed).max(1)
    }
}

/// Unacknowledged QoS-1 PUBLISH carried from one connection to the next of a resumed
/// session ([MQTT-4.4.0-1]); the caller's completion stays attached.
#[derive(Debug)]
pub(crate) struct CarriedPublish {
    pub(crate) packet_id: NonZeroU16,
    pub(crate) message: PublishMessage,
    pub(crate) retain: bool,
    pub(crate) reply: PublishReply,
    /// Lifetime the message started with ([`ExpiryClock`]).
    pub(crate) expiry: Option<ExpiryClock>,
    /// Original send order ([MQTT-4.6.0-1]).
    pub(crate) seq: u64,
    /// Connections in a row that the broker ended with a DISCONNECT refusing a publish while
    /// this was the oldest unacknowledged one: the broker acknowledges in order, so that is
    /// the publish it stopped at. Counted by the driver; at
    /// [`BROKER_REFUSALS_BEFORE_GIVING_UP`] the publish fails instead of being resent again.
    pub(crate) refusals: u8,
}

/// Sends of one publish that the broker answers with a DISCONNECT before the client gives it
/// up. [MQTT-4.4.0-1] asks for the resend without a limit, but a broker that disconnects on
/// this publish (an ACL refusal, a payload it cannot take) does so on every resend, and the
/// client reconnected for ever with everything else queued behind it.
pub(crate) const BROKER_REFUSALS_BEFORE_GIVING_UP: u8 = 3;

/// Hand-over slot between connections, owned by the [`Connection`](crate::Connection).
///
/// On connection loss the write task moves what it still owes the application into it; the
/// next connection's write task sends that first, before any new command.
pub(crate) type SessionCarry = Arc<std::sync::Mutex<Carry>>;

/// Contents of a [`SessionCarry`].
#[derive(Debug, Default)]
pub(crate) struct Carry {
    /// Unacknowledged QoS-1 publishes (resumable sessions only), resent with DUP.
    pub(crate) unacked: Vec<CarriedPublish>,
    /// Publishes parked behind the broker's Receive Maximum, never put on the wire; sent like
    /// new ones, before the commands still waiting in the command channel.
    pub(crate) unsent: VecDeque<PendingOutboundPublish>,
    /// Packet Identifier of the oldest publish in `unacked` that was on the wire of the
    /// connection that just ended (`None`: none was).
    pub(crate) oldest_on_wire: Option<NonZeroU16>,
}

impl Carry {
    /// Takes everything out, failing nothing (caller decides).
    pub(crate) fn take_all(&mut self) -> (Vec<CarriedPublish>, VecDeque<PendingOutboundPublish>) {
        self.oldest_on_wire = None;
        (std::mem::take(&mut self.unacked), std::mem::take(&mut self.unsent))
    }
}

impl PublishWaiters {
    #[cfg(test)]
    pub(super) fn new() -> Self {
        Self::default()
    }

    /// `resumable`: the session outlives this connection, so in-flight messages are kept for
    /// a resend ([MQTT-4.4.0-1]).
    fn with_carry(carry: Option<SessionCarry>, resumable: bool) -> Self {
        let keep_messages = carry.is_some() && resumable;
        Self {
            carry,
            keep_messages,
            ..Self::default()
        }
    }

    /// Registers a QoS-1 publish encoded for the first time; keeps the message when the
    /// session is resumable.
    pub(super) fn insert_sent(&mut self, packet_id: NonZeroU16, publish: PendingOutboundPublish) {
        let expiry = if self.keep_messages {
            ExpiryClock::start(&publish.message)
        } else {
            None
        };
        self.register(packet_id, publish, false, expiry, 0);
    }

    /// Registers a QoS-1 publish resent with DUP after a reconnect.
    pub(super) fn insert_resent(
        &mut self,
        packet_id: NonZeroU16,
        publish: PendingOutboundPublish,
        expiry: Option<ExpiryClock>,
        refusals: u8,
    ) {
        self.register(packet_id, publish, true, expiry, refusals);
    }

    fn register(
        &mut self,
        packet_id: NonZeroU16,
        publish: PendingOutboundPublish,
        resent: bool,
        expiry: Option<ExpiryClock>,
        refusals: u8,
    ) {
        let resend = self.keep_messages.then_some((publish.message, publish.retain));
        let seq = self.next_seq;
        self.next_seq += 1;
        self.by_id.insert(
            packet_id,
            InflightPublish {
                reply: publish.reply,
                resent,
                resend,
                expiry,
                seq,
                refusals,
            },
        );
    }

    /// Whether the parked publishes reached [`MAX_PARKED_PUBLISHES`] (the write task must stop
    /// reading commands), counting only callers that still wait: the ones that gave up are
    /// dropped first. They were never sent, and a broker that withholds PUBACKs would otherwise
    /// keep every command out for good, QoS 0 and SUBSCRIBE included, long after those callers
    /// timed out.
    #[inline]
    pub(super) fn parked_full(&mut self) -> bool {
        if self.parked.len() < MAX_PARKED_PUBLISHES {
            return false;
        }
        self.parked.retain(|publish| !publish.reply.is_closed());
        self.parked.len() >= MAX_PARKED_PUBLISHES
    }

    /// Publishes waiting for a slot in the broker's Receive Maximum window (resends first).
    #[inline]
    pub(super) fn waiting_for_window(&self) -> usize {
        self.resend_parked.len() + self.parked.len()
    }

    #[cfg(test)]
    pub(super) fn insert(&mut self, packet_id: NonZeroU16, reply: PublishReply) {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.by_id.insert(
            packet_id,
            InflightPublish {
                reply,
                resent: false,
                resend: None,
                expiry: None,
                seq,
                refusals: 0,
            },
        );
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }
}

/// Outbound PUBLISH command from the client API.
#[derive(Debug)]
pub(crate) struct PendingOutboundPublish {
    pub(super) message: PublishMessage,
    pub(super) qos: QoS,
    pub(super) retain: bool,
    pub(super) reply: PublishReply,
}

/// CONNACK-derived outbound PUBLISH limits ([MQTT-3.2.2-11], [MQTT-3.2.2-14]).
#[derive(Debug, Clone, Copy)]
pub(super) struct BrokerPublishLimits {
    pub(super) max_qos: QoS,
    pub(super) retain_available: bool,
}

/// Negotiated session parameters used by the write task (generation binding, keep-alive).
#[derive(Debug)]
pub(crate) struct WriteSession {
    /// Connection generation for stale PUBACK discard.
    pub generation: Generation,
    /// Effective keep-alive after CONNACK override.
    pub keep_alive: Duration,
    /// Shared subscription registry for app subscribe/unsubscribe updates.
    pub subscription_registry: Arc<RwLock<SubscriptionRegistry>>,
    /// Session cancel (peer close / supervisor).
    pub cancel: StopSignal,
    /// App graceful-shutdown notify — selected before [`Self::cancel`].
    /// The client's graceful shutdown. Only this task may await it ([`StopSignal`] holds one
    /// waker); write tasks of successive sessions never overlap.
    pub shutdown_notify: StopSignal,
    /// Budget for pending inbound PUBACK + DISCONNECT flush ([`crate::DEFAULT_GRACEFUL_DISCONNECT_TIMEOUT`]).
    pub graceful_disconnect_timeout: Duration,
    /// Broker Maximum QoS from CONNACK ([MQTT-3.2.2-11]).
    pub max_qos: QoS,
    /// Broker Retain Available from CONNACK ([MQTT-3.2.2-14]).
    pub retain_available: bool,
    /// Read-task flag: true while blocked on a full handoff (keepalive watchdog exception).
    pub handoff_stalled: Arc<crate::connection::read::HandoffStall>,
    /// Read-task flag: set on any decoded inbound frame (keepalive liveness).
    pub inbound_activity: Arc<AtomicBool>,
    /// Optional bench hook — incremented per inbound QoS-1 PUBACK fed to the write buffer.
    pub bench_inbound_publish_ack_counter: Option<Arc<AtomicUsize>>,
    /// Hand-over to the next connection ([`SessionCarry`]); `None` only in unit tests.
    pub session_carry: Option<SessionCarry>,
    /// Stops the paired read task; cancelled by graceful shutdown after the outbound drain.
    pub read_stop: StopSignal,
    /// Outbound Topic Aliases to use on this connection (already capped by the broker).
    pub outbound_topic_aliases: u16,
    /// CONNACK Subscription Identifiers Available.
    pub subscription_identifiers_available: bool,
    /// CONNACK Wildcard and Shared Subscription Available.
    pub filter_support: crate::connection::subscriptions::FilterSupport,
    /// Set when bytes leave the socket under TLS or WebSocket; `None` on plain TCP.
    pub socket_written: Option<Arc<AtomicBool>>,
    /// Counters behind [`crate::MqttClient::stats`].
    pub stats: crate::stats::Stats,
    /// [`crate::ConnectOptions::ack_timeout`]: a retried restore SUBSCRIBE unanswered for
    /// this long ends the connection.
    pub ack_timeout: Duration,
    /// [`crate::ConnectOptions::ack_stall_timeout`], at least `ack_timeout`; `None`: off.
    pub ack_stall_timeout: Option<Duration>,
    /// The session outlives this connection (Clean Start 0, and the Session Expiry Interval in
    /// force is above 0): unacknowledged QoS 1 publishes are session state, kept for a resend.
    pub resumable: bool,
    /// With a Will configured: set when the last client handle was dropped, so the DISCONNECT
    /// asks the broker to publish the Will (0x04).
    pub will_on_drop: Option<Arc<AtomicBool>>,
    /// Fired once every remembered subscription was answered by this connection's broker; the
    /// driver reports `Connected` then. `None` when it did not wait.
    pub restore_ready: Option<oneshot::Sender<()>>,
    /// When the handshake last wrote to the broker: the first PINGREQ is due one Keep Alive
    /// after it. `None`: from the start of this task.
    pub keep_alive_from: Option<tokio::time::Instant>,
}

/// What the write task works with for one connection and never changes.
struct Links<W> {
    shared: SharedWriter<W>,
    registry: Arc<RwLock<SubscriptionRegistry>>,
    cancel: StopSignal,
    shutdown_notify: StopSignal,
    graceful_disconnect_timeout: Duration,
    keep_alive: Duration,
    handoff_stalled: Arc<crate::connection::read::HandoffStall>,
    inbound_activity: Arc<AtomicBool>,
    inbound_publish_ack_counter: Option<Arc<AtomicUsize>>,
    read_stop: StopSignal,
    generation: Generation,
    publish_limits: BrokerPublishLimits,
    subscription_identifiers_available: bool,
    filter_support: crate::connection::subscriptions::FilterSupport,
    socket_written: Option<Arc<AtomicBool>>,
    /// Counts flushes that found the socket full and then got bytes out (see [`FlushAbort`]).
    blocked_progress: AtomicU32,
    will_on_drop: Option<Arc<AtomicBool>>,
}

impl<W> Links<W> {
    fn stopping(&self) -> bool {
        self.shutdown_notify.is_cancelled() || self.cancel.is_cancelled()
    }
}

/// What the write task keeps for one connection and changes as it goes; one method per event of
/// [`run`]'s loop.
struct WriteTask<'l, W> {
    links: &'l Links<W>,
    flush_abort: FlushAbort<'l>,
    control_rx: ControlReceiver,
    waiters: SubUnsubWaiters,
    publish_waiters: PublishWaiters,
    inflight: InflightPots,
    restore: restore::Restore,
    ack_watch: Option<ack_watch::AckWatch>,
    /// The ack watchdog put its last look off for an answer queued in the control channel.
    ack_look_put_off: bool,
    awaiting_pingresp: bool,
    /// What the PINGRESP watchdog saw of the client's own hold-ups at its last look.
    ping_hold_up: ack_watch::HoldUp,
    caller_turn: commands::CallerTurn,
}

/// How a step of the write loop leaves it.
enum Exit {
    /// Through [`finish_hot_path_write_outcome`], with the writer still held: a write that
    /// failed, or a shutdown that won a flush.
    Hot(WriteOutcome),
    /// Waiters already failed: the task returns this as it is.
    Done(WriteOutcome),
}

impl From<WriteOutcome> for Exit {
    fn from(outcome: WriteOutcome) -> Self {
        Self::Hot(outcome)
    }
}

impl<'l, W> WriteTask<'l, W>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    /// Fails the waiters for `outcome` and returns it.
    fn finish(&mut self, outcome: WriteOutcome) -> WriteOutcome {
        finish_write_outcome(
            &mut self.waiters,
            &mut self.publish_waiters,
            &mut self.inflight,
            outcome,
        )
    }

    /// [`Exit::Done`] for `outcome`, the queued acknowledgements applied first (best effort).
    fn finish_after_queued_acks(&mut self, outcome: WriteOutcome) -> Exit {
        let _ = self.apply_queued_acks();
        Exit::Done(self.finish(outcome))
    }

    fn apply_queued_acks(&mut self) -> Result<Option<DisconnectReason>, WriteOutcome> {
        apply_queued_acks(
            &mut self.control_rx,
            &mut self.waiters,
            &mut self.publish_waiters,
            &mut self.inflight,
            &self.links.registry,
            self.links.generation,
        )
    }

    /// The restore, and what it works with.
    fn restore_io<'a>(
        &'a mut self,
        framed: &'a mut FramedWrite<W, V5Codec>,
    ) -> (&'a mut restore::Restore, restore::RestoreIo<'a, W>) {
        let io = restore::RestoreIo {
            framed,
            inflight: &mut self.inflight,
            waiters: &mut self.waiters,
            registry: &self.links.registry,
            flush_abort: self.flush_abort,
            handoff: &self.links.handoff_stalled,
            blocked_progress: &self.links.blocked_progress,
        };
        (&mut self.restore, io)
    }

    /// Publishes parked behind the broker's Receive Maximum go out as a PUBACK frees slots.
    async fn send_window(&mut self, framed: &mut FramedWrite<W, V5Codec>) -> Result<(), Exit> {
        send_parked_publishes(framed, &mut self.inflight, &mut self.publish_waiters, self.flush_abort).await?;
        flush_writes(framed, self.flush_abort).await?;
        Ok(())
    }

    /// The broker's answer to a subscribe or unsubscribe changed what the restore waits for.
    async fn on_restore_change(&mut self, framed: &mut FramedWrite<W, V5Codec>) -> Result<(), Exit> {
        let (restore, io) = self.restore_io(framed);
        restore.on_change(io).await?;
        Ok(())
    }

    async fn on_restore_wake(&mut self, framed: &mut FramedWrite<W, V5Codec>) -> Result<(), Exit> {
        if self.links.stopping() {
            return Ok(());
        }
        let (restore, io) = self.restore_io(framed);
        restore.on_wake(io).await?;
        Ok(())
    }

    /// Peer close or supervisor cancel: outstanding waiters must not hang on the lost
    /// connection. Acknowledgements the read task got before the end still complete their
    /// requests: a resumed session would resend an acknowledged publish, and a granted
    /// subscription would be missing from the registry.
    async fn on_cancel(&mut self, framed: &mut FramedWrite<W, V5Codec>) -> WriteOutcome {
        let pending_disconnect = match self.apply_queued_acks() {
            Ok(reason) => reason,
            Err(outcome) => return self.finish(outcome),
        };
        // The read task ended on a packet it could not accept and queued a DISCONNECT reason;
        // the cancel can win the race against that message.
        if let Some(reason) = pending_disconnect {
            send_disconnect_best_effort(framed, reason).await;
        }
        self.links.shared.pending_acks().close();
        self.finish(WriteOutcome::Cancelled)
    }

    /// Whether the broker answered since the last PINGREQ; ends the connection if not.
    fn check_pingresp(&mut self) -> Result<(), WriteOutcome> {
        // Any inbound since the last tick proves broker liveness (not only PINGRESP).
        // AcqRel pairs with read-task Release stores — do not weaken to Relaxed
        // (delayed visibility can false-trigger PINGRESP timeout during handoff stall).
        if self.links.inbound_activity.swap(false, Ordering::AcqRel) {
            self.awaiting_pingresp = false;
        }
        // So does a client that was the bottleneck since the last tick (a full handoff, a busy
        // read task, a full socket that drained): the PINGRESP may sit unread behind it.
        if self
            .ping_hold_up
            .since_last_look(&self.links.handoff_stalled, &self.links.blocked_progress)
        {
            self.awaiting_pingresp = false;
        }
        // MQTT §3.1.2.10 SHOULD: no broker traffic within ~keep_alive after PINGREQ → close.
        if self.awaiting_pingresp {
            return Err(WriteOutcome::Transport(TransportError::Unresponsive {
                awaited: crate::error::Awaited::PingResp,
                after: self.links.keep_alive,
            }));
        }
        Ok(())
    }

    async fn on_ping_tick(&mut self, framed: &mut FramedWrite<W, V5Codec>) -> Result<(), Exit> {
        if let Err(outcome) = self.check_pingresp() {
            return Err(self.finish_after_queued_acks(outcome));
        }
        send_packet(framed, Packet::PingRequest, self.flush_abort).await?;
        self.publish_waiters.stats.ping_sent();
        self.awaiting_pingresp = true;
        release_idle_write_buffer(framed.write_buffer_mut());
        Ok(())
    }

    /// Takes the control messages that are already queued too, and flushes: see
    /// [`coalesce_ready_control_and_flush`]. `fed` PUBACKs already count toward its budget.
    async fn coalesce_control(
        &mut self,
        framed: &mut FramedWrite<W, V5Codec>,
        command_rx: &CommandReceiver,
        fed: usize,
    ) -> Result<(), WriteOutcome> {
        coalesce_ready_control_and_flush(
            &mut ControlCoalesceCtx {
                framed,
                control_rx: &mut self.control_rx,
                command_rx,
                waiters: &mut self.waiters,
                publish_waiters: &mut self.publish_waiters,
                inflight: &mut self.inflight,
                subscription_registry: &self.links.registry,
                generation: self.links.generation,
                inbound_publish_ack_counter: self.links.inbound_publish_ack_counter.as_ref(),
                pending_acks: self.links.shared.pending_acks(),
                flush_abort: self.flush_abort,
            },
            fed,
        )
        .await
    }

    /// The read task found a protocol error and asks for a DISCONNECT with `reason`, which is
    /// terminal ([MQTT-3.14.4-1], [MQTT-3.14.4-2]): nothing may follow it, also not the PUBACKs the read task
    /// writes once the writer is released, nor a drain after a `shutdown()` that cuts its flush
    /// short (see `graceful_disconnect`). A failed send leaves through the hot exit, with the
    /// writer.
    async fn on_protocol_disconnect(
        &mut self,
        mut framed: tokio::sync::MutexGuard<'l, FramedWrite<W, V5Codec>>,
        reason: DisconnectReason,
    ) -> Result<WriteOutcome, (tokio::sync::MutexGuard<'l, FramedWrite<W, V5Codec>>, WriteOutcome)> {
        let pending_acks = self.links.shared.pending_acks();
        if let Err(outcome) = io::send_protocol_disconnect(&mut framed, reason, self.flush_abort, pending_acks).await {
            return Err((framed, outcome));
        }
        fail_waiters_for_outcome(
            &mut self.waiters,
            &mut self.publish_waiters,
            &mut self.inflight,
            &WriteOutcome::Cancelled,
        );
        // Close the Network Connection immediately ([MQTT-3.14.4-2]) before waiting for the
        // supervisor's cancel (so the read task's typed ProtocolError still wins). Bounded: a TLS
        // or WebSocket close waits for a peer that may have stopped reading, and the supervisor
        // and `shutdown()` wait for this task.
        let _ = tokio::time::timeout(io::PENDING_DISCONNECT_BUDGET, framed.close()).await;
        drop(framed);
        self.links.cancel.cancelled().await;
        Ok(WriteOutcome::Cancelled)
    }

    /// A control message from the read task or the client, but a protocol DISCONNECT
    /// ([`Self::on_protocol_disconnect`]).
    async fn on_control(
        &mut self,
        framed: &mut FramedWrite<W, V5Codec>,
        command_rx: &CommandReceiver,
        control: ControlMessage,
    ) -> Result<(), Exit> {
        let generation = self.links.generation;
        match control {
            #[cfg(test)]
            ControlMessage::StubExitWrite => return Err(Exit::Done(WriteOutcome::StubExit)),
            #[cfg(test)]
            ControlMessage::PingReq => {
                if self.links.stopping() {
                    return Ok(());
                }
                if let Err(outcome) = self.check_pingresp() {
                    return Err(Exit::Done(self.finish(outcome)));
                }
                send_packet(framed, Packet::PingRequest, self.flush_abort).await?;
                self.awaiting_pingresp = true;
            }
            #[cfg(test)]
            ControlMessage::Disconnect => {
                // DISCONNECT is terminal ([MQTT-3.14.4-1], [MQTT-3.14.4-2]) — do not process further control.
                send_packet(
                    framed,
                    Packet::Disconnect(crate::codec::Disconnect::default()),
                    self.flush_abort,
                )
                .await?;
                return Err(Exit::Done(self.finish(WriteOutcome::Shutdown)));
            }
            ControlMessage::ProtocolDisconnect(_) => unreachable!("handled by the loop"),
            ControlMessage::SubscribeAck {
                ack,
                generation: ack_generation,
            } => complete_subscribe_ack(
                &mut self.waiters,
                &mut self.inflight,
                &self.links.registry,
                generation,
                ack_generation,
                ack,
            )?,
            ControlMessage::UnsubscribeAck {
                ack,
                generation: ack_generation,
            } => complete_unsubscribe_ack(
                &mut self.waiters,
                &mut self.inflight,
                &self.links.registry,
                generation,
                ack_generation,
                ack,
            )?,
            ControlMessage::PublishAck {
                ack,
                generation: ack_generation,
            } => {
                complete_publish_ack(
                    &mut self.publish_waiters,
                    &mut self.inflight,
                    generation,
                    ack_generation,
                    ack,
                );
                // Take the control messages that are already queued too, PUBACKs from
                // concurrent publishers above all: one turn of this loop each cost a writer
                // lock, a token poll and the timers per PUBACK. With publishes parked behind the
                // broker's Receive Maximum, the slots they free also go out in one write instead
                // of one each.
                self.coalesce_control(framed, command_rx, 0).await?;
            }
            ControlMessage::PublishAcks {
                acks,
                generation: ack_generation,
            } => {
                for ack in acks {
                    complete_publish_ack(
                        &mut self.publish_waiters,
                        &mut self.inflight,
                        generation,
                        ack_generation,
                        ack,
                    );
                }
                self.coalesce_control(framed, command_rx, 0).await?;
            }
            message @ (ControlMessage::AcksPending | ControlMessage::FlushWrites) => {
                // FlushWrites: PUBACKs the read task fed into the buffer wait for a flush.
                let mut fed = 0;
                if matches!(message, ControlMessage::AcksPending) {
                    let pending_acks = self.links.shared.pending_acks();
                    match pending_acks.feed(framed, self.links.inbound_publish_ack_counter.as_ref()) {
                        Ok(count) => fed = count,
                        Err(outcome) => return Err(Exit::Done(self.finish(outcome))),
                    }
                }
                // The queued PUBACKs just fed count toward the coalesce budget.
                self.coalesce_control(framed, command_rx, fed).await?;
            }
            ControlMessage::Auth(auth) => io::send_auth(framed, *auth, self.flush_abort).await?,
            #[cfg(test)]
            ControlMessage::StubExitRead => {}
        }
        Ok(())
    }

    /// The ack watchdog's look: ends the connection when the broker left a request unanswered
    /// for too long, with the waiters failed. Rearms `ack_look`, or disarms it when nothing is
    /// outstanding.
    fn on_ack_look(&mut self, ack_look: Pin<&mut tokio::time::Sleep>, armed: &mut bool) -> Option<WriteOutcome> {
        let mut ack_look = ack_look;
        let watch = self.ack_watch.as_mut()?;
        if self.publish_waiters.by_id.is_empty() && self.waiters.is_empty() {
            *armed = false;
            self.ack_look_put_off = false;
            return None;
        }
        // The select polled the control channel just before this look: an answer queued since
        // may be the one awaited. Look once it is applied, without counting this look; once in a
        // row, so that a busy control channel cannot keep the watchdog from looking.
        if !self.control_rx.is_empty() && !self.ack_look_put_off {
            self.ack_look_put_off = true;
            ack_look.reset(tokio::time::Instant::now());
            return None;
        }
        self.ack_look_put_off = false;
        ack_look.as_mut().reset(crate::util::deadline_after(watch.interval()));
        let held_up = watch.client_held_up(&self.links.handoff_stalled, &self.links.blocked_progress);
        let head = self.publish_waiters.by_id.values().map(|publish| publish.seq).min();
        let awaited = watch.look(held_up, head, self.waiters.watched())?;
        let after = watch.limit();
        if self.links.stopping() {
            return None;
        }
        tracing::warn!(%awaited, ?after, "broker unresponsive: ending the connection");
        let _ = self.apply_queued_acks();
        Some(self.finish(WriteOutcome::Transport(TransportError::Unresponsive { awaited, after })))
    }

    async fn on_command(
        &mut self,
        framed: &mut FramedWrite<W, V5Codec>,
        command_rx: &mut CommandReceiver,
        command: Option<crate::connection::channels::ClientCommand>,
    ) -> Result<(), Exit> {
        let Some(command) = command else {
            return Err(Exit::Done(self.finish(WriteOutcome::CommandChannelClosed)));
        };
        let dispatched = dispatch_client_command(
            command,
            &mut CommandDispatchCtx {
                framed,
                command_rx,
                waiters: &mut self.waiters,
                publish_waiters: &mut self.publish_waiters,
                inflight: &mut self.inflight,
                publish_limits: self.links.publish_limits,
                flush_abort: self.flush_abort,
                subscription_identifiers_available: self.links.subscription_identifiers_available,
                filter_support: self.links.filter_support,
                caller_turn: &mut self.caller_turn,
            },
            true, // primary recv path coalesces ready PUBLISHes
        )
        .await?;
        match dispatched {
            CommandDispatch::Continue => Ok(()),
            #[cfg(test)]
            CommandDispatch::GracefulShutdown => Err(Exit::Hot(WriteOutcome::Shutdown)),
        }
    }

    /// Ends the task for a hot exit: see [`finish_hot_path_write_outcome`].
    async fn finish_hot(
        &mut self,
        framed: &mut FramedWrite<W, V5Codec>,
        command_rx: &mut CommandReceiver,
        read_done: oneshot::Receiver<()>,
        outcome: WriteOutcome,
        ping: Option<tokio::time::Interval>,
    ) -> WriteOutcome {
        let links = self.links;
        finish_hot_path_write_outcome(
            framed,
            GracefulDisconnectCtx {
                control_rx: &mut self.control_rx,
                waiters: &mut self.waiters,
                publish_waiters: &mut self.publish_waiters,
                inflight: &mut self.inflight,
                flush_budget: links.graceful_disconnect_timeout,
                ping,
                command_rx,
                publish_limits: links.publish_limits,
                subscription_registry: &links.registry,
                generation: links.generation,
                read_stop: &links.read_stop,
                pending_acks: links.shared.pending_acks(),
                will_on_drop: links.will_on_drop.as_deref(),
            },
            read_done,
            outcome,
        )
        .await
    }
}

/// Runs the write task until cancelled, shut down, or signalled to exit.
///
/// Control messages are prioritized over application commands.
/// Biased `select!` order: `shutdown_notify` and session `cancel` before the keep-alive
/// tick so graceful DISCONNECT / cancel are not displaced by a PINGRESP watchdog kill.
/// Encode + flush use the write half's dedicated [`crate::codec::V5Codec`].
///
/// `read_done` completes when the paired read task exits; graceful shutdown drains inbound
/// PUBACKs until then, then sends DISCONNECT.
///
/// `command_rx` is the client's command channel, which outlives the session: commands still in
/// it when the connection is lost go out on the next one.
pub(crate) async fn run<W>(
    control_rx: ControlReceiver,
    command_rx: &mut CommandReceiver,
    #[cfg(test)] mut stub_exit_rx: mpsc::Receiver<()>,
    shared: SharedWriter<W>,
    session: WriteSession,
    inflight: InflightPots,
    read_done: oneshot::Receiver<()>,
) -> WriteOutcome
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let links = Links {
        shared,
        registry: session.subscription_registry,
        cancel: session.cancel,
        shutdown_notify: session.shutdown_notify,
        graceful_disconnect_timeout: session.graceful_disconnect_timeout,
        keep_alive: session.keep_alive,
        handoff_stalled: session.handoff_stalled,
        inbound_activity: session.inbound_activity,
        inbound_publish_ack_counter: session.bench_inbound_publish_ack_counter,
        read_stop: session.read_stop,
        generation: session.generation,
        publish_limits: BrokerPublishLimits {
            max_qos: session.max_qos,
            retain_available: session.retain_available,
        },
        subscription_identifiers_available: session.subscription_identifiers_available,
        filter_support: session.filter_support,
        socket_written: session.socket_written,
        blocked_progress: AtomicU32::new(0),
        will_on_drop: session.will_on_drop,
    };
    let mut publish_waiters = PublishWaiters::with_carry(session.session_carry, session.resumable);
    publish_waiters.aliases = crate::connection::topic_alias::OutboundTopicAliases::new(session.outbound_topic_aliases);
    publish_waiters.stats = session.stats;
    let ack_watch = ack_watch::AckWatch::new(session.ack_stall_timeout);
    // Hot-path flushes race both tokens so stuck poll_write cannot block cancel/shutdown, and
    // give up after 1.5 x Keep Alive, the span after which a broker gives up on a silent
    // client (§3.1.2.10).
    let flush_abort = FlushAbort::Hot {
        cancel: &links.cancel,
        shutdown_notify: &links.shutdown_notify,
        // Without Keep Alive the ack watchdog's timeout bounds a write nobody reads.
        stall_limit: if links.keep_alive.is_zero() {
            ack_watch.as_ref().map(ack_watch::AckWatch::limit)
        } else {
            Some(links.keep_alive * 3 / 2)
        },
        socket_written: links.socket_written.as_deref(),
        blocked_progress: &links.blocked_progress,
    };
    let mut task = WriteTask {
        links: &links,
        flush_abort,
        control_rx,
        waiters: SubUnsubWaiters::new(),
        publish_waiters,
        inflight,
        restore: restore::Restore::new(
            session.restore_ready,
            session.ack_timeout,
            links.filter_support,
            links.subscription_identifiers_available,
        ),
        ack_watch,
        ack_look_put_off: false,
        awaiting_pingresp: false,
        ping_hold_up: ack_watch::HoldUp::default(),
        caller_turn: commands::CallerTurn::new(),
    };
    let mut ping_timer = keep_alive_ping_timer(links.keep_alive, session.keep_alive_from);

    // One step of the loop: on its way out, a hot exit keeps the writer for the DISCONNECT.
    macro_rules! step {
        ($exit:lifetime, $framed:ident, $step:expr) => {
            match $step {
                Ok(()) => {}
                Err(Exit::Hot(outcome)) => break $exit($framed, outcome),
                Err(Exit::Done(outcome)) => return outcome,
            }
        };
    }

    // Each step below takes the writer only while it writes, so that the read task can write
    // PUBACKs itself while this task waits (see `read::AcksOut`).
    let (mut framed, outcome) = 'exit: {
        let mut framed = lock_writer(&links.shared).await;
        // What the previous connection still owed: unacknowledged QoS-1 PUBLISHes first (resumed
        // session; original ids, DUP set, [MQTT-4.4.0-1]), then publishes it never sent.
        if let Err(outcome) = resend_carried(
            &mut framed,
            &mut task.inflight,
            &mut task.publish_waiters,
            links.publish_limits,
            flush_abort,
        )
        .await
        {
            break 'exit (framed, outcome);
        }

        drop(framed);

        // Created once, not per iteration.
        let shutdown_wait = links.shutdown_notify.cancelled();
        let cancel_wait = links.cancel.cancelled();
        // The ack watchdog's timer, created once and reset only when it is armed or looks, so a
        // publish costs it nothing (see `ack_watch`).
        let ack_look = tokio::time::sleep(Duration::ZERO);
        // The closed gate's recheck timer, likewise created once: a `sleep` in the select would
        // build one on every turn.
        let gate_recheck = tokio::time::sleep(Duration::ZERO);
        tokio::pin!(shutdown_wait, cancel_wait, ack_look, gate_recheck);
        let mut ack_look_armed = false;
        let mut gate_recheck_armed = false;

        loop {
            // A PUBACK handled in the previous iteration may have freed window slots.
            if task.publish_waiters.waiting_for_window() > 0 && task.inflight.has_publish_capacity() {
                let mut framed = lock_writer(&links.shared).await;
                step!('exit, framed, task.send_window(&mut framed).await);
            }

            // Whichever path took a request out of the waiters, the restore looks again: what it
            // held back may go now, and a refusal arms its retry.
            if task.waiters.take_changed() && !links.stopping() {
                let mut framed = lock_writer(&links.shared).await;
                step!('exit, framed, task.on_restore_change(&mut framed).await);
            }

            task.publish_waiters.stats.outbound_window(
                task.publish_waiters.by_id.len(),
                task.publish_waiters.waiting_for_window(),
            );

            // Do not put `#[cfg(test)]` on a `tokio::select!` arm — the macro rejects it.
            #[cfg(test)]
            let stub_exit = stub_exit_rx.recv();
            #[cfg(not(test))]
            let stub_exit = std::future::pending::<Option<()>>();
            let restore_wake = task.restore.wake_at();
            // Callers of parked publishes can give up after the gate below closed, and nothing else
            // may wake this loop (a broker withholding PUBACKs, Keep Alive off): look again now and
            // then, so the gate opens once the parked queue holds only publishes nobody waits for.
            let gate_closed = task.publish_waiters.parked_full();
            if !gate_closed {
                gate_recheck_armed = false;
            } else if !gate_recheck_armed {
                gate_recheck.as_mut().reset(crate::util::deadline_after(GATE_RECHECK));
                gate_recheck_armed = true;
            }
            if !ack_look_armed
                && let Some(watch) = &task.ack_watch
                && !(task.publish_waiters.by_id.is_empty() && task.waiters.is_empty())
            {
                ack_look.as_mut().reset(crate::util::deadline_after(watch.interval()));
                ack_look_armed = true;
            }

            tokio::select! {
                biased;
                // App shutdown / session cancel before ping so the watchdog cannot turn a graceful
                // teardown into `PINGRESP timed out` while read has already stopped marking activity.
                () = &mut shutdown_wait => {
                    let framed = lock_writer(&links.shared).await;
                    break 'exit (framed, WriteOutcome::Shutdown);
                }
                () = &mut cancel_wait => {
                    let mut framed = lock_writer(&links.shared).await;
                    return task.on_cancel(&mut framed).await;
                }
                _ = async {
                    match ping_timer.as_mut() {
                        Some(timer) => timer.tick().await,
                        None => std::future::pending().await,
                    }
                } => {
                    let mut framed = lock_writer(&links.shared).await;
                    if links.stopping() {
                        // The drain pings from here on: it must not wait a whole interval for
                        // the tick this one used up.
                        if let Some(timer) = ping_timer.as_mut() {
                            timer.reset_immediately();
                        }
                    } else {
                        step!('exit, framed, task.on_ping_tick(&mut framed).await);
                    }
                }
                control = task.control_rx.recv() => {
                    let mut framed = lock_writer(&links.shared).await;
                    match control {
                        Some(ControlMessage::ProtocolDisconnect(reason)) => {
                            match task.on_protocol_disconnect(framed, reason).await {
                                Ok(outcome) => return outcome,
                                Err((framed, outcome)) => break 'exit (framed, outcome),
                            }
                        }
                        Some(control) => step!('exit, framed, task.on_control(&mut framed, command_rx, control).await),
                        None => return task.finish(WriteOutcome::ControlChannelClosed),
                    }
                }
                () = async {
                    match restore_wake {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => {
                    let mut framed = lock_writer(&links.shared).await;
                    step!('exit, framed, task.on_restore_wake(&mut framed).await);
                }
                // After the control arm: acknowledgements already queued are applied first.
                () = &mut ack_look, if ack_look_armed => {
                    if let Some(outcome) = task.on_ack_look(ack_look.as_mut(), &mut ack_look_armed) {
                        return outcome;
                    }
                }
                exit = stub_exit => {
                    let _ = exit;
                    #[cfg(test)]
                    return task.finish(WriteOutcome::StubExit);
                    #[cfg(not(test))]
                    unreachable!("stub_exit is pending in release builds");
                }
                () = &mut gate_recheck, if gate_closed => gate_recheck_armed = false,
                // Full parked queue: leave commands in the bounded channel (backpressure).
                command = command_rx.recv(), if !gate_closed => {
                    let mut framed = lock_writer(&links.shared).await;
                    step!('exit, framed, task.on_command(&mut framed, command_rx, command).await);
                }
            }
        }
    };
    task.finish_hot(&mut framed, command_rx, read_done, outcome, ping_timer)
        .await
}

/// Fail waiters for `outcome` and return it (exit helper for the write loop).
fn finish_write_outcome(
    waiters: &mut SubUnsubWaiters,
    publish_waiters: &mut PublishWaiters,
    inflight: &mut InflightPots,
    outcome: WriteOutcome,
) -> WriteOutcome {
    fail_waiters_for_outcome(waiters, publish_waiters, inflight, &outcome);
    outcome
}

/// Hot-path flush/send abort: `Shutdown` means `shutdown_notify` won — enter graceful
/// DISCONNECT (same as the top-level notify arm). `Cancelled` and other outcomes finish
/// waiters and exit without DISCONNECT.
async fn finish_hot_path_write_outcome<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    graceful: GracefulDisconnectCtx<'_>,
    read_done: oneshot::Receiver<()>,
    outcome: WriteOutcome,
) -> WriteOutcome
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    match outcome {
        WriteOutcome::Shutdown => graceful_disconnect(framed, graceful, read_done).await,
        WriteOutcome::BrokerViolation(error) => {
            send_disconnect_best_effort(framed, DisconnectReason::ProtocolError).await;
            graceful.pending_acks.close();
            finish_write_outcome(
                graceful.waiters,
                graceful.publish_waiters,
                graceful.inflight,
                WriteOutcome::Protocol(error),
            )
        }
        other => {
            // The connection is gone (a write failed, the session was cancelled mid-flush):
            // acknowledgements the read task already queued still complete their requests.
            if matches!(other, WriteOutcome::Transport(_) | WriteOutcome::Cancelled) {
                let _ = apply_queued_acks(
                    graceful.control_rx,
                    graceful.waiters,
                    graceful.publish_waiters,
                    graceful.inflight,
                    graceful.subscription_registry,
                    graceful.generation,
                );
            }
            finish_write_outcome(graceful.waiters, graceful.publish_waiters, graceful.inflight, other)
        }
    }
}

/// Test-only synchronization gate for verifying that pending inbound PUBACKs flush before DISCONNECT.
#[cfg(test)]
pub(crate) mod shutdown_test_hook {
    use std::cell::RefCell;
    use std::sync::Arc;

    use tokio::sync::Notify;

    /// Pause points around the write-task Shutdown arm.
    #[derive(Debug, Default)]
    pub(crate) struct Gate {
        /// Signalled when the write task enters `ClientCommand::Shutdown`.
        pub entered: Notify,
        /// Test notifies this after queuing a late `AckInboundPublish`.
        pub release: Notify,
    }

    // Per thread: a test on a current-thread runtime runs its write task on its own thread, and
    // a gate shared by the whole binary could be taken by the shutdown of a test running beside
    // it, which then waits for a release meant for another.
    thread_local! {
        static INSTALLED: RefCell<Option<Arc<Gate>>> = const { RefCell::new(None) };
    }

    /// Installs a gate for the next Shutdown handled by a write task on this thread.
    pub(crate) fn install(gate: Arc<Gate>) {
        INSTALLED.with_borrow_mut(|installed| *installed = Some(gate));
    }

    /// Takes the gate installed on this thread (if any) when Shutdown is entered.
    pub(super) fn take() -> Option<Arc<Gate>> {
        INSTALLED.with_borrow_mut(Option::take)
    }
}
