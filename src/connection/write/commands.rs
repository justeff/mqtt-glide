//! Application command dispatch: publish / subscribe / unsubscribe.

use bytestring::ByteString;
use futures_util::SinkExt;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;
use tokio_util::codec::FramedWrite;

use crate::ack::PublishResponse;
use crate::codec::{
    EncodeError, Packet, PublishDelivery, PublishMessage, QoS, Subscribe, SubscriptionOptions, Unsubscribe, V5Codec,
    topic_filter_bytes_invalid,
};
use crate::connection::io_batch::MAX_IO_BATCH;
use crate::connection::packet_id::InflightPots;
use crate::connection::subscriptions::FilterSupport;
use crate::connection::{
    ClientCommand, CommandReceiver, PublishReply, SubscribeReply, UnsubscribeReply,
    validate_publish_against_broker_limits,
};
use crate::error::ClientError;
use crate::util::{is_shared_subscription_filter, validate_share_name};

use super::acks::app_error_from_write_outcome;
use super::io::{FlushAbort, feed_publish, flush_if_buffer_large, flush_writes, map_encode_error};
use super::{
    BrokerPublishLimits, CarriedPublish, MAX_READY_DRAIN, PUBLISHES_PER_SOFT_FLUSH, PendingOutboundPublish,
    PendingSubscribe, PendingUnsubscribe, PublishWaiters, SubUnsubWaiters, WRITE_BUFFER_HARD_FLUSH_BYTES,
    WRITE_BUFFER_SOFT_FLUSH_BYTES, WriteOutcome,
};

/// Whether the write task gives the callers a send woke a turn before it writes.
///
/// A send wakes the write task, and on one worker the multi-thread runtime runs the task it
/// woke last first: without a turn for the other woken callers, each publish would go out in a
/// write of its own. With one worker the turn is always taken. With more, the callers often run
/// on another worker, and when the broker answers each publish on its own, every freed slot
/// brings one publish and the turn finds nothing but costs a pass through the scheduler: after
/// such a turn the next [`Self::SKIP_AFTER_EMPTY`] drains that run the channel empty write
/// without one.
#[derive(Debug)]
pub(super) struct CallerTurn {
    single_worker: bool,
    skip: u32,
}

impl CallerTurn {
    /// Drains without a turn after one that brought nothing. Measured on two workers: 8 kept
    /// most of the scheduler cost against a broker answering each publish alone, 512 left 5%.
    const SKIP_AFTER_EMPTY: u32 = 512;

    /// For the runtime this task runs on; outside one, as for one worker.
    pub(super) fn new() -> Self {
        Self::for_workers(tokio::runtime::Handle::try_current().map_or(1, |handle| handle.metrics().num_workers()))
    }

    fn for_workers(workers: usize) -> Self {
        Self {
            single_worker: workers <= 1,
            skip: 0,
        }
    }

    /// Whether to give the callers a turn now.
    fn take(&mut self) -> bool {
        if self.single_worker || self.skip == 0 {
            return true;
        }
        self.skip -= 1;
        false
    }

    /// After a turn: whether it brought commands.
    fn taken(&mut self, brought: bool) {
        if !self.single_worker && !brought {
            self.skip = Self::SKIP_AFTER_EMPTY;
        }
    }
}

/// Mutable state needed to dispatch one [`ClientCommand`].
pub(super) struct CommandDispatchCtx<'a, W>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    pub(super) framed: &'a mut FramedWrite<W, V5Codec>,
    pub(super) command_rx: &'a mut CommandReceiver,
    pub(super) waiters: &'a mut SubUnsubWaiters,
    pub(super) publish_waiters: &'a mut PublishWaiters,
    pub(super) inflight: &'a mut InflightPots,
    pub(super) publish_limits: BrokerPublishLimits,
    pub(super) flush_abort: FlushAbort<'a>,
    /// CONNACK Subscription Identifiers Available.
    pub(super) subscription_identifiers_available: bool,
    /// CONNACK Wildcard and Shared Subscription Available.
    pub(super) filter_support: FilterSupport,
    pub(super) caller_turn: &'a mut CallerTurn,
}

/// Dispatches one application command.
///
/// A leading [`ClientCommand::Publish`] drains further ready PUBLISHes into the same TCP write;
/// the command that ended the drain is dispatched after the flush.
pub(super) async fn dispatch_client_command<W>(
    cmd: ClientCommand,
    ctx: &mut CommandDispatchCtx<'_, W>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let cmd = if let ClientCommand::Publish {
        message,
        qos,
        retain,
        reply,
    } = cmd
    {
        handle_publish(
            ctx.framed,
            ctx.inflight,
            ctx.publish_waiters,
            PendingOutboundPublish {
                message,
                qos,
                retain,
                reply,
            },
            ctx.publish_limits,
        )?;
        // Coalesce further ready PUBLISHes into the same TCP write.
        let deferred = drain_ready_publishes(ctx, 1).await?;
        if let Err(outcome) = flush_writes(ctx.framed, ctx.flush_abort).await {
            if let Some(cmd) = deferred {
                fail_unsent(cmd, &outcome);
            }
            return Err(outcome);
        }
        match deferred {
            Some(deferred_cmd) => deferred_cmd,
            None => return Ok(()),
        }
    } else {
        cmd
    };

    dispatch_deferred_or_direct_command(cmd, ctx).await
}

/// Answers a command taken from the channel that the connection broke before it was sent:
/// dropped, its caller would read the driver as gone.
fn fail_unsent(cmd: ClientCommand, outcome: &WriteOutcome) {
    // Never sent: a shutdown fails it like the queued commands behind it.
    let error = match outcome {
        WriteOutcome::Shutdown => ClientError::ShuttingDown,
        outcome => app_error_from_write_outcome(outcome),
    };
    match cmd {
        ClientCommand::Subscribe { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        ClientCommand::Unsubscribe { reply, .. } => {
            let _ = reply.send(Err(error));
        }
        // `drain_ready_publishes` takes every publish itself; test-only commands have no caller.
        _ => {}
    }
}

/// Handles a command that is not mid-publish-coalesce (direct recv or deferred after drain).
async fn dispatch_deferred_or_direct_command<W>(
    cmd: ClientCommand,
    ctx: &mut CommandDispatchCtx<'_, W>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    match cmd {
        #[cfg(test)]
        ClientCommand::Shutdown => Err(WriteOutcome::Shutdown),
        #[cfg(test)]
        ClientCommand::Noop => Ok(()),
        ClientCommand::Publish {
            message,
            qos,
            retain,
            reply,
        } => {
            // Invariant: drain_ready_publishes coalesces Publish and never returns it deferred.
            // Handle defensively so the oneshot is not silently dropped.
            handle_publish(
                ctx.framed,
                ctx.inflight,
                ctx.publish_waiters,
                PendingOutboundPublish {
                    message,
                    qos,
                    retain,
                    reply,
                },
                ctx.publish_limits,
            )?;
            Ok(())
        }
        #[cfg(test)]
        // Test-only: no inflight pot alloc — not the production packet-ID ownership model.
        ClientCommand::InsertPublishWaiter { packet_id, reply } => {
            if !reply.is_closed() {
                ctx.publish_waiters.insert(packet_id, reply);
            }
            Ok(())
        }
        #[cfg(test)]
        // Test-only: no inflight pot alloc — not the production packet-ID ownership model.
        ClientCommand::InsertSubscribeWaiter { packet_id, reply } => {
            if !reply.is_closed() {
                ctx.waiters.subscribe.insert(
                    packet_id,
                    // One filter: the tests answer with a single reason code.
                    PendingSubscribe::new(
                        Some(reply),
                        vec![(ByteString::from_static("test/waiter"), SubscriptionOptions::default())],
                        None,
                    ),
                );
            }
            Ok(())
        }
        #[cfg(test)]
        // Test-only: no inflight pot alloc — not the production packet-ID ownership model.
        ClientCommand::InsertUnsubscribeWaiter { packet_id, reply } => {
            if !reply.is_closed() {
                ctx.waiters.unsubscribe.insert(
                    packet_id,
                    PendingUnsubscribe::new(reply, vec![ByteString::from_static("test/waiter")]),
                );
            }
            Ok(())
        }
        ClientCommand::Subscribe { filters, id, reply } => {
            if id.is_some() && !ctx.subscription_identifiers_available {
                let _ = reply.send(Err(ClientError::Invalid(
                    "broker does not support Subscription Identifiers (CONNACK)".into(),
                )));
                return Ok(());
            }
            handle_subscribe(
                ctx.framed,
                ctx.inflight,
                ctx.waiters,
                SubscribeRequest { filters, id, reply },
                ctx.filter_support,
                ctx.flush_abort,
            )
            .await?;
            Ok(())
        }
        ClientCommand::Unsubscribe { filters, reply } => {
            handle_unsubscribe(ctx.framed, ctx.inflight, ctx.waiters, filters, reply, ctx.flush_abort).await?;
            Ok(())
        }
    }
}

/// Drains ready outbound PUBLISH commands up to the adaptive I/O batch.
pub(super) async fn drain_ready_publishes<W>(
    ctx: &mut CommandDispatchCtx<'_, W>,
    mut fed_publishes: usize,
) -> Result<Option<ClientCommand>, WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    // Not sized from Receive Maximum: that is the *inbound* window, which says nothing about how
    // many outbound publishes may share a write. The drain awaits only for the soft flush and
    // the callers' turn, so the cap only bounds how long control and keep-alive wait behind a burst.
    let mut since_flush = 0;
    // One turn for the woken callers per drain, when the channel first runs empty.
    let mut let_callers_in = true;
    for _ in 0..MAX_READY_DRAIN {
        // Full parked queue: leave further commands in the bounded channel.
        if fed_publishes >= MAX_IO_BATCH || ctx.publish_waiters.parked_full() {
            break;
        }
        // The connection may have ended while the drain awaited (a mid-burst flush, the
        // callers' turn): what is still queued goes to the next one instead of this one.
        if ctx.flush_abort.connection_ended() {
            break;
        }
        match ctx.command_rx.try_recv() {
            Ok(ClientCommand::Publish {
                message,
                qos,
                retain,
                reply,
            }) => {
                handle_publish(
                    ctx.framed,
                    ctx.inflight,
                    ctx.publish_waiters,
                    PendingOutboundPublish {
                        message,
                        qos,
                        retain,
                        reply,
                    },
                    ctx.publish_limits,
                )?;
                fed_publishes += 1;
                since_flush += 1;
                // Mid-burst flush: by bytes for small publishes (as for every other frame), but
                // never after fewer than PUBLISHES_PER_SOFT_FLUSH, so large payloads share writes.
                let buffered = ctx.framed.write_buffer().len();
                if (since_flush >= PUBLISHES_PER_SOFT_FLUSH && buffered >= WRITE_BUFFER_SOFT_FLUSH_BYTES)
                    || buffered >= WRITE_BUFFER_HARD_FLUSH_BYTES
                {
                    flush_writes(ctx.framed, ctx.flush_abort).await?;
                    since_flush = 0;
                }
            }
            #[cfg(test)]
            Ok(ClientCommand::Noop) => {}
            #[cfg(test)]
            // Test-only: no inflight pot alloc — not the production packet-ID ownership model.
            Ok(ClientCommand::InsertPublishWaiter { packet_id, reply }) => {
                if !reply.is_closed() {
                    ctx.publish_waiters.insert(packet_id, reply);
                }
            }
            Ok(other) => return Ok(Some(other)),
            Err(mpsc::error::TryRecvError::Empty) if let_callers_in && ctx.caller_turn.take() => {
                let_callers_in = false;
                tokio::task::yield_now().await;
                ctx.caller_turn.taken(!ctx.command_rx.is_empty());
            }
            Err(mpsc::error::TryRecvError::Empty) => break,
            Err(mpsc::error::TryRecvError::Disconnected) => {
                return Err(WriteOutcome::CommandChannelClosed);
            }
        }
    }
    Ok(None)
}

/// Sends one publish, or parks it until the broker's Receive Maximum has room.
///
/// Not `async`: it never waits, and a future would hold the publish in its state, so every
/// message on the hot path would be moved into that state and, on the poll, out of it again.
pub(super) fn handle_publish<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    inflight: &mut InflightPots,
    publish_waiters: &mut PublishWaiters,
    publish: PendingOutboundPublish,
    limits: BrokerPublishLimits,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    if publish.reply.is_closed() {
        return Ok(());
    }
    if publish.qos == QoS::ExactlyOnce {
        publish
            .reply
            .send(Err(ClientError::Invalid("QoS 2 publish is not supported".into())));
        return Ok(());
    }
    if let Err(error) =
        validate_publish_against_broker_limits(publish.qos, publish.retain, limits.max_qos, limits.retain_available)
    {
        publish.reply.send(Err(error));
        return Ok(());
    }

    if publish.qos == QoS::AtMostOnce {
        // The caller gave up meanwhile and was told it was not sent.
        if !publish.reply.claim_write() {
            return Ok(());
        }
        let delivery = PublishDelivery {
            dup: false,
            retain: publish.retain,
            qos: publish.qos,
            packet_id: None,
        };
        if let Err(error) = feed_publish(framed, &mut publish_waiters.aliases, &publish.message, delivery) {
            publish.reply.unclaim_write();
            return finish_publish_encode_error(publish.reply, &publish.message, error);
        }
        publish_waiters.stats.publish_sent(QoS::AtMostOnce);
        publish.reply.send(Ok(PublishResponse::written()));
        return Ok(());
    }

    // QoS 1: wait for a free slot in the broker's Receive Maximum window rather than
    // failing the publish. Queue behind already-parked publishes to keep their order;
    // the write loop sends them as PUBACKs free slots.
    if !inflight.has_publish_capacity() || publish_waiters.waiting_for_window() > 0 {
        publish_waiters.parked.push_back(publish);
        return Ok(());
    }

    encode_qos1_publish(framed, inflight, publish_waiters, publish)
}

/// Feeds parked QoS-1 publishes (FIFO) while the publish window has room, flushing mid-way at
/// [`WRITE_BUFFER_HARD_FLUSH_BYTES`] as a burst of commands does: a large window freed at once
/// would otherwise buffer all of it. Caller flushes the rest.
pub(super) async fn send_parked_publishes<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    inflight: &mut InflightPots,
    publish_waiters: &mut PublishWaiters,
    flush_abort: FlushAbort<'_>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    while inflight.has_publish_capacity() {
        if framed.write_buffer().len() >= WRITE_BUFFER_HARD_FLUSH_BYTES {
            flush_writes(framed, flush_abort).await?;
        }
        if flush_abort.connection_ended() {
            break;
        }
        if let Some(entry) = publish_waiters.resend_parked.pop_front() {
            resend_unacked(framed, inflight, publish_waiters, entry)?;
            continue;
        }
        let Some(publish) = publish_waiters.parked.pop_front() else {
            break;
        };
        // Caller gave up (ack timeout / drop) while parked: never put it on the wire.
        if publish.reply.is_closed() {
            continue;
        }
        encode_qos1_publish(framed, inflight, publish_waiters, publish)?;
    }
    Ok(())
}

/// Allocates a publish packet id, feeds the QoS-1 PUBLISH, and registers its waiter.
fn encode_qos1_publish<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    inflight: &mut InflightPots,
    publish_waiters: &mut PublishWaiters,
    publish: PendingOutboundPublish,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let packet_id = match inflight.alloc_publish() {
        Ok(id) => id,
        Err(error) => {
            publish.reply.send(Err(error));
            return Ok(());
        }
    };
    // The caller gave up meanwhile and was told it was not sent.
    if !publish.reply.claim_write() {
        inflight.release_publish(packet_id);
        return Ok(());
    }
    let delivery = PublishDelivery {
        dup: false,
        retain: publish.retain,
        qos: publish.qos,
        packet_id: Some(packet_id),
    };
    if let Err(error) = feed_publish(framed, &mut publish_waiters.aliases, &publish.message, delivery) {
        inflight.release_publish(packet_id);
        publish.reply.unclaim_write();
        return finish_publish_encode_error(publish.reply, &publish.message, error);
    }
    publish_waiters.stats.publish_sent(QoS::AtLeastOnce);
    publish_waiters.insert_sent(packet_id, publish);
    Ok(())
}

/// Sends what the previous connection still owed, then flushes. Called once at write-task
/// start, before any new command:
///
/// 1. Unacknowledged QoS-1 PUBLISHes of a resumed session: DUP = 1, original ids, original
///    order. Only as many as the new Receive Maximum allows go out ([MQTT-4.9.0-2]); the rest
///    wait for PUBACKs to free slots and go out then, still before anything new.
/// 2. Publishes that were never sent, in their original order, like new ones (closed
///    replies — callers that gave up — are skipped).
pub(super) async fn resend_carried<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    inflight: &mut InflightPots,
    publish_waiters: &mut PublishWaiters,
    limits: BrokerPublishLimits,
    flush_abort: FlushAbort<'_>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let Some(carry) = publish_waiters.carry.clone() else {
        return Ok(());
    };
    let (mut carried, unsent) = carry
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take_all();
    if carried.is_empty() && unsent.is_empty() {
        return Ok(());
    }
    // Resend in the original send order ([MQTT-4.6.0-1]); ids are reused round-robin,
    // so they do not encode it. What does not fit the new Receive Maximum waits for PUBACKs
    // to free slots ([MQTT-4.9.0-2]) and is resent then, still before anything new.
    carried.sort_by_key(|entry| entry.seq);
    // A broker that lowered its Maximum QoS or withdrew Retain since must not get these again
    // ([MQTT-3.2.2-11], [MQTT-3.2.2-14]); they fail like new ones would. Checked here, before
    // anything is sent: what a connection failing part-way leaves behind, a `shutdown()` drain
    // sends without another look.
    let refused = |qos, retain| {
        validate_publish_against_broker_limits(qos, retain, limits.max_qos, limits.retain_available).err()
    };
    let mut carried: std::collections::VecDeque<_> = carried
        .into_iter()
        .filter_map(|entry| match refused(QoS::AtLeastOnce, entry.retain) {
            Some(error) => {
                entry.reply.send(Err(error));
                None
            }
            None => Some(entry),
        })
        .collect();
    let mut unsent: std::collections::VecDeque<_> = unsent
        .into_iter()
        .filter_map(|publish| match refused(publish.qos, publish.retain) {
            Some(error) => {
                publish.reply.send(Err(error));
                None
            }
            None => Some(publish),
        })
        .collect();
    let sent = async {
        while let Some(entry) = carried.pop_front() {
            if inflight.has_publish_capacity() && publish_waiters.resend_parked.is_empty() {
                resend_unacked(framed, inflight, publish_waiters, entry)?;
                // A broker with a large Receive Maximum takes many large publishes at once;
                // flush as `drain_queued_commands` does instead of buffering them all first.
                flush_if_buffer_large(framed, flush_abort).await?;
                if flush_abort.connection_ended() {
                    return Err(WriteOutcome::Cancelled);
                }
            } else {
                inflight.hold_publish(entry.packet_id);
                publish_waiters.resend_parked.push_back(entry);
            }
        }
        loop {
            // As `send_parked_publishes`: a large window does not buffer all of them first.
            if framed.write_buffer().len() >= WRITE_BUFFER_HARD_FLUSH_BYTES {
                flush_writes(framed, flush_abort).await?;
            }
            if flush_abort.connection_ended() {
                return Err(WriteOutcome::Cancelled);
            }
            let Some(publish) = unsent.pop_front() else {
                break;
            };
            handle_publish(framed, inflight, publish_waiters, publish, limits)?;
        }
        flush_writes(framed, flush_abort).await
    }
    .await;
    if sent.is_err() {
        // The connection failed part-way: what was not handled yet waits where the session's
        // end carries it to the next connection from, in order, instead of being dropped.
        for entry in carried {
            inflight.hold_publish(entry.packet_id);
            publish_waiters.resend_parked.push_back(entry);
        }
        publish_waiters.parked.extend(unsent);
    }
    sent
}

/// Feeds one carried unacknowledged QoS-1 PUBLISH again: DUP set, original Packet Identifier
/// ([MQTT-4.4.0-1]). Caller checked the window and flushes.
fn resend_unacked<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    inflight: &mut InflightPots,
    publish_waiters: &mut PublishWaiters,
    mut entry: CarriedPublish,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    // Defensive: the id was held for this publish while it waited (`hold_publish`), so only a
    // carry with the same id twice could find it taken, and that publish has nothing to be
    // resent under.
    if !inflight.reserve_publish(entry.packet_id) {
        entry.reply.send(Err(ClientError::ConnectionLost));
        return Ok(());
    }
    if let Some(expiry) = entry.expiry {
        entry.message.properties.message_expiry_interval = Some(expiry.remaining());
    }
    let delivery = PublishDelivery {
        dup: true,
        retain: entry.retain,
        qos: QoS::AtLeastOnce,
        packet_id: Some(entry.packet_id),
    };
    if let Err(error) = feed_publish(framed, &mut publish_waiters.aliases, &entry.message, delivery) {
        inflight.release_publish(entry.packet_id);
        return finish_publish_encode_error(entry.reply, &entry.message, error);
    }
    publish_waiters.stats.publish_resent();
    publish_waiters.insert_resent(
        entry.packet_id,
        PendingOutboundPublish {
            message: entry.message,
            qos: QoS::AtLeastOnce,
            retain: entry.retain,
            reply: entry.reply,
        },
        entry.expiry,
        entry.refusals,
    );
    Ok(())
}

/// One application SUBSCRIBE as handed to [`handle_subscribe`].
pub(super) struct SubscribeRequest {
    pub(super) filters: Vec<(ByteString, SubscriptionOptions)>,
    pub(super) id: Option<std::num::NonZeroU32>,
    pub(super) reply: SubscribeReply,
}

pub(super) async fn handle_subscribe<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    inflight: &mut InflightPots,
    waiters: &mut SubUnsubWaiters,
    request: SubscribeRequest,
    support: FilterSupport,
    flush_abort: FlushAbort<'_>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let SubscribeRequest { filters, id, reply } = request;
    if reply.is_closed() {
        return Ok(());
    }
    if let Err(error) = validate_subscribe_request(&filters) {
        let _ = reply.send(Err(error));
        return Ok(());
    }
    // A broker treats a filter its CONNACK ruled out as a Protocol Error and closes the
    // connection (§3.2.2.3.11, §3.2.2.3.13): answer for it here, send the others.
    let (filters, unsupported) = support.split(filters);
    let local: Vec<_> = unsupported
        .into_iter()
        .map(|(index, _, reason)| (index, reason))
        .collect();
    if filters.is_empty() {
        // No SUBACK, so no broker Reason String or User Properties either.
        let _ = reply.send(Ok(crate::ack::SubscribeResponse {
            reasons: local.into_iter().map(|(_, reason)| reason).collect(),
            reason_string: None,
            user_properties: Vec::new(),
        }));
        return Ok(());
    }

    let packet_id = match inflight.alloc_subscribe() {
        Ok(id) => id,
        Err(error) => {
            let _ = reply.send(Err(error));
            return Ok(());
        }
    };

    waiters.subscribe.insert(
        packet_id,
        PendingSubscribe {
            local,
            ..PendingSubscribe::new(Some(reply), filters.clone(), id)
        },
    );

    let packet = Packet::Subscribe(Subscribe {
        packet_id,
        id,
        user_properties: Vec::new(),
        topic_filters: filters,
    });

    let (failed, sent) = send_request(framed, packet, flush_abort).await;
    if let Some(error) = failed
        && let Some(pending) = waiters.remove_subscribe(packet_id)
    {
        inflight.release_subscribe(packet_id);
        if let Some(reply) = pending.reply {
            let _ = reply.send(Err(error));
        }
    }
    sent
}

/// Validates subscribe filters before SUBSCRIBE encode
/// ([MQTT-3.8.3-4], [MQTT-4.7.1-1], [MQTT-4.7.1-2], [MQTT-4.7.3-1], [MQTT-4.7.3-2], [MQTT-4.8.2-1], [MQTT-4.8.2-2]).
pub(super) fn validate_subscribe_request(filters: &[(ByteString, SubscriptionOptions)]) -> Result<(), ClientError> {
    if filters.is_empty() {
        return Err(ClientError::Invalid("subscribe requires at least one filter".into()));
    }
    for (filter, options) in filters {
        // A UTF-8 Encoded String carries at most 65 535 bytes (§1.5.4); checked here, not
        // only by the encoder, so a filter answered locally cannot hide it.
        if filter.len() > usize::from(u16::MAX) {
            return Err(ClientError::Invalid("topic filter is longer than 65 535 bytes".into()));
        }
        validate_filter(filter)?;
        // The broker delivers at most the granted subscription QoS; inbound QoS 2 is not
        // supported and would kill the session on the first matching message.
        if options.qos == QoS::ExactlyOnce {
            return Err(ClientError::Invalid(
                "QoS 2 subscriptions are not supported (use QoS 0 or 1)".into(),
            ));
        }
        if is_shared_subscription_filter(filter) {
            validate_shared_subscription_filter(filter)?;
            if options.no_local {
                return Err(ClientError::Invalid(
                    "no_local must not be set on shared subscription filters".into(),
                ));
            }
        }
    }
    Ok(())
}

/// Validates unsubscribe filters before UNSUBSCRIBE encode
/// ([MQTT-4.7.1-1], [MQTT-4.7.1-2], [MQTT-4.7.3-1], [MQTT-4.7.3-2]).
pub(super) fn validate_unsubscribe_request(filters: &[ByteString]) -> Result<(), ClientError> {
    if filters.is_empty() {
        return Err(ClientError::Invalid("unsubscribe requires at least one filter".into()));
    }
    filters.iter().try_for_each(|filter| {
        validate_filter(filter)?;
        // A malformed shared filter cannot have been subscribed; a broker may treat it as a
        // Protocol Error.
        if is_shared_subscription_filter(filter) {
            validate_shared_subscription_filter(filter)?;
        }
        Ok(())
    })
}

/// A filter of at least one character that keeps the topic filter rules.
fn validate_filter(filter: &ByteString) -> Result<(), ClientError> {
    if filter.is_empty() {
        return Err(ClientError::Invalid(
            "topic filter must be at least one character".into(),
        ));
    }
    if topic_filter_bytes_invalid(filter.as_bytes()) || crate::codec::utf8_disallowed(filter) {
        return Err(ClientError::Invalid(
            "topic filter does not meet MQTT topic filter rules".into(),
        ));
    }
    Ok(())
}

/// Parses `$share/{ShareName}/{filter}` and validates ShareName + non-empty filter rest.
fn validate_shared_subscription_filter(filter: &str) -> Result<(), ClientError> {
    const PREFIX: &str = "$share/";
    let rest = filter
        .strip_prefix(PREFIX)
        .ok_or_else(|| ClientError::Invalid("shared filter must start with $share/".into()))?;
    let (share_name, topic) = rest
        .split_once('/')
        .ok_or_else(|| ClientError::Invalid("shared filter must be $share/{ShareName}/{TopicFilter}".into()))?;
    validate_share_name(share_name).map_err(|error| ClientError::Invalid(crate::ErrorDetail::from_error(error)))?;
    if topic.is_empty() {
        return Err(ClientError::Invalid(
            "shared filter topic segment must not be empty".into(),
        ));
    }
    Ok(())
}

pub(super) async fn handle_unsubscribe<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    inflight: &mut InflightPots,
    waiters: &mut SubUnsubWaiters,
    filters: Vec<ByteString>,
    reply: UnsubscribeReply,
    flush_abort: FlushAbort<'_>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    if reply.is_closed() {
        return Ok(());
    }
    if let Err(error) = validate_unsubscribe_request(&filters) {
        let _ = reply.send(Err(error));
        return Ok(());
    }

    let packet_id = match inflight.alloc_subscribe() {
        Ok(id) => id,
        Err(error) => {
            let _ = reply.send(Err(error));
            return Ok(());
        }
    };

    waiters
        .unsubscribe
        .insert(packet_id, PendingUnsubscribe::new(reply, filters.clone()));

    let packet = Packet::Unsubscribe(Unsubscribe {
        packet_id,
        user_properties: Vec::new(),
        topic_filters: filters,
    });

    let (failed, sent) = send_request(framed, packet, flush_abort).await;
    if let Some(error) = failed
        && let Some(pending) = waiters.remove_unsubscribe(packet_id)
    {
        inflight.release_subscribe(packet_id);
        let _ = pending.reply.send(Err(error));
    }
    sent
}

/// Sends a SUBSCRIBE or UNSUBSCRIBE: gives the error its caller gets (`None` while its answer
/// may still come) and whether the session goes on. One the broker could not take (a topic
/// filter over 65535 bytes, a packet over its Maximum Packet Size, [MQTT-3.2.2-15]) is refused
/// like such a publish: the encoder wrote nothing, so the connection stays.
pub(super) async fn send_request<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    packet: Packet,
    flush_abort: FlushAbort<'_>,
) -> (Option<ClientError>, Result<(), WriteOutcome>)
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let ended = |outcome: WriteOutcome| (Some(app_error_from_write_outcome(&outcome)), Err(outcome));
    if let Err(outcome) = super::io::flush_before_feed(framed, flush_abort).await {
        // Cut short before it was fed: never sent, as for one still queued.
        if outcome == WriteOutcome::Shutdown {
            return (Some(ClientError::ShuttingDown), Err(outcome));
        }
        return ended(outcome);
    }
    match framed.feed(packet).await {
        Ok(()) => match flush_writes(framed, flush_abort).await {
            Ok(()) => (None, Ok(())),
            // In the buffer when `shutdown()` cut its flush short: the drain sends it and waits
            // for its answer, so its Packet Identifier stays taken.
            Err(WriteOutcome::Shutdown) => (None, Err(WriteOutcome::Shutdown)),
            Err(outcome) => ended(outcome),
        },
        Err(EncodeError::OverMaxPacketSize { size, max }) => (
            Some(ClientError::Invalid(detail!(
                "request exceeds maximum packet size ({size} > {max})"
            ))),
            Ok(()),
        ),
        Err(EncodeError::InvalidLength) => (
            Some(ClientError::Invalid(
                "topic filter over 65535 bytes, or a request over 268435455 bytes".into(),
            )),
            Ok(()),
        ),
        Err(other) => ended(map_encode_error(other)),
    }
}

/// Replies to the publisher: app mistakes → `Invalid` + keep session; I/O → fatal. Releasing the
/// packet id is the caller's job.
pub(super) fn finish_publish_encode_error(
    reply: PublishReply,
    message: &PublishMessage,
    error: EncodeError,
) -> Result<(), WriteOutcome> {
    let detail = match error {
        EncodeError::MalformedPacket => publish_topic_invalid_reason(message.topic.as_ref())
            .unwrap_or("invalid publish packet fields")
            .into(),
        EncodeError::PacketIdRequired => "publish packet identifier is required for QoS > 0".into(),
        // A string or binary field over 65535 bytes, or a packet over the Remaining Length
        // limit: this publish cannot be sent, the connection is fine (the encoder wrote nothing).
        EncodeError::InvalidLength => "publish field too long: a topic, string or binary property over 65535 bytes, or a packet over 268435455 bytes".into(),
        EncodeError::OverMaxPacketSize { size, max } => {
            detail!("publish exceeds maximum packet size ({size} > {max})")
        }
        other => {
            let outcome = map_encode_error(other);
            reply.send(Err(app_error_from_write_outcome(&outcome)));
            return Err(outcome);
        }
    };
    reply.send(Err(ClientError::Invalid(detail)));
    Ok(())
}

/// Specific `Invalid` text when [`EncodeError::MalformedPacket`] is due to Topic Name rules.
fn publish_topic_invalid_reason(topic: &str) -> Option<&'static str> {
    if topic.is_empty() {
        Some("publish topic must not be empty")
    } else if topic.as_bytes().contains(&0) {
        Some("publish topic must not contain U+0000")
    } else if topic.as_bytes().iter().any(|&b| matches!(b, b'+' | b'#')) {
        Some("publish topic must not contain wildcard characters")
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::CallerTurn;

    #[test]
    fn one_worker_always_gives_the_callers_a_turn() {
        let mut turn = CallerTurn::for_workers(1);
        for _ in 0..3 {
            assert!(turn.take());
            turn.taken(false);
        }
    }

    #[test]
    fn a_turn_that_brought_nothing_pauses_the_turns() {
        let mut turn = CallerTurn::for_workers(2);
        assert!(turn.take());
        turn.taken(true);
        assert!(turn.take(), "a turn that brought commands keeps them on");
        turn.taken(false);
        for _ in 0..CallerTurn::SKIP_AFTER_EMPTY {
            assert!(!turn.take());
        }
        assert!(turn.take(), "tried again after the pause");
    }
}
