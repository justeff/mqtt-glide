//! Application command dispatch: publish / subscribe / unsubscribe.

use bytestring::ByteString;
use futures_util::SinkExt;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;
use tokio_util::codec::FramedWrite;

use crate::ack::PublishResponse;
use crate::codec::{
    EncodeError, Packet, PublishDelivery, PublishMessage, QoS, Subscribe, SubscribeAckReason, SubscriptionOptions,
    Unsubscribe, V5Codec, topic_filter_bytes_invalid,
};
use crate::connection::io_batch::MAX_IO_BATCH;
use crate::connection::packet_id::InflightPots;
use crate::connection::{
    ClientCommand, CommandReceiver, PublishReply, SubscribeReply, UnsubscribeReply,
    validate_publish_against_broker_limits,
};
use crate::error::AppError;
use crate::util::{is_shared_subscription_filter, validate_share_name};

use super::acks::app_error_from_write_outcome;
use super::io::{FlushAbort, feed_publish, flush_if_buffer_large, flush_writes, map_encode_error};
use super::{
    BrokerPublishLimits, CarriedPublish, MAX_READY_DRAIN, PUBLISHES_PER_SOFT_FLUSH, PendingOutboundPublish,
    PendingSubscribe, PendingUnsubscribe, PublishWaiters, SubUnsubWaiters, WRITE_BUFFER_HARD_FLUSH_BYTES,
    WRITE_BUFFER_SOFT_FLUSH_BYTES, WriteOutcome,
};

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
    pub(super) filter_support: crate::connection::subscriptions::FilterSupport,
}

/// Result of [`dispatch_client_command`].
pub(super) enum CommandDispatch {
    /// Keep running the write loop.
    Continue,
    /// Caller should run [`graceful_disconnect`] (keeps shutdown ownership in `run`).
    #[cfg(test)]
    GracefulShutdown,
}

/// Dispatches one application command.
///
/// Used by the main `command_rx.recv()` path and for deferred commands after publish coalesce.
/// When `coalesce_publishes` is true, a leading [`ClientCommand::Publish`] drains further ready
/// PUBLISHes into the same TCP write; any deferred non-coalesceable command is handled with
/// `coalesce_publishes = false` (including defensive Publish → [`handle_publish`]).
pub(super) async fn dispatch_client_command<W>(
    cmd: ClientCommand,
    ctx: &mut CommandDispatchCtx<'_, W>,
    coalesce_publishes: bool,
) -> Result<CommandDispatch, WriteOutcome>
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
        if !coalesce_publishes {
            return Ok(CommandDispatch::Continue);
        }
        // Coalesce further ready PUBLISHes into the same TCP write.
        let deferred = drain_ready_publishes(ctx, 1).await?;
        flush_writes(ctx.framed, ctx.flush_abort).await?;
        match deferred {
            Some(deferred_cmd) => deferred_cmd,
            None => return Ok(CommandDispatch::Continue),
        }
    } else {
        cmd
    };

    dispatch_deferred_or_direct_command(cmd, ctx).await
}

/// Handles a command that is not mid-publish-coalesce (direct recv or deferred after drain).
pub(super) async fn dispatch_deferred_or_direct_command<W>(
    cmd: ClientCommand,
    ctx: &mut CommandDispatchCtx<'_, W>,
) -> Result<CommandDispatch, WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    match cmd {
        #[cfg(test)]
        ClientCommand::Shutdown => Ok(CommandDispatch::GracefulShutdown),
        #[cfg(test)]
        ClientCommand::Noop => Ok(CommandDispatch::Continue),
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
            Ok(CommandDispatch::Continue)
        }
        #[cfg(test)]
        // Test-only: no inflight pot alloc — not the production packet-ID ownership model.
        ClientCommand::InsertPublishWaiter { packet_id, reply } => {
            if !reply.is_closed() {
                ctx.publish_waiters.insert(packet_id, reply);
            }
            Ok(CommandDispatch::Continue)
        }
        #[cfg(test)]
        // Test-only: no inflight pot alloc — not the production packet-ID ownership model.
        ClientCommand::InsertSubscribeWaiter { packet_id, reply } => {
            if !reply.is_closed() {
                ctx.waiters.subscribe.insert(
                    packet_id,
                    PendingSubscribe {
                        reply: Some(reply),
                        // One filter: the tests answer with a single reason code.
                        filters: vec![(ByteString::from_static("test/waiter"), SubscriptionOptions::default())],
                        id: None,
                        refused_locally: Vec::new(),
                        watched_since: None,
                    },
                );
            }
            Ok(CommandDispatch::Continue)
        }
        #[cfg(test)]
        // Test-only: no inflight pot alloc — not the production packet-ID ownership model.
        ClientCommand::InsertUnsubscribeWaiter { packet_id, reply } => {
            if !reply.is_closed() {
                ctx.waiters.unsubscribe.insert(
                    packet_id,
                    PendingUnsubscribe {
                        reply,
                        filters: vec![ByteString::from_static("test/waiter")],
                        watched_since: None,
                    },
                );
            }
            Ok(CommandDispatch::Continue)
        }
        ClientCommand::Subscribe { filters, id, reply } => {
            if id.is_some() && !ctx.subscription_identifiers_available {
                let _ = reply.send(Err(AppError::InvalidRequest(
                    "broker does not support Subscription Identifiers (CONNACK)".into(),
                )));
                return Ok(CommandDispatch::Continue);
            }
            handle_subscribe(
                ctx.framed,
                ctx.inflight,
                ctx.waiters,
                SubscribeRequest {
                    filters,
                    id,
                    reply,
                    filter_support: ctx.filter_support,
                },
                ctx.flush_abort,
            )
            .await?;
            Ok(CommandDispatch::Continue)
        }
        ClientCommand::Unsubscribe { filters, reply } => {
            handle_unsubscribe(ctx.framed, ctx.inflight, ctx.waiters, filters, reply, ctx.flush_abort).await?;
            Ok(CommandDispatch::Continue)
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
    // many outbound publishes may share a write. The drain never awaits except for the soft
    // flush, so the cap only bounds how long control and keep-alive wait behind a burst.
    let batch = MAX_IO_BATCH;
    let mut since_flush = 0;
    for _ in 0..MAX_READY_DRAIN {
        // Full parked queue: leave further commands in the bounded channel.
        if fed_publishes >= batch || ctx.publish_waiters.parked_full() {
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
            .send(Err(AppError::InvalidRequest("QoS 2 publish is not supported".into())));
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
            return finish_publish_encode_error(Some(publish.reply), &publish.message, error);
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

/// Feeds parked QoS-1 publishes (FIFO) while the publish window has room. Caller flushes.
pub(super) fn send_parked_publishes<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    inflight: &mut InflightPots,
    publish_waiters: &mut PublishWaiters,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    while inflight.has_publish_capacity() {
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
        return finish_publish_encode_error(Some(publish.reply), &publish.message, error);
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
    let mut carried = std::collections::VecDeque::from(carried);
    let mut unsent = unsent;
    let sent = async {
        while let Some(entry) = carried.pop_front() {
            // A broker that lowered its Maximum QoS or withdrew Retain since must not get the
            // publish again ([MQTT-3.2.2-11], [MQTT-3.2.2-14]); it fails like a new one would.
            if let Err(error) = validate_publish_against_broker_limits(
                QoS::AtLeastOnce,
                entry.retain,
                limits.max_qos,
                limits.retain_available,
            ) {
                entry.reply.send(Err(error));
                continue;
            }
            if inflight.has_publish_capacity() && publish_waiters.resend_parked.is_empty() {
                resend_unacked(framed, inflight, publish_waiters, entry)?;
                // A broker with a large Receive Maximum takes many large publishes at once;
                // flush as `drain_queued_commands` does instead of buffering them all first.
                flush_if_buffer_large(framed, flush_abort).await?;
            } else {
                inflight.hold_publish(entry.packet_id);
                publish_waiters.resend_parked.push_back(entry);
            }
        }
        while let Some(publish) = unsent.pop_front() {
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
        entry.reply.send(Err(AppError::ConnectionLost));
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
        return finish_publish_encode_error(Some(entry.reply), &entry.message, error);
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
    /// CONNACK Wildcard and Shared Subscription Available.
    pub(super) filter_support: crate::connection::subscriptions::FilterSupport,
}

/// A subscribe request's filters with their options.
type Filters = Vec<(ByteString, SubscriptionOptions)>;

/// Splits off the filters `support` says the broker does not accept, with the reason code it
/// would give and their position in `filters`.
fn without_unoffered(
    filters: Filters,
    support: crate::connection::subscriptions::FilterSupport,
) -> (Filters, Vec<(usize, SubscribeAckReason)>) {
    if support == Default::default() {
        return (filters, Vec::new());
    }
    let mut kept = Vec::with_capacity(filters.len());
    let mut refused = Vec::new();
    for (index, (filter, options)) in filters.into_iter().enumerate() {
        match support.refusal(&filter) {
            Some(reason) => refused.push((index, reason)),
            None => kept.push((filter, options)),
        }
    }
    (kept, refused)
}

pub(super) async fn handle_subscribe<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    inflight: &mut InflightPots,
    waiters: &mut SubUnsubWaiters,
    request: SubscribeRequest,
    flush_abort: FlushAbort<'_>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let SubscribeRequest {
        filters,
        id,
        reply,
        filter_support,
    } = request;
    if reply.is_closed() {
        return Ok(());
    }
    if let Err(error) = validate_subscribe_request(&filters) {
        let _ = reply.send(Err(error));
        return Ok(());
    }
    // A filter the broker said it does not offer would end the connection (DISCONNECT 0xA2,
    // 0x9E): answer it here with the reason code the broker would give, as the restore does.
    let (filters, refused_locally) = without_unoffered(filters, filter_support);
    if filters.is_empty() {
        // No SUBACK, so no broker Reason String or User Properties either.
        let _ = reply.send(Ok(crate::ack::SubscribeResponse {
            reasons: refused_locally.into_iter().map(|(_, reason)| reason).collect(),
            reason_string: None,
            user_properties: Default::default(),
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
            reply: Some(reply),
            filters: filters.clone(),
            id,
            refused_locally,
            watched_since: None,
        },
    );

    let packet = Packet::Subscribe(Subscribe {
        packet_id,
        id,
        user_properties: Vec::new(),
        topic_filters: filters,
    });

    let result = send_request(framed, packet, flush_abort).await;
    if let Some(error) = request_error(&result)
        && let Some(pending) = waiters.subscribe.remove(&packet_id)
    {
        inflight.release_subscribe(packet_id);
        if let Some(reply) = pending.reply {
            let _ = reply.send(Err(error));
        }
    }
    result.map(drop)
}

/// Validates subscribe filters before SUBSCRIBE encode
/// ([MQTT-3.8.3-4], [MQTT-4.7.1-1/2], [MQTT-4.7.3-1/2], [MQTT-4.8.2-1/2]).
pub(super) fn validate_subscribe_request(filters: &[(ByteString, SubscriptionOptions)]) -> Result<(), AppError> {
    if filters.is_empty() {
        return Err(AppError::InvalidRequest(
            "subscribe requires at least one filter".into(),
        ));
    }
    for (filter, options) in filters {
        if filter.is_empty() {
            return Err(AppError::InvalidRequest(
                "topic filter must be at least one character".into(),
            ));
        }
        // A UTF-8 Encoded String carries at most 65 535 bytes (§1.5.4); checked here, not
        // only by the encoder, so a filter answered locally cannot hide it.
        if filter.len() > usize::from(u16::MAX) {
            return Err(AppError::InvalidRequest(
                "topic filter is longer than 65 535 bytes".into(),
            ));
        }
        if topic_filter_bytes_invalid(filter.as_bytes()) {
            return Err(AppError::InvalidRequest(
                "topic filter does not meet MQTT topic filter rules".into(),
            ));
        }
        // The broker delivers at most the granted subscription QoS; inbound QoS 2 is not
        // supported and would kill the session on the first matching message.
        if options.qos == QoS::ExactlyOnce {
            return Err(AppError::InvalidRequest(
                "QoS 2 subscriptions are not supported (use QoS 0 or 1)".into(),
            ));
        }
        if is_shared_subscription_filter(filter) {
            validate_shared_subscription_filter(filter)?;
            if options.no_local {
                return Err(AppError::InvalidRequest(
                    "no_local must not be set on shared subscription filters".into(),
                ));
            }
        }
    }
    Ok(())
}

/// Validates unsubscribe filters before UNSUBSCRIBE encode
/// ([MQTT-4.7.1-1/2], [MQTT-4.7.3-1/2]).
pub(super) fn validate_unsubscribe_request(filters: &[ByteString]) -> Result<(), AppError> {
    if filters.is_empty() {
        return Err(AppError::InvalidRequest(
            "unsubscribe requires at least one filter".into(),
        ));
    }
    for filter in filters {
        if filter.is_empty() {
            return Err(AppError::InvalidRequest(
                "topic filter must be at least one character".into(),
            ));
        }
        if topic_filter_bytes_invalid(filter.as_bytes()) {
            return Err(AppError::InvalidRequest(
                "topic filter does not meet MQTT topic filter rules".into(),
            ));
        }
    }
    Ok(())
}

/// Parses `$share/{ShareName}/{filter}` and validates ShareName + non-empty filter rest.
pub(super) fn validate_shared_subscription_filter(filter: &str) -> Result<(), AppError> {
    const PREFIX: &str = "$share/";
    let rest = filter
        .strip_prefix(PREFIX)
        .ok_or_else(|| AppError::InvalidRequest("shared filter must start with $share/".into()))?;
    let (share_name, topic) = rest
        .split_once('/')
        .ok_or_else(|| AppError::InvalidRequest("shared filter must be $share/{ShareName}/{TopicFilter}".into()))?;
    validate_share_name(share_name).map_err(|error| AppError::InvalidRequest(error.to_string()))?;
    if topic.is_empty() {
        return Err(AppError::InvalidRequest(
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

    waiters.unsubscribe.insert(
        packet_id,
        PendingUnsubscribe {
            reply,
            filters: filters.clone(),
            watched_since: None,
        },
    );

    let packet = Packet::Unsubscribe(Unsubscribe {
        packet_id,
        user_properties: Vec::new(),
        topic_filters: filters,
    });

    let result = send_request(framed, packet, flush_abort).await;
    if let Some(error) = request_error(&result)
        && let Some(pending) = waiters.unsubscribe.remove(&packet_id)
    {
        inflight.release_subscribe(packet_id);
        let _ = pending.reply.send(Err(error));
    }
    result.map(drop)
}

/// What the caller of a failed [`send_request`] gets.
fn request_error(result: &Result<Result<(), AppError>, WriteOutcome>) -> Option<AppError> {
    match result {
        Ok(Ok(())) => None,
        Ok(Err(error)) => Some(error.clone()),
        Err(outcome) => Some(app_error_from_write_outcome(outcome)),
    }
}

/// Sends a SUBSCRIBE or UNSUBSCRIBE. One the broker could not take (a topic filter over
/// 65535 bytes, a packet over its Maximum Packet Size, [MQTT-3.2.2-15]) is refused like such
/// a publish: the encoder wrote nothing, so `Ok(Err(_))` and the connection stays.
async fn send_request<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    packet: Packet,
    flush_abort: FlushAbort<'_>,
) -> Result<Result<(), AppError>, WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    super::io::flush_before_feed(framed, flush_abort).await?;
    match framed.feed(packet).await {
        Ok(()) => flush_writes(framed, flush_abort).await.map(Ok),
        Err(EncodeError::OverMaxPacketSize { size, max }) => Ok(Err(AppError::InvalidRequest(format!(
            "request exceeds maximum packet size ({size} > {max})"
        )))),
        Err(EncodeError::InvalidLength) => Ok(Err(AppError::InvalidRequest(
            "topic filter over 65535 bytes, or a request over 268435455 bytes".into(),
        ))),
        Err(other) => Err(map_encode_error(other)),
    }
}

/// Replies to the publisher: app mistakes → `InvalidRequest` + keep session; I/O → fatal.
///
/// `reply` may be `None` when the caller already dropped the oneshot (QoS 1); packet-id
/// release is the caller's responsibility before invoking this helper.
pub(super) fn finish_publish_encode_error(
    reply: Option<PublishReply>,
    message: &PublishMessage,
    error: EncodeError,
) -> Result<(), WriteOutcome> {
    match error {
        EncodeError::MalformedPacket => {
            let detail =
                publish_topic_invalid_reason(message.topic.as_ref()).unwrap_or("invalid publish packet fields");
            if let Some(reply) = reply {
                reply.send(Err(AppError::InvalidRequest(detail.into())));
            }
            Ok(())
        }
        EncodeError::PacketIdRequired => {
            if let Some(reply) = reply {
                reply.send(Err(AppError::InvalidRequest(
                    "publish packet identifier is required for QoS > 0".into(),
                )));
            }
            Ok(())
        }
        // A string or binary field over 65535 bytes, or a packet over the Remaining Length
        // limit: this publish cannot be sent, the connection is fine (the encoder wrote nothing).
        EncodeError::InvalidLength => {
            if let Some(reply) = reply {
                reply.send(Err(AppError::InvalidRequest(
                    "publish field too long: a topic, string or binary property over 65535 bytes, or a packet over 268435455 bytes".into(),
                )));
            }
            Ok(())
        }
        EncodeError::OverMaxPacketSize { size, max } => {
            if let Some(reply) = reply {
                reply.send(Err(AppError::InvalidRequest(format!(
                    "publish exceeds maximum packet size ({size} > {max})"
                ))));
            }
            Ok(())
        }
        other => {
            let outcome = map_encode_error(other);
            if let Some(reply) = reply {
                reply.send(Err(app_error_from_write_outcome(&outcome)));
            }
            Err(outcome)
        }
    }
}

/// Specific InvalidRequest text when [`EncodeError::MalformedPacket`] is due to Topic Name rules.
pub(super) fn publish_topic_invalid_reason(topic: &str) -> Option<&'static str> {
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
