//! Write-half I/O helpers: encode/flush, inbound PUBACK feed, control coalesce, graceful disconnect.

use std::num::NonZeroU16;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use futures_util::{FutureExt, Sink, SinkExt};
use tokio::io::AsyncWrite;
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::FramedWrite;

use crate::codec::{
    Disconnect, DisconnectReason, EncodeError, Packet, PublishDelivery, PublishMessage, V5Codec, encode_publish,
    encode_publish_ack, encode_publish_with_alias,
};
use crate::connection::channels::OutboundAuth;
use crate::connection::packet_id::InflightPots;
use crate::connection::subscriptions::SubscriptionRegistry;
use crate::connection::{
    ClientCommand, CommandReceiver, ControlMessage, ControlReceiver, Generation, StopSignal, io_batch,
};
use crate::error::{ClientError, ProtocolError, TransportError};

use super::acks::{complete_publish_ack, complete_subscribe_ack, complete_unsubscribe_ack, fail_all_waiters};
use super::{
    BrokerPublishLimits, MAX_READY_DRAIN, PendingAcks, PendingOutboundPublish, PublishWaiters, SubUnsubWaiters,
    WRITE_BUFFER_SOFT_FLUSH_BYTES, WriteOutcome,
};

/// How blocking socket flushes interact with cancellation.
#[derive(Clone, Copy)]
pub(super) enum FlushAbort<'a> {
    /// Hot path: race flush with session cancel and app `shutdown_notify`.
    Hot {
        cancel: &'a StopSignal,
        shutdown_notify: &'a StopSignal,
        /// A flush that has not finished after this long means the broker stopped reading:
        /// the connection is dead even though it is open (`None`: Keep Alive off).
        stall_limit: Option<Duration>,
        /// Set when bytes leave the socket below TLS or WebSocket, which drain their own
        /// buffers inside the flush; `None` on plain TCP.
        socket_written: Option<&'a AtomicBool>,
        /// Counts flushes that found the socket full and then got bytes out. Room in a full
        /// send buffer comes only from the broker's TCP acknowledging data, so each count
        /// proves the broker alive, however long its PINGRESP waits behind the backlog.
        blocked_progress: &'a AtomicU32,
    },
    /// Graceful DISCONNECT path: do not race already-cancelled tokens; caller bounds with timeout.
    Graceful,
}

impl FlushAbort<'_> {
    /// The connection ended while a loop awaited its flush: it takes nothing more into it. Only
    /// a cancel without a `shutdown()`, whose drain still sends, as [`flush_writes`] puts it first.
    pub(super) fn connection_ended(self) -> bool {
        matches!(self, FlushAbort::Hot { cancel, shutdown_notify, .. }
            if cancel.is_cancelled() && !shutdown_notify.is_cancelled())
    }
}

/// Mutable state for [`graceful_disconnect`] (keeps the helper under the arg limit).
pub(super) struct GracefulDisconnectCtx<'a> {
    pub(super) control_rx: &'a mut ControlReceiver,
    pub(super) waiters: &'a mut SubUnsubWaiters,
    pub(super) publish_waiters: &'a mut PublishWaiters,
    pub(super) inflight: &'a mut InflightPots,
    pub(super) flush_budget: Duration,
    /// The session's PINGREQ timer (`None` without Keep Alive), carried on: a drain that
    /// waits longer pings on schedule, or the broker closes the link for silence.
    pub(super) ping: Option<tokio::time::Interval>,
    pub(super) command_rx: &'a mut CommandReceiver,
    pub(super) publish_limits: BrokerPublishLimits,
    pub(super) subscription_registry: &'a Arc<RwLock<SubscriptionRegistry>>,
    pub(super) generation: Generation,
    pub(super) read_stop: &'a StopSignal,
    pub(super) pending_acks: &'a PendingAcks,
    /// [`super::WriteSession::will_on_drop`].
    pub(super) will_on_drop: Option<&'a AtomicBool>,
}

/// Graceful shutdown, bounded by `flush_budget`:
///
/// 1. Send the parked publishes the window has room for, then close the command channel
///    and send what is already queued (publishes are encoded or parked; subscribe /
///    unsubscribe fail with [`ClientError::ShuttingDown`]).
/// 2. Keep processing control while outbound QoS-1 publishes (in flight or parked) await
///    their PUBACKs, and SUBSCRIBEs / UNSUBSCRIBEs already sent whose caller still waits
///    their acknowledgements. The read task is still running, so inbound messages keep being
///    delivered and acknowledged instead of being dropped in the socket buffer.
/// 3. Stop the read task, flush its last inbound PUBACKs, send DISCONNECT.
///
/// Order on the wire **MUST** be `[…, PubAck*, Disconnect]`. Whatever is still
/// unacknowledged when the budget runs out fails with [`ClientError::ConnectionLost`].
///
/// Socket flushes here **MUST NOT** race `shutdown_notify` or session `cancel`: both are
/// typically already cancelled when this path runs, so racing either would abort every flush
/// without writing DISCONNECT. A stuck socket is bounded by `flush_budget` (and a short final
/// DISCONNECT attempt) instead.
pub(super) async fn graceful_disconnect<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    ctx: GracefulDisconnectCtx<'_>,
    mut read_done: oneshot::Receiver<()>,
) -> WriteOutcome
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    // Test hook: pause inside the shutdown so a late inbound PUBACK (`AcksPending`) can be
    // queued on control before DISCONNECT is sent (drain-before-close).
    #[cfg(test)]
    if let Some(gate) = super::shutdown_test_hook::take() {
        gate.entered.notify_waiters();
        gate.release.notified().await;
    }

    let flush_abort = FlushAbort::Graceful;
    let GracefulDisconnectCtx {
        control_rx,
        waiters,
        publish_waiters,
        inflight,
        flush_budget,
        mut ping,
        command_rx,
        publish_limits,
        subscription_registry,
        generation,
        read_stop,
        pending_acks,
        will_on_drop,
    } = ctx;

    // A protocol DISCONNECT the read task asked for keeps its reason; only the write loop
    // records one, so it is settled by now.
    let owed = pending_acks.owed_disconnect();
    let mut disconnect_reason = owed.unwrap_or_else(|| {
        crate::connection::closing_reason(will_on_drop.is_some_and(|dropped| dropped.load(Ordering::Acquire)))
    });
    let drain = async {
        // A closed PUBACK queue here means a protocol DISCONNECT is already in the buffer and
        // `shutdown()` cut its flush short: it stays the last packet ([MQTT-3.14.4-1]), so only
        // its flush and the close are left. One owed but not yet fed goes out instead of the
        // drain: after a protocol error nothing more is acknowledged.
        if !pending_acks.is_closed()
            && let Some(reason) = owed
        {
            feed_last_disconnect(framed, reason, flush_abort, pending_acks).await?;
        }
        if pending_acks.is_closed() {
            flush_writes(framed, flush_abort).await?;
            let _ = SinkExt::<Packet>::close(framed).await;
            return Ok(());
        }
        // A PUBACK handled just before shutdown may have freed slots; the publishes parked
        // behind it are older than anything queued and no later PUBACK would send them.
        super::commands::send_parked_publishes(framed, inflight, publish_waiters, flush_abort).await?;
        drain_queued_commands(framed, command_rx, inflight, publish_waiters, publish_limits).await?;
        flush_writes(framed, flush_abort).await?;

        let mut targets = AckTargets {
            waiters: &mut *waiters,
            publish_waiters: &mut *publish_waiters,
            inflight: &mut *inflight,
            subscription_registry,
            generation,
        };
        let mut read_finished = false;
        while !targets.publish_waiters.by_id.is_empty()
            || targets.publish_waiters.waiting_for_window() > 0
            || targets.waiters.have_callers()
        {
            tokio::select! {
                biased;
                msg = control_rx.recv() => match msg {
                    Some(ControlMessage::AcksPending) => {
                        pending_acks.feed(framed, None)?;
                        flush_writes(framed, flush_abort).await?;
                    }
                    // A re-authentication still running on the read task: its answer goes out,
                    // or the broker's next challenge would never come and the exchange time out.
                    Some(ControlMessage::Auth(auth)) => send_auth(framed, *auth, flush_abort).await?,
                    // A refused QoS 2 exchange ends here instead of coming back next connection.
                    Some(ControlMessage::RefuseQos2(packet)) => send_awaited(framed, packet, flush_abort).await?,
                    Some(message) => {
                        let frees_slots =
                            matches!(message, ControlMessage::PublishAck { .. } | ControlMessage::PublishAcks { .. });
                        match targets.apply(message) {
                            // While draining, a freed slot still sends the publishes parked behind it.
                            Ok(None) if frees_slots => {
                                super::commands::send_parked_publishes(
                                    framed,
                                    &mut *targets.inflight,
                                    &mut *targets.publish_waiters,
                                    flush_abort,
                                )
                                .await?;
                                flush_writes(framed, flush_abort).await?;
                            }
                            Ok(None) => {}
                            // The read task saw a protocol violation: nothing more will be acknowledged.
                            Ok(Some(reason)) => {
                                disconnect_reason = reason;
                                break;
                            }
                            Err(_) => {
                                disconnect_reason = DisconnectReason::ProtocolError;
                                break;
                            }
                        }
                    }
                    None => break,
                },
                _ = async {
                    match ping.as_mut() {
                        Some(timer) => timer.tick().await,
                        None => std::future::pending().await,
                    }
                } => {
                    send_packet(framed, Packet::PingRequest, flush_abort).await?;
                }
                // Peer closed / read failed: no PUBACK can arrive any more.
                _ = &mut read_done => {
                    read_finished = true;
                    break;
                }
            }
        }

        read_stop.cancel();
        let read_done = (!read_finished).then_some(&mut read_done);
        drain_inbound_publish_acks_until_read_done(
            framed,
            control_rx,
            pending_acks,
            &mut targets,
            read_done,
            flush_abort,
            &mut disconnect_reason,
        )
        .await?;
        // Best-effort DISCONNECT so the broker sees a clean close after PUBACKs.
        feed_last_disconnect(framed, disconnect_reason, flush_abort, pending_acks).await?;
        flush_writes(framed, flush_abort).await?;
        // Then close the transport too, within the same budget: TLS sends its close_notify and
        // WebSocket its Close frame, which brokers and gateways otherwise log as an abrupt end.
        // Nothing follows the DISCONNECT on the MQTT level, so a failure here changes nothing.
        let _ = SinkExt::<Packet>::close(framed).await;
        Ok(())
    };

    let drained = tokio::time::timeout(flush_budget, drain).await;
    read_stop.cancel();
    // Out of budget or failed: acknowledgements the read task queued still complete theirs.
    let queued = apply_queued_acks(
        control_rx,
        waiters,
        publish_waiters,
        inflight,
        subscription_registry,
        generation,
    );
    fail_all_waiters(waiters, publish_waiters, inflight, &ClientError::ConnectionLost);
    // What the budget left in the channel was never taken up.
    crate::connection::channels::fail_queued_commands(command_rx, &ClientError::ShuttingDown);
    match drained {
        Ok(Ok(())) => WriteOutcome::Shutdown,
        // The application asked to end the session: a peer that resets the connection while
        // it drains does not make that a lost connection (`ConnectionStats::connection_losses`).
        Ok(Err(WriteOutcome::Transport(_))) => WriteOutcome::Shutdown,
        Ok(Err(outcome)) => outcome,
        Err(_elapsed) => {
            // Budget exhausted: still attempt DISCONNECT so the peer sees a clean reason. One the
            // drain fed already is only flushed ([MQTT-3.14.4-1]: nothing after it, not a second
            // one). A protocol error the read task queued meanwhile keeps its reason, so the
            // broker still publishes the Will. Bound the attempt so a stuck socket cannot hang
            // past the graceful path.
            let reason = match queued {
                Ok(queued) => queued.unwrap_or(disconnect_reason),
                Err(_) => DisconnectReason::ProtocolError,
            };
            send_last_disconnect(framed, Some(reason), pending_acks, Duration::from_millis(50)).await;
            // The read task may still run: `read_done` was not awaited.
            pending_acks.close();
            WriteOutcome::Shutdown
        }
    }
}

/// Graceful step 1: closes the command channel and handles everything already queued.
async fn drain_queued_commands<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    command_rx: &mut CommandReceiver,
    inflight: &mut InflightPots,
    publish_waiters: &mut PublishWaiters,
    limits: BrokerPublishLimits,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    command_rx.close();
    while let Ok(command) = command_rx.try_recv() {
        match command {
            ClientCommand::Publish {
                message,
                qos,
                retain,
                reply,
            } => {
                // The parked queue may exceed its usual cap here: nothing new can arrive, so it
                // stays bounded by the command channel capacity.
                super::commands::handle_publish(
                    framed,
                    inflight,
                    publish_waiters,
                    PendingOutboundPublish {
                        message,
                        qos,
                        retain,
                        reply,
                    },
                    limits,
                )?;
                flush_if_buffer_large(framed, FlushAbort::Graceful).await?;
            }
            #[cfg(test)]
            ClientCommand::InsertPublishWaiter { packet_id, reply } if !reply.is_closed() => {
                publish_waiters.insert(packet_id, reply);
            }
            other => other.fail(ClientError::ShuttingDown, ClientError::ShuttingDown),
        }
    }
    Ok(())
}

/// Feeds the read task's queued PUBACKs ([`ControlMessage::AcksPending`]) until it has exited;
/// whatever it queued last goes out with the last DISCONNECT ([`feed_last_disconnect`]).
/// Acknowledgements met on the way complete their requests; a
/// [`ControlMessage::ProtocolDisconnect`] sets `disconnect_reason`.
pub(super) async fn drain_inbound_publish_acks_until_read_done<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    control_rx: &mut ControlReceiver,
    pending_acks: &PendingAcks,
    targets: &mut AckTargets<'_>,
    read_done: Option<&mut oneshot::Receiver<()>>,
    flush_abort: FlushAbort<'_>,
    disconnect_reason: &mut DisconnectReason,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    // Recv Acks concurrently with waiting for read-join (read may still be sending Acks).
    // `None`: the read task has already exited.
    if let Some(read_done) = read_done {
        loop {
            tokio::select! {
                biased;
                msg = control_rx.recv() => match msg {
                    Some(ControlMessage::AcksPending) => {
                        pending_acks.feed(framed, None)?;
                        flush_if_buffer_large(framed, flush_abort).await?;
                    }
                    Some(message) => targets.apply_at_end(message, disconnect_reason),
                    None => break,
                },
                _ = &mut *read_done => break,
            }
        }
    }

    // Read has exited: every PUBACK it queued is in `pending_acks` now, told or not (its exit
    // path does not wait for room in the channel).
    while let Ok(message) = control_rx.try_recv() {
        targets.apply_at_end(message, disconnect_reason);
    }
    Ok(())
}

/// Time allowed for a DISCONNECT the read task asked for when the session is already being
/// torn down, and for closing the transport after a protocol DISCONNECT; the supervisor is
/// waiting for this task.
pub(super) const PENDING_DISCONNECT_BUDGET: Duration = Duration::from_secs(1);

/// The connection's last DISCONNECT, best effort within `budget`: `reason` (without one nothing
/// is sent), unless one is in the buffer already ([`PendingAcks::is_closed`]): that one is only
/// flushed, nothing may follow it ([MQTT-3.14.4-1]). The transport is closed after it.
pub(super) async fn send_last_disconnect<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    reason: Option<DisconnectReason>,
    pending_acks: &PendingAcks,
    budget: Duration,
) where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let last = async {
        if !pending_acks.is_closed() {
            let Some(reason) = reason else { return Ok(()) };
            feed_last_disconnect(framed, reason, FlushAbort::Graceful, pending_acks).await?;
        }
        flush_writes(framed, FlushAbort::Graceful).await?;
        // As after a drained shutdown: TLS sends its close_notify and WebSocket its Close frame,
        // which brokers otherwise log as an abrupt end. Nothing may follow the DISCONNECT, so a
        // failure here changes nothing.
        let _ = SinkExt::<Packet>::close(framed).await;
        Ok::<(), WriteOutcome>(())
    };
    let _ = tokio::time::timeout(budget, last).await;
}

/// The requests a session's last acknowledgements complete.
pub(super) struct AckTargets<'a> {
    pub(super) waiters: &'a mut SubUnsubWaiters,
    pub(super) publish_waiters: &'a mut PublishWaiters,
    pub(super) inflight: &'a mut InflightPots,
    pub(super) subscription_registry: &'a Arc<RwLock<SubscriptionRegistry>>,
    pub(super) generation: Generation,
}

impl AckTargets<'_> {
    /// Completes the request `message` acknowledges, and returns the reason of a DISCONNECT the
    /// read task asked for.
    fn apply(&mut self, message: ControlMessage) -> Result<Option<DisconnectReason>, WriteOutcome> {
        match message {
            ControlMessage::PublishAck {
                ack,
                generation: ack_generation,
            } => complete_publish_ack(
                self.publish_waiters,
                self.inflight,
                self.generation,
                ack_generation,
                ack,
            ),
            ControlMessage::PublishAcks {
                acks,
                generation: ack_generation,
            } => {
                for ack in acks {
                    complete_publish_ack(
                        self.publish_waiters,
                        self.inflight,
                        self.generation,
                        ack_generation,
                        ack,
                    );
                }
            }
            ControlMessage::SubscribeAck {
                ack,
                generation: ack_generation,
            } => complete_subscribe_ack(
                self.waiters,
                self.inflight,
                self.subscription_registry,
                self.generation,
                ack_generation,
                ack,
            )?,
            ControlMessage::UnsubscribeAck {
                ack,
                generation: ack_generation,
            } => complete_unsubscribe_ack(
                self.waiters,
                self.inflight,
                self.subscription_registry,
                self.generation,
                ack_generation,
                ack,
            )?,
            ControlMessage::ProtocolDisconnect(reason) => return Ok(Some(reason)),
            // Fed and flushed with the last DISCONNECT, if one goes out.
            ControlMessage::AcksPending | ControlMessage::FlushWrites => {}
            // Dropped: a re-authentication or QoS 2 refusal is moot on a session that is ending.
            ControlMessage::Auth(_) | ControlMessage::RefuseQos2(_) => {}
            #[cfg(test)]
            ControlMessage::PingReq => {}
        }
        Ok(None)
    }

    /// [`Self::apply`] while the DISCONNECT is still to be sent: a protocol DISCONNECT's reason,
    /// or 0x82 for an acknowledgement that does not fit its request, becomes its reason. A freed
    /// publish slot sends nothing parked, as the broker would not acknowledge it any more.
    fn apply_at_end(&mut self, message: ControlMessage, disconnect_reason: &mut DisconnectReason) {
        match self.apply(message) {
            Ok(Some(reason)) => *disconnect_reason = reason,
            Ok(None) => {}
            Err(_) => *disconnect_reason = DisconnectReason::ProtocolError,
        }
    }
}

/// At the end of a session: completes the requests whose acknowledgements are already queued,
/// and returns the reason of a DISCONNECT the read task asked for, if any.
pub(super) fn apply_queued_acks(
    control_rx: &mut ControlReceiver,
    waiters: &mut SubUnsubWaiters,
    publish_waiters: &mut PublishWaiters,
    inflight: &mut InflightPots,
    subscription_registry: &Arc<RwLock<SubscriptionRegistry>>,
    generation: Generation,
) -> Result<Option<DisconnectReason>, WriteOutcome> {
    let mut targets = AckTargets {
        waiters,
        publish_waiters,
        inflight,
        subscription_registry,
        generation,
    };
    let mut disconnect = None;
    // A broken acknowledgement ends the session, but the ones behind it still complete.
    let mut broken = None;
    while let Ok(message) = control_rx.try_recv() {
        match targets.apply(message) {
            Ok(reason) => disconnect = disconnect.or(reason),
            Err(outcome) => broken = broken.or(Some(outcome)),
        }
    }
    broken.map_or(Ok(disconnect), Err)
}

/// Encodes a success PUBACK into the write buffer without flushing.
pub(crate) fn feed_inbound_publish_ack<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    packet_id: NonZeroU16,
    counter: Option<&Arc<AtomicUsize>>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let max_out = framed.encoder().max_outbound_size();
    encode_publish_ack(packet_id, max_out, framed.write_buffer_mut()).map_err(map_encode_error)?;
    if let Some(counter) = counter {
        counter.fetch_add(1, Ordering::Relaxed);
    }
    Ok(())
}

/// Mutable borrow bundle for [`drain_ready_control_coalesce`].
pub(super) struct ControlCoalesceCtx<'a, W>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    pub(super) framed: &'a mut FramedWrite<W, V5Codec>,
    pub(super) control_rx: &'a mut ControlReceiver,
    pub(super) command_rx: &'a CommandReceiver,
    pub(super) waiters: &'a mut SubUnsubWaiters,
    pub(super) publish_waiters: &'a mut PublishWaiters,
    pub(super) inflight: &'a mut InflightPots,
    pub(super) subscription_registry: &'a Arc<RwLock<SubscriptionRegistry>>,
    pub(super) generation: Generation,
    pub(super) inbound_publish_ack_counter: Option<&'a Arc<AtomicUsize>>,
    pub(super) pending_acks: &'a PendingAcks,
    pub(super) flush_abort: FlushAbort<'a>,
}

/// Drains ready coalesceable control up to the adaptive I/O batch, then yields.
///
/// Returns a deferred non-coalesceable message if one was dequeued past the batch.
async fn drain_ready_control_coalesce<W>(
    ctx: &mut ControlCoalesceCtx<'_, W>,
    mut fed_publish_acks: usize,
) -> Result<Option<ControlMessage>, WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let batch = io_batch(!ctx.command_rx.is_empty());
    for _ in 0..MAX_READY_DRAIN {
        if fed_publish_acks >= batch {
            break;
        }
        match ctx.control_rx.try_recv() {
            Ok(ControlMessage::AcksPending) => {
                fed_publish_acks += ctx.pending_acks.feed(ctx.framed, ctx.inbound_publish_ack_counter)?;
                flush_if_buffer_large(ctx.framed, ctx.flush_abort).await?;
            }
            Ok(ControlMessage::PublishAck {
                ack,
                generation: ack_generation,
            }) => {
                complete_publish_ack(ctx.publish_waiters, ctx.inflight, ctx.generation, ack_generation, ack);
            }
            Ok(ControlMessage::PublishAcks {
                acks,
                generation: ack_generation,
            }) => {
                for ack in acks {
                    complete_publish_ack(ctx.publish_waiters, ctx.inflight, ctx.generation, ack_generation, ack);
                }
            }
            // The flush after this drain covers it.
            Ok(ControlMessage::FlushWrites) => {}
            Ok(ControlMessage::SubscribeAck {
                ack,
                generation: ack_generation,
            }) => {
                complete_subscribe_ack(
                    ctx.waiters,
                    ctx.inflight,
                    ctx.subscription_registry,
                    ctx.generation,
                    ack_generation,
                    ack,
                )?;
            }
            Ok(ControlMessage::UnsubscribeAck {
                ack,
                generation: ack_generation,
            }) => {
                complete_unsubscribe_ack(
                    ctx.waiters,
                    ctx.inflight,
                    ctx.subscription_registry,
                    ctx.generation,
                    ack_generation,
                    ack,
                )?;
            }
            Ok(other) => return Ok(Some(other)),
            Err(mpsc::error::TryRecvError::Empty) => break,
            Err(mpsc::error::TryRecvError::Disconnected) => {
                return Err(WriteOutcome::ControlChannelClosed);
            }
        }
    }
    Ok(None)
}

/// [`drain_ready_control_coalesce`], then one flush for everything it fed, then the
/// non-coalesceable message it ran into, if any.
pub(super) async fn coalesce_ready_control_and_flush<W>(
    ctx: &mut ControlCoalesceCtx<'_, W>,
    fed_publish_acks: usize,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let deferred = drain_ready_control_coalesce(ctx, fed_publish_acks).await?;
    // Taken up before the flush: one that `shutdown()` cuts short must not lose it.
    if let Some(ControlMessage::ProtocolDisconnect(reason)) = &deferred {
        ctx.pending_acks.owe_disconnect(*reason);
    }
    if let Err(outcome) = flush_writes(ctx.framed, ctx.flush_abort).await {
        if outcome == WriteOutcome::Shutdown {
            match deferred {
                Some(ControlMessage::Auth(outbound)) => buffer_awaited(ctx.framed, Packet::Auth(outbound.auth)),
                Some(ControlMessage::RefuseQos2(packet)) => buffer_awaited(ctx.framed, packet),
                // A protocol DISCONNECT is owed above; a test PINGREQ is moot.
                _ => {}
            }
        }
        return Err(outcome);
    }
    match deferred {
        // Deferred non-coalesceable control (PING / DISCONNECT / ...).
        Some(deferred) => {
            match handle_deferred_control(
                deferred,
                ctx.framed,
                ctx.flush_abort,
                ctx.pending_acks,
                ctx.inbound_publish_ack_counter,
            )
            .await
            {
                Some(outcome) => Err(outcome),
                None => Ok(()),
            }
        }
        None => Ok(()),
    }
}

/// Handles a control message that could not be coalesced with inbound PUBACKs.
async fn handle_deferred_control<W>(
    control: ControlMessage,
    framed: &mut FramedWrite<W, V5Codec>,
    flush_abort: FlushAbort<'_>,
    pending_acks: &PendingAcks,
    inbound_publish_ack_counter: Option<&Arc<AtomicUsize>>,
) -> Option<WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    match control {
        #[cfg(test)]
        ControlMessage::PingReq => send_packet(framed, Packet::PingRequest, flush_abort).await.err(),
        ControlMessage::ProtocolDisconnect(reason) => {
            if let Err(outcome) = send_protocol_disconnect(framed, reason, flush_abort, pending_acks).await {
                return Some(outcome);
            }
            // Bounded: a TLS or WebSocket close waits for a peer that may have stopped reading.
            let _ = tokio::time::timeout(PENDING_DISCONNECT_BUDGET, framed.close()).await;
            if let FlushAbort::Hot { cancel, .. } = flush_abort {
                cancel.cancelled().await;
            }
            Some(WriteOutcome::Cancelled)
        }
        ControlMessage::AcksPending => {
            if let Err(outcome) = pending_acks.feed(framed, inbound_publish_ack_counter) {
                return Some(outcome);
            }
            flush_writes(framed, flush_abort).await.err()
        }
        ControlMessage::Auth(auth) => send_auth(framed, *auth, flush_abort).await.err(),
        ControlMessage::RefuseQos2(packet) => send_awaited(framed, packet, flush_abort).await.err(),
        ControlMessage::FlushWrites => flush_writes(framed, flush_abort).await.err(),
        // Coalesce already completed these ACKs; deferred path is a defensive vacuum.
        ControlMessage::SubscribeAck { .. }
        | ControlMessage::UnsubscribeAck { .. }
        | ControlMessage::PublishAck { .. }
        | ControlMessage::PublishAcks { .. } => None,
    }
}

pub(super) async fn feed_packet<W>(framed: &mut FramedWrite<W, V5Codec>, packet: Packet) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    framed.feed(packet).await.map_err(map_encode_error)
}

pub(super) async fn flush_writes<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    flush_abort: FlushAbort<'_>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    match flush_abort {
        FlushAbort::Hot {
            cancel,
            shutdown_notify,
            stall_limit,
            socket_written,
            blocked_progress,
        } => {
            // Notes whether the flush got any bytes out since the stall timer last looked.
            let progressed = AtomicBool::new(false);
            // Set once a poll found the socket full.
            let blocked = AtomicBool::new(false);
            let flush = std::future::poll_fn(|cx| {
                let buffered = framed.write_buffer().len();
                let polled = Sink::<Packet>::poll_flush(std::pin::Pin::new(&mut *framed), cx);
                let shrunk = framed.write_buffer().len() < buffered;
                if shrunk {
                    progressed.store(true, Ordering::Relaxed);
                }
                // A blocked flush that got bytes out: from this task's buffer, or, under TLS or
                // WebSocket, which take that buffer whole on the first poll, from theirs once
                // the flush completes.
                if blocked.load(Ordering::Relaxed) && (shrunk || matches!(polled, std::task::Poll::Ready(Ok(())))) {
                    blocked_progress.fetch_add(1, Ordering::Relaxed);
                }
                // A spent cooperative budget stops the flush too, with room in the socket.
                if polled.is_pending() && tokio::task::coop::has_budget_remaining() {
                    blocked.store(true, Ordering::Relaxed);
                }
                polled
            });
            tokio::pin!(flush);
            // Flush first: it is almost always ready at once, and then neither the stop signals
            // nor a stall timer are touched.
            if let Some(result) = flush.as_mut().now_or_never() {
                return result.map_err(map_encode_error);
            }
            // The socket is full, or the task's budget spent. Keep-alive pings come from this
            // task, so a broker that stops reading but keeps the connection open is only noticed
            // here. The limit is for a flush that gets nothing out: a large publish on a slow
            // link takes longer than it and is no dead broker.
            let stalled = async {
                match stall_limit {
                    Some(limit) => {
                        progressed.store(false, Ordering::Relaxed);
                        let socket_moved =
                            || socket_written.is_some_and(|written| written.swap(false, Ordering::Relaxed));
                        socket_moved();
                        loop {
                            tokio::time::sleep(limit).await;
                            // Both: bytes leaving this task's buffer, or the socket under TLS
                            // or WebSocket.
                            if !(progressed.swap(false, Ordering::Relaxed) | socket_moved()) {
                                break;
                            }
                        }
                    }
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                result = flush => result.map_err(map_encode_error),
                _ = shutdown_notify.cancelled() => Err(WriteOutcome::Shutdown),
                _ = cancel.cancelled() => Err(WriteOutcome::Cancelled),
                () = stalled => Err(WriteOutcome::Transport(TransportError::Unresponsive {
                    awaited: crate::error::Awaited::WriteProgress,
                    after: stall_limit.unwrap_or_default(),
                })),
            }
        }
        FlushAbort::Graceful => framed.flush().await.map_err(map_encode_error),
    }
}

pub(super) async fn flush_if_buffer_large<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    flush_abort: FlushAbort<'_>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    if framed.write_buffer().len() >= WRITE_BUFFER_SOFT_FLUSH_BYTES {
        flush_writes(framed, flush_abort).await?;
    }
    Ok(())
}

/// Encodes and immediately flushes (PINGREQ, DISCONNECT, AUTH).
pub(super) async fn send_packet<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    packet: Packet,
    flush_abort: FlushAbort<'_>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    flush_before_feed(framed, flush_abort).await?;
    feed_packet(framed, packet).await?;
    flush_writes(framed, flush_abort).await
}

/// [`send_awaited`] for a re-authentication AUTH, noting when it went out.
pub(super) async fn send_auth<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    outbound: OutboundAuth,
    flush_abort: FlushAbort<'_>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let OutboundAuth { auth, written } = outbound;
    // Left in the buffer by `shutdown()` it has not been written: unset, the exchange waits for
    // the broker's answer until the drain ends instead of timing out behind a full socket.
    send_awaited(framed, Packet::Auth(auth), flush_abort).await?;
    let _ = written.set(tokio::time::Instant::now());
    Ok(())
}

/// [`send_packet`] for a packet the broker waits for (an AUTH answer, a QoS 2 refusal): one that
/// `shutdown()` cuts short stays in the buffer for the drain ([`buffer_awaited`]).
pub(super) async fn send_awaited<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    packet: Packet,
    flush_abort: FlushAbort<'_>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    if let Err(outcome) = flush_before_feed(framed, flush_abort).await {
        if outcome == WriteOutcome::Shutdown {
            buffer_awaited(framed, packet);
        }
        return Err(outcome);
    }
    feed_packet(framed, packet).await?;
    flush_writes(framed, flush_abort).await
}

/// Puts a packet the broker waits for into the buffer all the same when `shutdown()` cut its
/// send short: the drain sends it, or the broker's next AUTH challenge would never come (the
/// exchange waiting out the drain) and a refused QoS 2 exchange would come back next time.
fn buffer_awaited<W>(framed: &mut FramedWrite<W, V5Codec>, packet: Packet) {
    use tokio_util::codec::Encoder;

    let mut bytes = bytes::BytesMut::new();
    if framed.encoder_mut().encode(packet, &mut bytes).is_ok() {
        framed.write_buffer_mut().extend_from_slice(&bytes);
    }
}

/// Sends the DISCONNECT the read task asked for over a broken packet, the last packet of the
/// connection ([MQTT-3.14.4-1]). Recorded as owed first, so a `shutdown()` that cuts the flush
/// of what is buffered before it still sends it with this reason (see [`graceful_disconnect`]);
/// the PUBACK queue closes just before it is fed, so nothing follows it.
pub(super) async fn send_protocol_disconnect<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    reason: DisconnectReason,
    flush_abort: FlushAbort<'_>,
    pending_acks: &PendingAcks,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    pending_acks.owe_disconnect(reason);
    feed_last_disconnect(framed, reason, flush_abort, pending_acks).await?;
    flush_writes(framed, flush_abort).await
}

/// Feeds the connection's last DISCONNECT after what is buffered and after the queued PUBACKs,
/// closing the PUBACK queue first: from then on [`PendingAcks::is_closed`] says it is in the
/// buffer.
async fn feed_last_disconnect<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    reason: DisconnectReason,
    flush_abort: FlushAbort<'_>,
    pending_acks: &PendingAcks,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    flush_before_feed(framed, flush_abort).await?;
    // The application has the messages these acknowledge ([MQTT-4.3.2-4]); without them the
    // broker delivers them again on a resumed session.
    pending_acks.feed(framed, None)?;
    pending_acks.close();
    feed_packet(framed, Packet::Disconnect(Disconnect::new(reason))).await
}

/// Flushes what is still buffered before a `feed`: `feed` flushes inside `poll_ready` once the
/// buffer reaches the backpressure boundary, where no cancel, shutdown or stall limit reaches
/// it. PUBACKs the read task wrote but could not flush can fill the buffer that far.
pub(super) async fn flush_before_feed<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    flush_abort: FlushAbort<'_>,
) -> Result<(), WriteOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    if framed.write_buffer().is_empty() {
        return Ok(());
    }
    flush_writes(framed, flush_abort).await
}

/// Encodes a PUBLISH into the write buffer without flushing, using a Topic Alias when this
/// connection has aliasing enabled; the alias binding is recorded only after a successful
/// encode. Topic and delivery checks live in [`encode_publish`]; map failures with
/// [`finish_publish_encode_error`] so bad topics stay `Invalid` (session alive).
pub(super) fn feed_publish<W>(
    framed: &mut FramedWrite<W, V5Codec>,
    aliases: &mut crate::connection::topic_alias::OutboundTopicAliases,
    message: &PublishMessage,
    delivery: PublishDelivery,
) -> Result<(), EncodeError>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let max_out = framed.encoder().max_outbound_size();
    if !aliases.enabled() {
        return encode_publish(message, delivery, max_out, framed.write_buffer_mut());
    }
    let alias = aliases.choose(&message.topic);
    match encode_publish_with_alias(message, delivery, alias, max_out, framed.write_buffer_mut()) {
        Ok(()) => {
            if let Some(alias) = alias {
                aliases.commit(&message.topic, alias);
            }
            Ok(())
        }
        // An alias adds its property: a few bytes next to the full topic when it is bound, more
        // than a topic of one or two bytes saves when it is reused. Either can tip a publish
        // just under the broker's Maximum Packet Size over it; it fits without one. The
        // encoder left nothing behind, an alias not committed was never bound, and a bound
        // one stays bound.
        Err(EncodeError::OverMaxPacketSize { .. }) if alias.is_some() => {
            encode_publish(message, delivery, max_out, framed.write_buffer_mut())
        }
        Err(error) => Err(error),
    }
}

pub(super) fn map_encode_error(error: EncodeError) -> WriteOutcome {
    match error {
        EncodeError::Io(failure) => WriteOutcome::Transport(TransportError::Connection(failure)),
        other => WriteOutcome::Protocol(ProtocolError::Violation(crate::ErrorDetail::from_error(other))),
    }
}
