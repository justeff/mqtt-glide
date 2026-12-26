//! Read task: decode frames; control inline; PUBLISH → injectable handoff.

use std::collections::VecDeque;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures_util::{FutureExt, SinkExt, Stream, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc;
use tokio_util::codec::FramedRead;

use crate::codec::v5::ToReasonCode;
use crate::codec::{
    DecodeError, DecodedFrame, DisconnectReason, InboundMessage, Packet, PubRelComp, PubRelCompReason, PublishAck,
    PublishAckReason, PublishPacket, QoS, V5Codec,
};
use crate::connection::reauth::{self, Reauth};
use crate::connection::write::{SharedWriter, feed_inbound_publish_ack};
use crate::connection::{
    CONTROL_QUEUE_BYTES, ControlMessage, Generation, StopSignal, inbound_publish_policy, io_batch,
};
use crate::error::{ProtocolError, TransportError};
use crate::inbound_sink::{InboundSink, InboundTrySendError};

/// Outcome of the read task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReadOutcome {
    /// Cancelled by the coordinator.
    Cancelled,
    /// Test/skeleton forced exit (supervision hook).
    #[cfg(test)]
    StubExit,
    /// Handoff channel closed.
    InboundSinkClosed,
    /// Peer closed the TCP stream.
    PeerClosed,
    /// The write task ended first and dropped the control channel: its outcome decides.
    WriteTaskGone,
    /// Socket / decode I/O failure.
    Transport(TransportError),
    /// Broker sent DISCONNECT with a reason code (classified in the coordinator).
    BrokerDisconnect(Box<crate::codec::Disconnect>),
    /// Protocol violation or decode failure.
    Protocol(ProtocolError),
    /// A re-authentication failed on the client's side ([`crate::Authenticator`] error).
    Auth(crate::error::AuthError),
}

/// How the read loop ends the connection: a DISCONNECT with `reason`, if the broker is to be told,
/// then `outcome`. Only [`run`] queues the DISCONNECT, after the PUBACKs still held.
#[derive(Debug)]
pub(crate) struct ReadEnd {
    pub(crate) reason: Option<DisconnectReason>,
    pub(crate) outcome: ReadOutcome,
}

impl ReadEnd {
    fn protocol(error: ProtocolError, reason: DisconnectReason) -> Self {
        Self {
            reason: Some(reason),
            outcome: ReadOutcome::Protocol(error),
        }
    }

    /// A packet the codec rejected: tell the broker why (Malformed Packet, Packet too large, …)
    /// before closing ([MQTT-3.14.1-1], §4.13). A broken socket gets no DISCONNECT.
    fn decode(error: DecodeError) -> Self {
        Self {
            reason: (!matches!(error, DecodeError::Io(_))).then(|| error.to_reason_code()),
            outcome: map_decode_error(error),
        }
    }
}

/// An end the broker is told nothing about.
impl From<ReadOutcome> for ReadEnd {
    fn from(outcome: ReadOutcome) -> Self {
        Self { reason: None, outcome }
    }
}

/// Session tokens and generation for the read task.
#[derive(Debug, Clone)]
pub(crate) struct ReadSession {
    /// Stops the read task: the supervisor when the session ends, the write task once a
    /// shutdown drain is done.
    pub cancel: StopSignal,
    /// This connection, for re-authentication requests made on another one.
    pub generation: Generation,
    /// Set while the read task is blocked on a full handoff — keepalive watchdog must not fire.
    pub handoff_stalled: Arc<HandoffStall>,
    /// Set on any inbound bytes and on every decoded frame (clears the ping watchdog).
    pub inbound_activity: Arc<AtomicBool>,
    /// Inbound Topic Alias bindings of this connection.
    pub topic_aliases: crate::connection::topic_alias::InboundTopicAliases,
    /// Request/response routing (responses bypass the inbound sink).
    pub response_router: Arc<crate::request::ResponseRouter>,
    /// Counters behind [`crate::MqttClient::stats`].
    pub stats: crate::stats::Stats,
    /// Re-authentication requests and the authenticator, when one is configured.
    pub reauth: Option<reauth::ReauthLink>,
    /// Bench-only count of PUBACKs written (see `ConnectOptions`); shared with the write task.
    pub inbound_publish_ack_counter: Option<Arc<AtomicUsize>>,
    /// The Receive Maximum the client announced in CONNECT.
    pub receive_maximum: NonZeroU16,
    /// The broker resumed a session (Session Present 1): it may hold QoS 2 state another
    /// client left under this Client Identifier.
    pub resumed_session: bool,
}

/// Runs the read task until cancelled, peer close, or signalled to exit.
///
/// Control frames are dispatched inline; only PUBLISH waits on the handoff. Each publish
/// awaits handoff accept before enqueueing PUBACK, while the write task continues independently.
///
/// When the framed read buffer already holds further complete packets, they are handled in a
/// short burst (`now_or_never`) before awaiting the next socket read — fewer task wakeups under
/// pipelined load.
///
/// On graceful shutdown, the write task cancels [`ReadSession::cancel`] once its drain is done,
/// which cuts off further `framed.next()`; packets not yet accepted into the handoff are
/// discarded and never PUBACKed.
///
/// `read_done` is dropped when this task returns (or is dropped), so the write task can
/// finish its PUBACK drain before sending DISCONNECT.
#[allow(clippy::too_many_arguments, reason = "the read task's links, passed once at spawn")]
pub(crate) async fn run<H: InboundSink, R, W>(
    session: ReadSession,
    #[cfg(test)] stub_exit_rx: mpsc::Receiver<()>,
    framed: FramedRead<R, V5Codec>,
    handoff: H,
    control_tx: mpsc::Sender<ControlMessage>,
    writer: SharedWriter<W>,
    read_done: tokio::sync::oneshot::Sender<()>,
) -> ReadOutcome
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    // Hold until every exit path so write observes a completed read-join.
    let _read_done = read_done;
    let mut acks = AcksOut {
        ids: Vec::new(),
        writer,
        counter: session.inbound_publish_ack_counter.clone(),
        window: usize::from(session.receive_maximum.get()),
    };
    let mut reauth = session
        .reauth
        .as_ref()
        .and_then(|link| Reauth::new(link, session.generation.0));
    let ReadEnd { reason, outcome } = read_frames(
        session,
        #[cfg(test)]
        stub_exit_rx,
        framed,
        handoff,
        &control_tx,
        &mut acks,
        &mut reauth,
    )
    .await;
    // Before `read_done`: a graceful drain must see every PUBACK of an accepted message.
    acks.send_now(&control_tx);
    // After them: the write task sends nothing behind the DISCONNECT, and the broker would
    // deliver the messages again on a resumed session.
    if let Some(reason) = reason {
        let _ = control_tx.send(ControlMessage::ProtocolDisconnect(reason)).await;
    }
    if let Some(reauth) = reauth.as_mut() {
        reauth.conclude(&outcome);
    }
    outcome
}

/// The read loop of [`run`]; returns with PUBACKs possibly still held in `acks`.
async fn read_frames<H: InboundSink, R, W>(
    session: ReadSession,
    #[cfg(test)] mut stub_exit_rx: mpsc::Receiver<()>,
    mut framed: FramedRead<R, V5Codec>,
    handoff: H,
    control_tx: &mpsc::Sender<ControlMessage>,
    acks: &mut AcksOut<W>,
    reauth: &mut Option<Reauth>,
) -> ReadEnd
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let cancel = session.cancel;
    let read_burst = io_batch(false);
    let handoff_stalled = session.handoff_stalled;
    handoff_stalled.socket_drained();
    let inbound_activity = session.inbound_activity;
    let mut topic_aliases = session.topic_aliases;
    let response_router = session.response_router;
    let stats = session.stats;
    let mut inherited_qos2 = if session.resumed_session {
        InheritedQos2::NotSeen
    } else {
        InheritedQos2::Impossible
    };
    // Created once, not per iteration.
    let cancel_wait = cancel.cancelled();
    tokio::pin!(cancel_wait);
    // A frame read ahead of a re-authentication timeout, handled before anything else.
    let mut read_ahead = None;
    let mut answers = BrokerAnswers::new(control_tx);

    loop {
        // Do not put `#[cfg(test)]` on a `tokio::select!` arm — the macro rejects it.
        #[cfg(test)]
        let stub_exit = stub_exit_rx.recv();
        #[cfg(not(test))]
        let stub_exit = std::future::pending::<Option<()>>();

        tokio::select! {
            // Session end or shutdown drain done: stop consuming the read half.
            () = &mut cancel_wait => return ReadOutcome::Cancelled.into(),
            event = next_reauth_event(reauth), if reauth.is_some() && read_ahead.is_none() => {
                if let Some(state) = reauth.as_mut() {
                    // The broker's answer may have arrived while the timer ran out: read what
                    // is there first, so the answer is not lost to the timeout.
                    if matches!(event, reauth::Event::TimedOut)
                        && state.defer_timeout()
                        && let Some(frame) = framed.next().now_or_never()
                    {
                        read_ahead = Some(frame);
                        continue;
                    }
                    if let Err(end) = state.handle(event, control_tx).await {
                        return end;
                    }
                }
            }
            msg = stub_exit => {
                #[cfg(test)]
                {
                    if msg.is_some() {
                        return ReadOutcome::StubExit.into();
                    }
                    return ReadOutcome::PeerClosed.into();
                }
                #[cfg(not(test))]
                {
                    let _ = msg;
                    unreachable!("stub_exit is pending in release builds");
                }
            }
            frame = next_frame(&mut read_ahead, &mut framed, &handoff_stalled) => {
                handoff_stalled.reading();
                let mut pending = frame;
                for burst_idx in 0..read_burst {
                    // Anything else may wait or end the session: the PUBACKs before it go first.
                    if !matches!(pending, Some(Ok((DecodedFrame::Control(Packet::PublishAck(_)), _))))
                        && let Err(end) = answers.send_publish_acks().await
                    {
                        // The write task is gone, but a DISCONNECT the broker sent behind the
                        // PUBACKs still says why the connection ended (a takeover, a redirect).
                        if let Some(Ok((DecodedFrame::Control(packet @ Packet::Disconnect(_)), wire_len))) = pending {
                            return dispatch_control(packet, wire_len, &mut answers)
                                .await
                                .err()
                                .unwrap_or(end);
                        }
                        return end;
                    }
                    match pending {
                        None => return ReadOutcome::PeerClosed.into(),
                        Some(Err(error)) => return ReadEnd::decode(error),
                        Some(Ok((DecodedFrame::Publish(mut packet), _wire_len))) => {
                            inbound_activity.store(true, Ordering::Release);
                            if let Err(error) = topic_aliases.resolve(&mut packet) {
                                let reason = super::topic_alias::disconnect_reason(&error);
                                return ReadEnd::protocol(error, reason);
                            }
                            let reauth_waiting_since = reauth
                                .as_ref()
                                .is_some_and(Reauth::busy)
                                .then(tokio::time::Instant::now);
                            if let Err(end) = handle_inbound_publish(
                                packet,
                                &mut inherited_qos2,
                                &stats,
                                &response_router,
                                &handoff,
                                control_tx,
                                acks,
                                &cancel,
                                &handoff_stalled,
                                &inbound_activity,
                            )
                            .await
                            {
                                return end;
                            }
                            // Time spent on a full inbound sink is not the broker's delay.
                            if let (Some(since), Some(state)) = (reauth_waiting_since, reauth.as_mut()) {
                                state.extend_deadline(since.elapsed());
                            }
                        }
                        Some(Ok((DecodedFrame::Control(Packet::Auth(auth)), _wire_len))) if reauth.is_some() => {
                            inbound_activity.store(true, Ordering::Release);
                            if let Some(state) = reauth.as_mut()
                                && let Err(end) = state.on_broker_auth(auth)
                            {
                                return end;
                            }
                        }
                        Some(Ok((DecodedFrame::Control(packet), wire_len))) => {
                            inbound_activity.store(true, Ordering::Release);
                            if let Err(end) = dispatch_control(packet, wire_len, &mut answers).await {
                                return end;
                            }
                        }
                    }

                    if cancel.is_cancelled() {
                        let _ = answers.send_publish_acks().await;
                        return ReadOutcome::Cancelled.into();
                    }
                    if burst_idx + 1 == read_burst {
                        break;
                    }
                    // Drain already-buffered frames without awaiting another socket read.
                    // When it is empty, `next_frame` marks it read dry.
                    match framed.next().now_or_never() {
                        Some(next) => pending = next,
                        None => break,
                    }
                }
                // Only now: nothing more is buffered, so a broker that waits for these PUBACKs
                // before it sends more (its window is full) gets them without delay.
                if let Err(end) = answers.send_publish_acks().await {
                    return end;
                }
                if acks.send(control_tx).await.is_err() {
                    return ReadOutcome::WriteTaskGone.into();
                }
            }
        }
    }
}

/// PUBACKs of accepted messages, written at the end of each read burst.
///
/// Never held past the burst (until more data arrives, or for a timer): a broker that keeps
/// fewer deliveries in flight than the client's Receive Maximum allows (EMQX's `max_inflight`
/// defaults to 32) would stop and wait for them, and both sides would wait.
///
/// Handing each one to the write task woke it once per message; with the consumer woken for
/// the same message, two runnable tasks made Tokio wake a second worker thread. When messages
/// arrive one at a time (a broker writing each delivery on its own) that was the largest cost
/// of inbound QoS 1. When the shared writer is free, the read task now writes the burst's
/// PUBACKs itself; when the write task holds it, they wait in the writer's
/// [`PendingAcks`](crate::connection::write::PendingAcks) queue, and the write task gets one
/// [`ControlMessage::AcksPending`] when the queue was empty (it is awake then, so the hand-over
/// costs no extra wake-up). Whoever holds the writer feeds the queue before newer PUBACKs, so
/// they leave in order ([MQTT-4.6.0-2]).
pub(crate) struct AcksOut<W> {
    ids: Vec<NonZeroU16>,
    writer: SharedWriter<W>,
    counter: Option<Arc<AtomicUsize>>,
    /// The client's Receive Maximum: how many PUBACKs the broker may be owed ([MQTT-3.3.4-9]).
    window: usize,
}

impl<W: AsyncWrite + Unpin + Send + 'static> AcksOut<W> {
    fn hold(&mut self, packet_id: NonZeroU16) {
        self.ids.push(packet_id);
    }

    /// Whether the broker is owed as many PUBACKs as the client's Receive Maximum allows, so
    /// that it must not send another QoS 1 PUBLISH. Those held here or queued for the write
    /// task have not left the client; once in the write buffer one counts as sent, so this
    /// can only undercount what the broker is owed.
    fn window_full(&self) -> bool {
        self.ids.len() + self.writer.pending_acks().len() >= self.window
    }

    /// Writes the held PUBACKs, or queues them for the write task if it holds the writer.
    async fn send(&mut self, control_tx: &mpsc::Sender<ControlMessage>) -> Result<(), ()> {
        match self.write_now() {
            Written::All => Ok(()),
            Written::Buffered => control_tx.send(ControlMessage::FlushWrites).await.map_err(|_| ()),
            Written::WriterBusy => {
                if self.writer.pending_acks().push(&mut self.ids) {
                    control_tx.send(ControlMessage::AcksPending).await.map_err(|_| ())?;
                }
                Ok(())
            }
            Written::Refused => {
                self.writer.pending_acks().push(&mut self.ids);
                control_tx.send(ControlMessage::AcksPending).await.map_err(|_| ())
            }
        }
    }

    /// On exit: like [`Self::send`] without waiting. The write task's drain feeds the queue
    /// once this task has ended, even without [`ControlMessage::AcksPending`].
    fn send_now(&mut self, control_tx: &mpsc::Sender<ControlMessage>) {
        match self.write_now() {
            Written::All => {}
            Written::Buffered => {
                let _ = control_tx.try_send(ControlMessage::FlushWrites);
            }
            Written::WriterBusy | Written::Refused => {
                self.writer.pending_acks().push(&mut self.ids);
                let _ = control_tx.try_send(ControlMessage::AcksPending);
            }
        }
    }

    /// Encodes the queued and then the held PUBACKs into the shared writer and flushes once,
    /// without waiting.
    fn write_now(&mut self) -> Written {
        if self.ids.is_empty() {
            return Written::All;
        }
        let Ok(mut writer) = self.writer.try_lock() else {
            return Written::WriterBusy;
        };
        write_held(
            &mut self.ids,
            &mut writer,
            self.writer.pending_acks(),
            self.counter.as_ref(),
        )
    }
}

/// Encodes the queued and then the held PUBACKs into the writer and flushes once, without
/// waiting.
fn write_held<W: AsyncWrite + Unpin + Send + 'static>(
    ids: &mut Vec<NonZeroU16>,
    writer: &mut tokio_util::codec::FramedWrite<W, V5Codec>,
    pending: &crate::connection::write::PendingAcks,
    counter: Option<&Arc<AtomicUsize>>,
) -> Written {
    if pending.is_closed() {
        // The write task sent its last DISCONNECT: nothing may follow it, and the broker
        // redelivers what goes unacknowledged.
        ids.clear();
        return Written::All;
    }
    // Older PUBACKs queued while the write task held the writer go first.
    if pending.feed(writer, counter).is_err() {
        return Written::Refused;
    }
    let mut fed = 0;
    for &packet_id in ids.iter() {
        if feed_inbound_publish_ack(writer, packet_id, counter).is_err() {
            break;
        }
        fed += 1;
    }
    ids.drain(..fed);
    if !ids.is_empty() {
        // The encoder refused a PUBACK (a broker Maximum Packet Size below 4 bytes). The write
        // task, which owns the session's outcome, meets the same error and ends the connection.
        return Written::Refused;
    }
    match writer.flush().now_or_never() {
        Some(Ok(())) => Written::All,
        // A failed flush leaves the unsent bytes in the buffer: the write task's flush reports
        // the error and ends the connection.
        Some(Err(_)) | None => Written::Buffered,
    }
}

/// The broker's half of the connection, marking `activity` whenever bytes arrive.
///
/// The keep-alive watchdog takes any inbound traffic as proof the broker is alive. Marking
/// only decoded packets missed a PUBLISH larger than the link carries in a Keep Alive: the
/// PINGRESP queued behind it came too late, and the client closed a connection that was busy
/// delivering, again on every redelivery.
pub(crate) struct MarkActivity<R> {
    inner: R,
    activity: Arc<AtomicBool>,
}

impl<R> MarkActivity<R> {
    pub(crate) fn new(inner: R, activity: Arc<AtomicBool>) -> Self {
        Self { inner, activity }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for MarkActivity<R> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let filled = buf.filled().len();
        let polled = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
        // Load first: the write task clears the flag once per Keep Alive tick, so a store per
        // read would only keep moving the cache line between the two tasks.
        if buf.filled().len() > filled && !self.activity.load(Ordering::Relaxed) {
            // Release pairs with the write task's AcqRel swap.
            self.activity.store(true, Ordering::Release);
        }
        polled
    }
}

/// Writes pass through: the WebSocket transports mark activity on the stream below the
/// WebSocket layer, which reads and writes the same stream.
impl<W: AsyncWrite + Unpin> AsyncWrite for MarkActivity<W> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// What [`AcksOut::write_now`] managed.
enum Written {
    /// Written (or nothing was held).
    All,
    /// Encoded, but the socket is full or the flush failed: the write task has to flush.
    Buffered,
    /// The write task holds the writer: the held ones are queued for it.
    WriterBusy,
    /// The encoder refused a PUBACK: the rest are queued, and the write task, which meets the
    /// same error, is told even when the queue was not empty.
    Refused,
}

/// `packet` must already have its Topic Alias resolved.
#[allow(clippy::too_many_arguments, reason = "hot path: borrows instead of a context struct")]
async fn handle_inbound_publish<H: InboundSink, W: AsyncWrite + Unpin + Send + 'static>(
    packet: PublishPacket,
    inherited_qos2: &mut InheritedQos2,
    stats: &crate::stats::Stats,
    response_router: &crate::request::ResponseRouter,
    handoff: &H,
    control_tx: &mpsc::Sender<ControlMessage>,
    acks: &mut AcksOut<W>,
    cancel: &StopSignal,
    handoff_stalled: &HandoffStall,
    inbound_activity: &AtomicBool,
) -> Result<(), ReadEnd> {
    if packet.meta.qos == QoS::ExactlyOnce && *inherited_qos2 != InheritedQos2::Impossible {
        return refuse_inherited_qos2_publish(control_tx, &packet, inherited_qos2).await;
    }
    let puback_id =
        inbound_publish_policy(&packet).map_err(|error| ReadEnd::protocol(error, DisconnectReason::ProtocolError))?;
    // A QoS 1 PUBLISH while the broker is owed the Receive Maximum of PUBACKs: it broke
    // [MQTT-3.3.4-9]. This one is neither delivered nor acknowledged.
    if puback_id.is_some() && acks.window_full() {
        return Err(ReadEnd::protocol(
            ProtocolError::ReceiveMaximumExceeded,
            DisconnectReason::ReceiveMaximumExceeded,
        ));
    }
    // Counted once it is taken: a refused PUBLISH is not received.
    stats.publish_received(packet.meta.qos, packet.meta.dup);
    // A response to a pending request goes to that request; everything else awaits handoff
    // accept before PUBACK, while the write task stays independent.
    if let Some(message) = response_router.route(InboundMessage::from(packet)) {
        accept_publish_preferring_completed_push(
            handoff,
            message,
            control_tx,
            acks,
            stats,
            cancel,
            handoff_stalled,
            inbound_activity,
        )
        .await?;
    }
    // PUBACK only after successful handoff accept (enqueue-before-ack); written with the burst.
    if let Some(packet_id) = puback_id {
        acks.hold(packet_id);
    }
    Ok(())
}

/// Ends a [`HandoffStall`] wait when dropped, also on the cancel and cut-off paths.
#[must_use = "the wait ends when the guard is dropped"]
pub(crate) struct HandoffStallGuard<'a> {
    stall: &'a HandoffStall,
}

impl Drop for HandoffStallGuard<'_> {
    fn drop(&mut self) {
        self.stall.end();
    }
}

/// The read task waiting on a full inbound handoff, or busy (an inline handler, a backlog) so
/// that it does not read the socket: the client, not the broker, is then the bottleneck, and
/// the write task's watchdogs must not blame the broker for it.
#[derive(Debug, Default)]
pub(crate) struct HandoffStall {
    /// Set while the read task waits (the PINGRESP watchdog looks at this).
    pub(crate) stalled: AtomicBool,
    /// Counts each start and end of a wait, so the ack watchdog also sees a wait that began
    /// and ended between two of its looks.
    events: std::sync::atomic::AtomicU32,
    /// Set while the read task has read all the socket held and waits for more.
    reading_idle: AtomicBool,
    /// Counts the times the read task found the socket drained.
    drained: std::sync::atomic::AtomicU32,
}

impl HandoffStall {
    /// Starts a wait, which lasts until the guard is dropped.
    pub(crate) fn begin(&self) -> HandoffStallGuard<'_> {
        self.stalled.store(true, Ordering::Release);
        self.events.fetch_add(1, Ordering::Release);
        HandoffStallGuard { stall: self }
    }

    fn end(&self) {
        // Counted before the flag drops: a watchdog that reads the flag first and then the count
        // sees a wait that just ended either way.
        self.events.fetch_add(1, Ordering::Release);
        self.stalled.store(false, Ordering::Release);
    }

    /// Whether the read task waits right now. Acquire pairs with the Release in
    /// [`Self::begin`]: seen late, a stall would let the PINGRESP watchdog fire.
    pub(crate) fn is_stalled(&self) -> bool {
        self.stalled.load(Ordering::Acquire)
    }

    /// Starts and ends of waits so far.
    pub(crate) fn events(&self) -> u32 {
        self.events.load(Ordering::Acquire)
    }

    /// The read task took a frame and handles what follows: not reading the socket meanwhile.
    pub(crate) fn reading(&self) {
        self.reading_idle.store(false, Ordering::Relaxed);
    }

    /// The read task read all the socket held: whatever the broker sent was read.
    pub(crate) fn socket_drained(&self) {
        self.drained.fetch_add(1, Ordering::Release);
        self.reading_idle.store(true, Ordering::Release);
    }

    /// Whether the read task waits for the socket right now, and how often it found it drained.
    pub(crate) fn reading_state(&self) -> (bool, u32) {
        (
            self.reading_idle.load(Ordering::Acquire),
            self.drained.load(Ordering::Acquire),
        )
    }
}

/// Awaits handoff push, preferring a *completed* accept over cut-off when both are ready.
///
/// `biased` + [`InboundSink::send`] first: if the sink already accepted and cancel/shutdown is
/// also ready in the same poll, we still report the accept so the caller can
/// enqueue PUBACK. Cut-off still wins while `send` is pending on a full handoff.
///
/// While the handoff is full, `handoff_stalled` is held so the write task's watchdogs do not
/// blame the broker; after a stalled accept `inbound_activity` is set once, as catch-up grace
/// for replies still buffered.
#[allow(clippy::too_many_arguments, reason = "hot path: borrows instead of a context struct")]
async fn accept_publish_preferring_completed_push<H: InboundSink, W: AsyncWrite + Unpin + Send + 'static>(
    handoff: &H,
    message: InboundMessage,
    control_tx: &mpsc::Sender<ControlMessage>,
    acks: &mut AcksOut<W>,
    stats: &crate::stats::Stats,
    cancel: &StopSignal,
    handoff_stalled: &HandoffStall,
    inbound_activity: &AtomicBool,
) -> Result<(), ReadEnd> {
    match handoff.try_send(message) {
        Ok(()) => Ok(()),
        Err(InboundTrySendError::Closed(_)) => Err(ReadOutcome::InboundSinkClosed.into()),
        Err(InboundTrySendError::Full(message)) => {
            // The wait can be long: let the broker have the PUBACKs it is owed meanwhile.
            if acks.send(control_tx).await.is_err() {
                // The connection is going down, which is no reason to stop the driver the way a
                // closed sink is.
                return Err(ReadOutcome::WriteTaskGone.into());
            }
            let _stall_guard = handoff_stalled.begin();
            let _stall_timer = stats.handoff_stall();
            tokio::select! {
                biased;
                result = handoff.send(message) => result.map_err(|_| ReadOutcome::InboundSinkClosed)?,
                () = cancel.cancelled() => return Err(ReadOutcome::Cancelled.into()),
            }
            inbound_activity.store(true, Ordering::Release);
            Ok(())
        }
    }
}

/// What an inbound QoS 2 PUBLISH meets on this connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InheritedQos2 {
    /// A new session: the broker cannot hold QoS 2 state for it, so it is a Protocol Error.
    Impossible,
    /// A resumed session, no QoS 2 PUBLISH refused yet.
    NotSeen,
    /// A resumed session whose first refusal was logged as a warning.
    Warned,
}

/// A QoS 2 PUBLISH on a resumed session comes from state this client did not create: a QoS 2
/// subscription or an unfinished delivery another client left under this Client Identifier,
/// which the broker resends on every connection ([MQTT-4.4.0-1]). PUBREC 0x83 refuses the
/// message and ends its exchange (§4.3.3); a DISCONNECT would only bring it back on the next
/// connection, for ever. On a new session the broker cannot have one: that stays a Protocol
/// Error.
async fn refuse_inherited_qos2_publish(
    control_tx: &mpsc::Sender<ControlMessage>,
    packet: &PublishPacket,
    inherited_qos2: &mut InheritedQos2,
) -> Result<(), ReadEnd> {
    let Some(packet_id) = packet.meta.packet_id else {
        let error = ProtocolError::Violation("QoS 2 PUBLISH missing packet identifier".into());
        return Err(ReadEnd::protocol(error, DisconnectReason::ProtocolError));
    };
    // A QoS 2 subscription sends one per message: the first warns, the rest would flood the log.
    if *inherited_qos2 == InheritedQos2::NotSeen {
        *inherited_qos2 = InheritedQos2::Warned;
        tracing::warn!(
            packet_id,
            "refusing QoS 2 PUBLISHes of the resumed session; they come from another client's state \
             under this Client Identifier, which one connection with clean_start(true) clears"
        );
    } else {
        tracing::debug!(packet_id, "refusing a QoS 2 PUBLISH of the resumed session");
    }
    let refusal = PublishAck {
        packet_id,
        reason_code: PublishAckReason::ImplementationSpecificError,
        properties: Default::default(),
        reason_string: None,
    };
    send_ack(control_tx, ControlMessage::RefuseQos2(Packet::PublishReceived(refusal))).await
}

/// Hands an acknowledgement to the write task, waiting only while the channel is full.
///
/// `Sender::send` takes a unit of Tokio's cooperative budget even with room in the channel, and
/// tasks woken through the LIFO slot (write task, then the publisher awaiting the PUBACK) share
/// this task's budget. A burst of PUBACKs left the publisher too little to finish its window;
/// resuming it woke a second worker, which often moved the connection to another core.
async fn send_ack(control_tx: &mpsc::Sender<ControlMessage>, message: ControlMessage) -> Result<(), ReadEnd> {
    let sent = match control_tx.try_send(message) {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Full(message)) => control_tx.send(message).await.is_ok(),
        Err(mpsc::error::TrySendError::Closed(_)) => false,
    };
    if sent {
        Ok(())
    } else {
        Err(ReadOutcome::WriteTaskGone.into())
    }
}

/// The broker's answers (PUBACK, SUBACK, …) on their way to the write task, no more than
/// [`CONTROL_QUEUE_BYTES`] of them queued at a time.
struct BrokerAnswers<'a> {
    control_tx: &'a mpsc::Sender<ControlMessage>,
    /// PUBACKs of the current burst, handed over together, and their size.
    publish_acks: Vec<PublishAck>,
    publish_acks_bytes: usize,
    /// Size of each message queued, oldest first, and their sum. Messages queued past
    /// this struct (`AcksPending`, …) make it keep as many handled ones, never forget a queued one.
    queued: VecDeque<usize>,
    queued_bytes: usize,
}

impl<'a> BrokerAnswers<'a> {
    fn new(control_tx: &'a mpsc::Sender<ControlMessage>) -> Self {
        Self {
            control_tx,
            publish_acks: Vec::new(),
            publish_acks_bytes: 0,
            queued: VecDeque::new(),
            queued_bytes: 0,
        }
    }

    /// Keeps a PUBACK for the end of the burst, unless the burst has grown large.
    async fn hold(&mut self, ack: PublishAck, bytes: usize) -> Result<(), ReadEnd> {
        self.publish_acks.push(ack);
        self.publish_acks_bytes += bytes;
        if self.publish_acks_bytes > CONTROL_QUEUE_BYTES {
            self.send_publish_acks().await?;
        }
        Ok(())
    }

    /// Hands the PUBACKs read so far to the write task: one message for the burst, not one each.
    async fn send_publish_acks(&mut self) -> Result<(), ReadEnd> {
        let acks = &mut self.publish_acks;
        let message = match acks.len() {
            0 => return Ok(()),
            1 => ControlMessage::PublishAck(acks.remove(0)),
            // The next burst starts with room for as many.
            _ => ControlMessage::PublishAcks(std::mem::replace(acks, Vec::with_capacity(acks.len()))),
        };
        let bytes = std::mem::take(&mut self.publish_acks_bytes);
        self.send(message, bytes).await
    }

    /// Hands over one message, first waiting until the write task has handled enough older ones.
    async fn send(&mut self, message: ControlMessage, bytes: usize) -> Result<(), ReadEnd> {
        let channel = self.control_tx;
        self.keep_newest(channel.max_capacity() - channel.capacity());
        if self.queued_bytes + bytes > CONTROL_QUEUE_BYTES {
            while self.queued_bytes + bytes > CONTROL_QUEUE_BYTES && !self.queued.is_empty() {
                self.keep_newest(self.queued.len() - 1);
            }
            // That many free slots: only the messages still counted are left in the channel. A
            // write task that is gone shows below.
            let _ = channel.reserve_many(channel.max_capacity() - self.queued.len()).await;
        }
        self.queued.push_back(bytes);
        self.queued_bytes += bytes;
        send_ack(channel, message).await
    }

    fn keep_newest(&mut self, count: usize) {
        while self.queued.len() > count {
            self.queued_bytes -= self.queued.pop_front().unwrap_or_default();
        }
    }
}

async fn dispatch_control(packet: Packet, wire_len: u32, answers: &mut BrokerAnswers<'_>) -> Result<(), ReadEnd> {
    // With what it takes decoded, or a flood of small PUBACKs would count for next to nothing.
    let bytes = wire_len as usize + size_of::<PublishAck>();
    match packet {
        Packet::PingResponse => Ok(()),
        Packet::Disconnect(disconnect) => {
            // [MQTT-3.14.2-2] forbids it from a server; the connection ends anyway, so the
            // value is only ignored and named for whoever debugs the broker.
            if let Some(seconds) = disconnect.session_expiry_interval {
                tracing::debug!(seconds, "ignoring Session Expiry Interval in broker DISCONNECT");
            }
            Err(ReadOutcome::BrokerDisconnect(Box::new(disconnect)).into())
        }
        Packet::SubscribeAck(ack) => answers.send(ControlMessage::SubscribeAck(ack), bytes).await,
        Packet::UnsubscribeAck(ack) => answers.send(ControlMessage::UnsubscribeAck(ack), bytes).await,
        Packet::PublishAck(ack) => answers.hold(ack, bytes).await,
        // This client holds no QoS 2 exchange: a PUBREL (one another client left in a resumed
        // session) gets PUBCOMP 0x92 Packet Identifier not found ([MQTT-4.3.3-11], §3.7.2.1).
        Packet::PublishRelease(release) => {
            tracing::debug!(
                packet_id = release.packet_id,
                "answering a PUBREL this client never asked for"
            );
            let complete = PubRelComp {
                packet_id: release.packet_id,
                reason_code: PubRelCompReason::PacketIdNotFound,
                properties: Default::default(),
                reason_string: None,
            };
            answers
                .send(ControlMessage::RefuseQos2(Packet::PublishComplete(complete)), bytes)
                .await
        }
        // PUBREC and PUBCOMP answer a QoS 2 PUBLISH or PUBREL, which this client never sends.
        Packet::PublishReceived(_) | Packet::PublishComplete(_) => Err(ReadEnd::protocol(
            ProtocolError::Violation("QoS 2 control packets are not supported".into()),
            DisconnectReason::ProtocolError,
        )),
        // Without an Authentication Method in CONNECT the broker must not send AUTH
        // ([MQTT-4.12.0-6], §3.15): a Protocol Error, as before the CONNACK.
        Packet::Auth(_) => Err(ReadEnd::protocol(
            ProtocolError::Violation("AUTH without an Authentication Method in CONNECT".into()),
            DisconnectReason::ProtocolError,
        )),
        other => {
            let error = ProtocolError::Violation(detail!(
                "unexpected control packet on connected session: {:?}",
                other.packet_type()
            ));
            Err(ReadEnd::protocol(error, DisconnectReason::ProtocolError))
        }
    }
}

/// The next frame. Has it to wait for the socket, it marks the socket read dry first: the
/// watchdogs then do not take a waiting read task for a busy one, also after a burst that ended
/// on the batch limit.
async fn next_frame<S: Stream + Unpin>(
    read_ahead: &mut Option<Option<S::Item>>,
    framed: &mut S,
    handoff_stalled: &HandoffStall,
) -> Option<S::Item> {
    if let Some(frame) = read_ahead.take() {
        return frame;
    }
    let mut marked = false;
    std::future::poll_fn(|cx| {
        let polled = framed.poll_next_unpin(cx);
        // A spent cooperative budget stops the read too, with bytes still waiting.
        if polled.is_pending() && !marked && tokio::task::coop::has_budget_remaining() {
            marked = true;
            handoff_stalled.socket_drained();
        }
        polled
    })
    .await
}

/// The next re-authentication event; never, without an authenticator.
async fn next_reauth_event(reauth: &mut Option<Reauth>) -> reauth::Event {
    match reauth {
        Some(state) => state.next_event().await,
        None => std::future::pending().await,
    }
}

fn map_decode_error(error: DecodeError) -> ReadOutcome {
    match error {
        DecodeError::Io(failure) => ReadOutcome::Transport(TransportError::Connection(failure)),
        other => ReadOutcome::Protocol(ProtocolError::Decode(crate::ErrorDetail::from_error(other))),
    }
}

#[cfg(test)]
mod tests {

    use bytes::Bytes;
    use bytestring::ByteString;
    use std::sync::atomic::AtomicBool;

    use tokio::sync::mpsc;

    use super::{AcksOut, ReadOutcome, StopSignal, accept_publish_preferring_completed_push};
    use crate::codec::{InboundMessage, QoS};

    fn sample_publish(payload: &'static [u8]) -> InboundMessage {
        InboundMessage {
            topic: ByteString::from("t"),
            payload: Bytes::from_static(payload),
            properties: Default::default(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            subscription_ids: Vec::new(),
        }
    }

    /// Nothing held, so the writer is never touched.
    fn no_acks() -> AcksOut<tokio::io::Sink> {
        AcksOut {
            ids: Vec::new(),
            writer: crate::connection::write::SharedWriter::new(tokio_util::codec::FramedWrite::new(
                tokio::io::sink(),
                crate::codec::V5Codec::with_max_packet_size(0),
            )),
            counter: None,
            window: usize::MAX,
        }
    }

    /// When shutdown is already cancelled and handoff has capacity, prefer a completed
    /// accept (so the caller can still PUBACK) over CutOff in the same poll.
    #[tokio::test]
    async fn completed_handoff_wins_over_precancelled_shutdown_notify() {
        let (tx, rx) = flume::bounded::<InboundMessage>(1);
        let shutdown_notify = StopSignal::new();
        shutdown_notify.cancel();
        let stalled = super::HandoffStall::default();
        let activity = AtomicBool::new(false);

        let outcome = accept_publish_preferring_completed_push(
            &tx,
            sample_publish(b"in"),
            &mpsc::channel(8).0,
            &mut no_acks(),
            &crate::stats::Stats::default(),
            &shutdown_notify,
            &stalled,
            &activity,
        )
        .await;
        assert!(outcome.is_ok());
        assert_eq!(&*rx.try_recv().expect("in flume").payload, b"in");
        assert!(!stalled.is_stalled());
        // Fast-path accept (not stalled) must not invent catch-up activity.
        assert!(!activity.load(std::sync::atomic::Ordering::Acquire));
    }

    /// stalled full handoff still allows cut-off (message never accepted).
    #[tokio::test]
    async fn cutoff_wins_while_handoff_send_is_pending() {
        let (tx, _rx) = flume::bounded::<InboundMessage>(1);
        tx.try_send(sample_publish(b"fill")).expect("fill");
        let shutdown_notify = StopSignal::new();
        let stalled = std::sync::Arc::new(super::HandoffStall::default());
        let activity = std::sync::Arc::new(AtomicBool::new(false));

        let push = tokio::spawn({
            let tx = tx.clone();
            let shutdown_notify = shutdown_notify.clone();
            let stalled = std::sync::Arc::clone(&stalled);
            let activity = std::sync::Arc::clone(&activity);
            async move {
                accept_publish_preferring_completed_push(
                    &tx,
                    sample_publish(b"stall"),
                    &mpsc::channel(8).0,
                    &mut no_acks(),
                    &crate::stats::Stats::default(),
                    &shutdown_notify,
                    &stalled,
                    &activity,
                )
                .await
            }
        });
        // Allow the send to park on the full handoff before we cut off.
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        assert!(stalled.is_stalled());
        shutdown_notify.cancel();

        let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), push)
            .await
            .expect("cutoff timeout")
            .expect("join");
        assert_eq!(outcome.expect_err("cut off").outcome, ReadOutcome::Cancelled);
        assert!(!stalled.is_stalled());
        assert!(!activity.load(std::sync::atomic::Ordering::Acquire));
    }

    /// After a stalled accept, catch-up grace marks inbound activity so the ping watchdog
    /// does not race the unread socket buffer.
    #[tokio::test]
    async fn stalled_accept_sets_inbound_activity_catchup_grace() {
        let (tx, rx) = flume::bounded::<InboundMessage>(1);
        tx.try_send(sample_publish(b"fill")).expect("fill");
        let shutdown_notify = StopSignal::new();
        let stalled = std::sync::Arc::new(super::HandoffStall::default());
        let activity = std::sync::Arc::new(AtomicBool::new(false));

        let push = tokio::spawn({
            let tx = tx.clone();
            let shutdown_notify = shutdown_notify.clone();
            let stalled = std::sync::Arc::clone(&stalled);
            let activity = std::sync::Arc::clone(&activity);
            async move {
                accept_publish_preferring_completed_push(
                    &tx,
                    sample_publish(b"stall"),
                    &mpsc::channel(8).0,
                    &mut no_acks(),
                    &crate::stats::Stats::default(),
                    &shutdown_notify,
                    &stalled,
                    &activity,
                )
                .await
            }
        });
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        assert!(stalled.is_stalled());

        let _ = rx.try_recv().expect("drain fill");
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(2), push)
            .await
            .expect("accept timeout")
            .expect("join");
        assert!(outcome.is_ok());
        assert!(!stalled.is_stalled());
        assert!(activity.load(std::sync::atomic::Ordering::Acquire));
    }

    /// A socket that refuses every write.
    struct BrokenSocket;

    impl tokio::io::AsyncWrite for BrokenSocket {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            _: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    fn acks_on<W: tokio::io::AsyncWrite>(socket: W, max_packet_size: u32) -> AcksOut<W> {
        let mut codec = crate::codec::V5Codec::with_max_packet_size(0);
        codec.set_max_outbound_size(max_packet_size);
        AcksOut {
            ids: vec![
                std::num::NonZeroU16::new(1).unwrap(),
                std::num::NonZeroU16::new(2).unwrap(),
            ],
            writer: crate::connection::write::SharedWriter::new(tokio_util::codec::FramedWrite::new(socket, codec)),
            counter: None,
            window: usize::MAX,
        }
    }

    /// A write task that ended while the sink is full (the connection broke under a slow
    /// consumer) is a lost connection, not a closed sink: the driver reconnects instead of
    /// stopping with `InboundSinkClosed`.
    #[tokio::test]
    async fn write_task_gone_while_the_sink_is_full_is_no_closed_sink() {
        let (tx, _rx) = flume::bounded::<InboundMessage>(1);
        tx.try_send(sample_publish(b"fill")).expect("fill");
        let mut acks = acks_on(tokio::io::sink(), 0);
        let writer = acks.writer.clone();
        let _held = writer.lock().await; // the PUBACKs must go to the write task
        let (control_tx, control_rx) = mpsc::channel(8);
        drop(control_rx); // the write task has ended

        let outcome = accept_publish_preferring_completed_push(
            &tx,
            sample_publish(b"next"),
            &control_tx,
            &mut acks,
            &crate::stats::Stats::default(),
            &StopSignal::new(),
            &super::HandoffStall::default(),
            &AtomicBool::new(false),
        )
        .await;
        assert_eq!(outcome.expect_err("cut off").outcome, ReadOutcome::WriteTaskGone);
        assert!(!tx.is_disconnected(), "the application's sink is open");
    }

    /// The broker is owed the Receive Maximum of PUBACKs once that many are held here or
    /// queued for the write task ([MQTT-3.3.4-9]); written ones no longer count.
    #[tokio::test]
    async fn the_window_counts_pubacks_not_yet_written() {
        let mut acks = acks_on(tokio::io::sink(), 0);
        acks.window = 3;
        assert!(!acks.window_full(), "two held");
        acks.hold(std::num::NonZeroU16::new(3).unwrap());
        assert!(acks.window_full(), "three held");

        let writer = acks.writer.clone();
        let (control_tx, _control_rx) = mpsc::channel(8);
        let held = writer.lock().await;
        acks.send(&control_tx).await.expect("queued while the writer is taken");
        assert_eq!(writer.pending_acks().len(), 3);
        assert!(acks.window_full(), "queued for the write task, not sent");
        drop(held);
        acks.hold(std::num::NonZeroU16::new(4).unwrap());
        acks.send(&control_tx).await.expect("written");
        assert!(!acks.window_full(), "all written");
    }

    /// A failed flush is not a written PUBACK: the write task flushes again and meets the error.
    #[tokio::test]
    async fn failed_flush_goes_to_the_write_task() {
        let mut acks = acks_on(BrokenSocket, 0);
        let (control_tx, mut control_rx) = mpsc::channel(8);
        acks.send(&control_tx).await.expect("control channel open");
        assert!(matches!(control_rx.try_recv(), Ok(super::ControlMessage::FlushWrites)));
        assert_eq!(
            acks.writer.lock().await.write_buffer().len(),
            8,
            "both PUBACKs still buffered"
        );
    }

    /// Once the write task sent its last DISCONNECT, the read task writes no PUBACK after it
    /// ([MQTT-3.14.4-1]); the broker redelivers what goes unacknowledged.
    #[tokio::test]
    async fn no_puback_after_the_last_disconnect() {
        let mut acks = acks_on(tokio::io::sink(), 0);
        acks.writer.pending_acks().close();
        let (control_tx, mut control_rx) = mpsc::channel(8);
        acks.send(&control_tx).await.expect("control channel open");
        assert!(control_rx.try_recv().is_err(), "nothing for the write task");
        assert!(acks.ids.is_empty());
        assert!(acks.writer.lock().await.write_buffer().is_empty(), "nothing written");
    }

    /// A PUBACK the encoder refuses goes to the write task, which ends the connection with that
    /// error instead of the broker never hearing of the message.
    #[tokio::test]
    async fn refused_puback_goes_to_the_write_task() {
        let mut acks = acks_on(tokio::io::sink(), 3);
        let (control_tx, mut control_rx) = mpsc::channel(8);
        acks.send(&control_tx).await.expect("control channel open");
        assert!(matches!(control_rx.try_recv(), Ok(super::ControlMessage::AcksPending)));
        let queued: Vec<u16> = acks
            .writer
            .pending_acks()
            .snapshot()
            .iter()
            .map(|id| id.get())
            .collect();
        assert_eq!(queued, [1, 2]);
        assert!(acks.ids.is_empty());
    }

    /// A burst of acknowledgements leaves the cooperative budget (128 per poll) to the tasks
    /// that run after the read task; `Sender::send` would stop at the 129th.
    #[tokio::test]
    async fn acknowledgements_do_not_use_the_cooperative_budget() {
        use futures_util::FutureExt;

        let (control_tx, control_rx) = mpsc::channel(256);
        // A task of its own, like the read task: polled with a cooperative budget.
        tokio::spawn(async move {
            for sent in 0..200 {
                let outcome = super::send_ack(&control_tx, super::ControlMessage::FlushWrites).now_or_never();
                assert!(matches!(outcome, Some(Ok(()))), "acknowledgement {sent} waited");
            }
        })
        .await
        .expect("burst");
        assert_eq!(control_rx.len(), 200);
    }

    /// A read that stops because the task used up its cooperative budget is no socket read dry:
    /// the bytes still wait, and an ack watchdog taking it for one blames the broker for an answer
    /// the client has not read.
    #[tokio::test]
    async fn a_spent_budget_does_not_mark_the_socket_read_dry() {
        use futures_util::FutureExt;
        use tokio::io::AsyncWriteExt;
        use tokio_util::codec::{BytesCodec, FramedRead};

        let (mut broker, client) = tokio::io::duplex(64);
        broker.write_all(b"waiting").await.expect("write");
        let stall = super::HandoffStall::default();
        let mut framed = FramedRead::new(client, BytesCodec::new());
        // A task of its own, like the read task: polled with a cooperative budget.
        tokio::spawn(async move {
            let mut read_ahead = None;
            let mut frame = Box::pin(super::next_frame(&mut read_ahead, &mut framed, &stall));
            std::future::poll_fn(|cx| {
                while let std::task::Poll::Ready(unit) = tokio::task::coop::poll_proceed(cx) {
                    unit.made_progress();
                }
                assert!(frame.as_mut().poll(cx).is_pending(), "read with a spent budget");
                std::task::Poll::Ready(())
            })
            .await;
            assert!(frame.await.is_some(), "the bytes are read on the next poll");
            assert_eq!(stall.reading_state().1, 0, "marked read dry");
            let empty = super::next_frame(&mut read_ahead, &mut framed, &stall).now_or_never();
            assert!(empty.is_none(), "nothing left to read");
            assert_eq!(stall.reading_state().1, 1, "an empty socket is read dry");
        })
        .await
        .expect("read task");
    }

    fn puback() -> crate::codec::PublishAck {
        crate::codec::PublishAck {
            packet_id: std::num::NonZeroU16::MIN,
            reason_code: crate::codec::PublishAckReason::Success,
            properties: Default::default(),
            reason_string: None,
        }
    }

    /// Answers the write task has handled no longer count, although the channel is never empty:
    /// counting on, a busy connection would one day wait for the write task and stall.
    #[tokio::test]
    async fn handled_answers_leave_the_byte_limit() {
        use futures_util::FutureExt;

        let (control_tx, mut control_rx) = mpsc::channel(8);
        let mut answers = super::BrokerAnswers::new(&control_tx);
        let quarter = super::CONTROL_QUEUE_BYTES / 4;
        for sent in 0..20 {
            answers.hold(puback(), quarter).await.expect("held");
            let handed_over = answers.send_publish_acks().now_or_never();
            assert!(matches!(handed_over, Some(Ok(()))), "message {sent} waited");
            if sent > 0 {
                control_rx.try_recv().expect("the write task is one behind");
            }
        }
        // One is queued; three more fit, the next waits for the oldest.
        for _ in 0..3 {
            answers.hold(puback(), quarter).await.expect("held");
            answers.send_publish_acks().await.expect("fits");
        }
        answers.hold(puback(), quarter).await.expect("held");
        let waiting = answers.send_publish_acks();
        tokio::pin!(waiting);
        assert!(futures_util::poll!(waiting.as_mut()).is_pending(), "over the limit");
        control_rx.try_recv().expect("oldest");
        assert!(matches!(futures_util::poll!(waiting), std::task::Poll::Ready(Ok(()))));
    }

    /// PUBACKs kept for the end of a burst count too: 64 large ones would pass the limit together.
    #[tokio::test]
    async fn a_burst_of_large_pubacks_is_handed_over_early() {
        let (control_tx, mut control_rx) = mpsc::channel(8);
        let mut answers = super::BrokerAnswers::new(&control_tx);
        for _ in 0..3 {
            answers
                .hold(puback(), super::CONTROL_QUEUE_BYTES / 2)
                .await
                .expect("held");
        }
        assert!(matches!(control_rx.try_recv(), Ok(super::ControlMessage::PublishAcks(acks)) if acks.len() == 3));
        assert!(answers.publish_acks.is_empty());
    }

    /// A full channel still holds the read task back, and a closed one ends it.
    #[tokio::test]
    async fn acknowledgement_waits_for_room_in_a_full_channel() {
        let (control_tx, mut control_rx) = mpsc::channel(1);
        control_tx.try_send(super::ControlMessage::FlushWrites).expect("fill");

        let waiting = super::send_ack(&control_tx, super::ControlMessage::AcksPending);
        tokio::pin!(waiting);
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        assert!(matches!(
            control_rx.recv().await,
            Some(super::ControlMessage::FlushWrites)
        ));
        assert!(waiting.await.is_ok());
        assert!(matches!(
            control_rx.recv().await,
            Some(super::ControlMessage::AcksPending)
        ));

        drop(control_rx);
        let gone = super::send_ack(&control_tx, super::ControlMessage::FlushWrites).await;
        assert_eq!(gone.expect_err("closed").outcome, ReadOutcome::WriteTaskGone);
    }
}
