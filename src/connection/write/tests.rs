use super::acks::{app_error_from_write_outcome, fail_all_waiters};
use super::commands::{
    finish_publish_encode_error, send_request, validate_subscribe_request, validate_unsubscribe_request,
};
use super::*;
use crate::codec::PublishAck;
use crate::codec::{DisconnectReason, PublishAckReason, PublishDelivery, PublishMessage, QoS, V5Codec, encode_publish};
use crate::connection::ClientCommand;
use crate::connection::publish_reply;
use crate::connection::{ControlMessage, Generation};
use crate::error::ClientError;
use bytes::{Bytes, BytesMut};
use bytestring::ByteString;
use futures_util::StreamExt;
use nonzero_ext::nonzero;
use rstest::rstest;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWrite;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::codec::{FramedRead, FramedWrite};

mod lost;
mod publish;
mod requests;
mod restore;
mod shutdown;

/// Channels, cancel token, and shared registry for a write task spawned under test.
///
/// Every unit test below drives the write task through the same handles; only a few
/// [`WriteSession`] fields vary per test (see [`WriteSessionOverrides`]).
struct WriteTaskHandle {
    control_tx: mpsc::Sender<ControlMessage>,
    command_tx: mpsc::Sender<ClientCommand>,
    cancel: StopSignal,
    subscription_registry: Arc<RwLock<SubscriptionRegistry>>,
    join: JoinHandle<WriteOutcome>,
    /// Kept alive so `stub_exit_rx.recv()` does not resolve early (biased select in unit tests).
    _stub_tx: mpsc::Sender<()>,
    /// Queues inbound PUBACKs in the shared writer as the read task does when the writer is
    /// taken; `true` when the queue was empty.
    queue_acks: QueueAcks,
    /// Whether the write task closed the shared PUBACK queue (no PUBACK may follow its
    /// DISCONNECT).
    acks_closed: Box<dyn Fn() -> bool + Send + Sync>,
    /// The application's `shutdown()`.
    shutdown_notify: StopSignal,
    /// Held while the read task "runs" ([`WriteSessionOverrides::read_task_runs`]).
    _read_done: Option<oneshot::Sender<()>>,
}

type QueueAcks = Box<dyn Fn(&[u16]) -> bool + Send + Sync>;

impl WriteTaskHandle {
    /// What the read task does with PUBACKs while the write task holds the writer.
    fn queue_inbound_acks(&self, packet_ids: &[u16]) {
        if (self.queue_acks)(packet_ids) {
            self.control_tx
                .try_send(ControlMessage::AcksPending)
                .expect("AcksPending");
        }
    }
}

/// [`WriteSession`] fields that vary across write-task unit tests; everything else uses a
/// fixed skeleton (generation 1, 3600s keep-alive so the ping timer never fires within a
/// test, 2s graceful-disconnect timeout, no bench counter).
struct WriteSessionOverrides {
    max_qos: QoS,
    retain_available: bool,
    inflight_capacity: NonZeroU16,
    session_carry: Option<SessionCarry>,
    keep_alive: Duration,
    /// Remembered subscriptions, each granted by its own SUBSCRIBE, that this fresh session
    /// restores.
    restore: Vec<String>,
    /// The driver's `Connected` signal (see [`WriteSession::restore_ready`]).
    restore_ready: Option<oneshot::Sender<()>>,
    /// The read task's stall state, which the watchdogs read.
    handoff_stalled: Arc<crate::connection::read::HandoffStall>,
    /// Set when bytes leave a TLS or WebSocket layer (see [`BuffersWhole`]).
    socket_written: Option<Arc<AtomicBool>>,
    /// How long a SUBACK, PUBACK or UNSUBACK may take.
    ack_timeout: Duration,
    /// A read task that still runs, so a `shutdown()` drain waits for acknowledgements;
    /// otherwise it has ended.
    read_task_runs: bool,
}

impl Default for WriteSessionOverrides {
    fn default() -> Self {
        Self {
            max_qos: QoS::AtLeastOnce,
            retain_available: true,
            inflight_capacity: nonzero!(4u16),
            session_carry: None,
            keep_alive: Duration::from_secs(3600),
            restore: Vec::new(),
            restore_ready: None,
            handoff_stalled: Arc::default(),
            socket_written: None,
            ack_timeout: Duration::from_secs(30),
            read_task_runs: false,
        }
    }
}

const DUPLEX_BUFFER: usize = 4096;

/// In-memory byte pipe for write-task unit tests (task end framed for egress).
fn duplex_framed_write() -> (FramedWrite<tokio::io::DuplexStream, V5Codec>, tokio::io::DuplexStream) {
    let (task_end, peer_end) = tokio::io::duplex(DUPLEX_BUFFER);
    let framed = FramedWrite::new(task_end, V5Codec::with_max_packet_size(0));
    (framed, peer_end)
}

/// Spawns [`run`] over `framed` with a fresh set of test channels and a [`WriteSession`]
/// built from `overrides` (see [`WriteSessionOverrides::default`] for the shared skeleton).
///
/// No paired read task exists in these unit tests, so `read_done` is completed immediately
/// unless [`WriteSessionOverrides::read_task_runs`]. The read side counts as idle on a drained
/// socket, so a watchdog a test turns on is not excused by a read task that does not exist.
fn spawn_write_task<W>(framed: FramedWrite<W, V5Codec>, overrides: WriteSessionOverrides) -> WriteTaskHandle
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    overrides.handoff_stalled.socket_drained();
    let (control_tx, control_rx) = mpsc::channel(8);
    let (command_tx, command_rx) = mpsc::channel(8);
    let (stub_tx, stub_rx) = mpsc::channel(1);
    let shutdown_notify = StopSignal::new();
    let cancel = StopSignal::new();
    let (read_done_tx, read_done_rx) = oneshot::channel();
    let read_done = if overrides.read_task_runs {
        Some(read_done_tx)
    } else {
        let _ = read_done_tx.send(());
        None
    };
    let subscription_registry = Arc::new(RwLock::new(SubscriptionRegistry::default()));
    if !overrides.restore.is_empty() {
        let mut registry = subscription_registry.write().expect("registry");
        for filter in overrides.restore {
            registry.upsert(vec![(ByteString::from(filter), SubscriptionOptions::default())]);
        }
        registry.forget_answers();
    }

    let writer = SharedWriter::new(framed);
    let queue_writer = writer.clone();
    let closed_writer = writer.clone();
    let acks_closed = Box::new(move || closed_writer.pending_acks().is_closed());
    let queue_acks = Box::new(move |ids: &[u16]| {
        let mut ids = ids.iter().map(|&id| NonZeroU16::new(id).expect("nz")).collect();
        queue_writer.pending_acks().push(&mut ids)
    });
    let session = WriteSession {
        generation: Generation(1),
        keep_alive: overrides.keep_alive,
        subscription_registry: Arc::clone(&subscription_registry),
        cancel: cancel.clone(),
        shutdown_notify: shutdown_notify.clone(),
        shutdown_timeout: Duration::from_secs(2),
        max_qos: overrides.max_qos,
        retain_available: overrides.retain_available,
        handoff_stalled: overrides.handoff_stalled,
        inbound_activity: Arc::new(AtomicBool::new(false)),
        bench_inbound_publish_ack_counter: None,
        resumable: overrides.session_carry.is_some(),
        session_carry: overrides.session_carry,
        read_stop: StopSignal::new(),
        outbound_topic_aliases: 0,
        subscription_identifiers_available: true,
        filter_support: Default::default(),
        socket_written: overrides.socket_written,
        stats: Default::default(),
        ack_timeout: overrides.ack_timeout,
        ack_stall_timeout: None,
        will_on_drop: None,
        restore_ready: overrides.restore_ready,
        keep_alive_from: None,
    };
    let join = tokio::spawn(async move {
        let mut command_rx = command_rx;
        run(
            control_rx,
            &mut command_rx,
            stub_rx,
            writer,
            session,
            InflightPots::new(overrides.inflight_capacity),
            read_done_rx,
        )
        .await
    });

    WriteTaskHandle {
        control_tx,
        command_tx,
        cancel,
        subscription_registry,
        join,
        _stub_tx: stub_tx,
        queue_acks,
        acks_closed,
        shutdown_notify,
        _read_done: read_done,
    }
}

/// Counts the `poll_write` calls that reach the transport.
struct CountingWriter<W> {
    inner: W,
    writes: Arc<AtomicUsize>,
}

impl<W: AsyncWrite + Unpin> AsyncWrite for CountingWriter<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        self.writes.fetch_add(1, Ordering::Relaxed);
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// A transport whose close never completes (a TLS or WebSocket peer that stopped reading).
struct StalledClose<W>(W);

impl<W: AsyncWrite + Unpin> AsyncWrite for StalledClose<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Pending
    }
}

/// Records the largest slice one `poll_write` was handed: what the write buffer held.
struct LargestWrite<W> {
    inner: W,
    largest: Arc<AtomicUsize>,
}

impl<W: AsyncWrite + Unpin> AsyncWrite for LargestWrite<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        self.largest.fetch_max(buf.len(), Ordering::Relaxed);
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Takes every write whole into its own buffer, as TLS and WebSocket do, and moves it to the
/// socket below only in its flush, marking `written` as `MarkWritten` does.
struct BuffersWhole<S> {
    inner: S,
    pending: Vec<u8>,
    written: Arc<AtomicBool>,
}

impl<S: AsyncWrite + Unpin> AsyncWrite for BuffersWhole<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        self.pending.extend_from_slice(buf);
        std::task::Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        let this = &mut *self;
        while !this.pending.is_empty() {
            let n = std::task::ready!(Pin::new(&mut this.inner).poll_write(cx, &this.pending))?;
            this.pending.drain(..n);
            this.written.store(true, Ordering::Relaxed);
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::ready!(self.as_mut().poll_flush(cx))?;
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

fn subscribe_ack(packet_id: NonZeroU16) -> ControlMessage {
    ControlMessage::SubscribeAck {
        ack: crate::codec::SubscribeAck {
            packet_id,
            properties: Vec::new(),
            reason_string: None,
            status: vec![crate::codec::SubscribeAckReason::GrantedQos1],
        },
        generation: Generation(1),
    }
}

fn publish_ack(packet_id: NonZeroU16) -> ControlMessage {
    ControlMessage::PublishAck {
        ack: PublishAck {
            packet_id,
            reason_code: PublishAckReason::Success,
            properties: Vec::new(),
            reason_string: None,
        },
        generation: Generation(1),
    }
}

/// Session state for calling [`graceful_disconnect`] directly.
struct GracefulParts {
    control_rx: ControlReceiver,
    command_rx: CommandReceiver,
    _command_tx: crate::connection::CommandSender,
    waiters: SubUnsubWaiters,
    publish_waiters: PublishWaiters,
    inflight: InflightPots,
    registry: Arc<RwLock<SubscriptionRegistry>>,
    read_stop: StopSignal,
    pending_acks: PendingAcks,
}

impl GracefulParts {
    fn new(control_rx: ControlReceiver, window: NonZeroU16) -> Self {
        let (command_tx, command_rx) = mpsc::channel(8);
        Self {
            control_rx,
            command_rx,
            _command_tx: command_tx,
            waiters: SubUnsubWaiters::new(),
            publish_waiters: PublishWaiters::new(),
            inflight: InflightPots::new(window),
            registry: Arc::new(RwLock::new(SubscriptionRegistry::default())),
            read_stop: StopSignal::new(),
            pending_acks: PendingAcks::default(),
        }
    }

    /// A SUBSCRIBE of `t/1` on the wire; `None` once its caller gave up.
    fn subscribe(&mut self, caller: bool) -> (NonZeroU16, Option<oneshot::Receiver<SubscribeResult>>) {
        let packet_id = self.inflight.alloc_subscribe().expect("alloc subscribe");
        let (reply, reply_rx) = oneshot::channel();
        self.waiters.subscribe.insert(
            packet_id,
            PendingSubscribe::new(
                Some(reply),
                vec![(ByteString::from_static("t/1"), SubscriptionOptions::default())],
                None,
            ),
        );
        (packet_id, caller.then_some(reply_rx))
    }

    fn subscribed(&self) -> bool {
        self.registry
            .read()
            .expect("registry")
            .snapshot()
            .iter()
            .any(|(filter, _)| filter == "t/1")
    }

    async fn disconnect<W>(
        &mut self,
        framed: &mut FramedWrite<W, V5Codec>,
        flush_budget: Duration,
        read_done: oneshot::Receiver<()>,
    ) -> WriteOutcome
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        graceful_disconnect(
            framed,
            GracefulDisconnectCtx {
                control_rx: &mut self.control_rx,
                waiters: &mut self.waiters,
                publish_waiters: &mut self.publish_waiters,
                inflight: &mut self.inflight,
                ping: None,
                flush_budget,
                command_rx: &mut self.command_rx,
                publish_limits: BrokerPublishLimits {
                    max_qos: QoS::AtLeastOnce,
                    retain_available: true,
                },
                subscription_registry: &self.registry,
                generation: Generation(1),
                read_stop: &self.read_stop,
                pending_acks: &self.pending_acks,
                will_on_drop: None,
            },
            read_done,
        )
        .await
    }
}

type SubscribeResult = Result<crate::ack::SubscribeResponse, ClientError>;

/// A writer that takes nothing until `open_at`, then everything, keeping a copy.
struct OpensLater {
    open_at: Pin<Box<tokio::time::Sleep>>,
    written: Arc<std::sync::Mutex<Vec<u8>>>,
}

impl AsyncWrite for OpensLater {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::task::ready!(self.open_at.as_mut().poll(cx));
        self.written.lock().expect("written").extend_from_slice(buf);
        std::task::Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

/// Reason codes of the DISCONNECTs in `bytes`, in order.
fn disconnects_in(bytes: &[u8]) -> Vec<DisconnectReason> {
    use crate::codec::{DecodedFrame, Packet};
    use tokio_util::codec::Decoder;

    let mut codec = V5Codec::with_max_packet_size(0);
    let mut buf = BytesMut::from(bytes);
    let mut reasons = Vec::new();
    while let Ok(Some((frame, _))) = codec.decode(&mut buf) {
        if let DecodedFrame::Control(Packet::Disconnect(disconnect)) = frame {
            reasons.push(disconnect.reason_code);
        }
    }
    reasons
}

/// A publish of exactly the pipe's size: written, it fills the pipe until the peer reads.
fn pipe_filling_publish() -> PublishMessage {
    let delivery = PublishDelivery {
        dup: false,
        retain: false,
        qos: QoS::AtMostOnce,
        packet_id: None,
    };
    (DUPLEX_BUFFER - 16..DUPLEX_BUFFER)
        .map(|payload| PublishMessage {
            topic: ByteString::from_static("t"),
            payload: Bytes::from(vec![b'x'; payload]),
            properties: Default::default(),
        })
        .find(|message| {
            let mut buf = BytesMut::new();
            encode_publish(message, delivery, 0, &mut buf).expect("encode");
            buf.len() == DUPLEX_BUFFER
        })
        .expect("a publish of exactly the pipe size")
}

/// Packet names and DISCONNECT reasons the peer reads until the pipe goes quiet.
async fn frames_on(peer_end: tokio::io::DuplexStream) -> Vec<String> {
    use crate::codec::{DecodedFrame, Packet};

    let mut peer = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
    let mut frames = Vec::new();
    while let Ok(Some(Ok((frame, _)))) = timeout(Duration::from_secs(3), peer.next()).await {
        frames.push(match frame {
            DecodedFrame::Publish(_) => "PUBLISH".to_owned(),
            DecodedFrame::Control(Packet::PublishAck(ack)) => format!("PUBACK({})", ack.packet_id),
            DecodedFrame::Control(Packet::Disconnect(d)) => format!("DISCONNECT({:?})", d.reason_code),
            DecodedFrame::Control(Packet::Auth(_)) => "AUTH".to_owned(),
            DecodedFrame::Control(other) => format!("{:?}", other.packet_type()),
        });
    }
    frames
}

/// A carry for [`resend_carried`] tests.
fn carry_with(unacked: Vec<CarriedPublish>, unsent: Vec<PendingOutboundPublish>) -> SessionCarry {
    Arc::new(std::sync::Mutex::new(Carry {
        unacked,
        unsent: unsent.into(),
        ..Carry::default()
    }))
}

fn message_of(len: usize) -> PublishMessage {
    PublishMessage {
        topic: ByteString::from_static("t"),
        payload: Bytes::from(vec![b'x'; len]),
        properties: Default::default(),
    }
}

/// A writer whose flush hangs while the gate is closed: every flush after [`Self::close`],
/// only one with bytes to write after [`Self::close_writes`].
#[derive(Clone, Default)]
struct FlushGate(Arc<std::sync::Mutex<Gate>>);

#[derive(Default)]
struct Gate {
    writes_closed: bool,
    flushes_closed: bool,
    waker: Option<std::task::Waker>,
}

impl FlushGate {
    fn close(&self) {
        let mut gate = self.0.lock().expect("gate");
        gate.writes_closed = true;
        gate.flushes_closed = true;
    }

    fn close_writes(&self) {
        self.0.lock().expect("gate").writes_closed = true;
    }

    fn open(&self) {
        let waker = {
            let mut gate = self.0.lock().expect("gate");
            gate.writes_closed = false;
            gate.flushes_closed = false;
            gate.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn poll_gate(&self, closed: impl Fn(&Gate) -> bool, cx: &std::task::Context<'_>) -> std::task::Poll<()> {
        let mut gate = self.0.lock().expect("gate");
        if closed(&gate) {
            gate.waker = Some(cx.waker().clone());
            return std::task::Poll::Pending;
        }
        std::task::Poll::Ready(())
    }
}

impl AsyncWrite for FlushGate {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        self.poll_gate(|gate| gate.writes_closed, cx).map(|()| Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        self.poll_gate(|gate| gate.flushes_closed, cx).map(Ok)
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

/// Records whether the transport was closed (TLS close_notify, WebSocket Close).
struct ShutdownSeen<W> {
    inner: W,
    closed: Arc<AtomicBool>,
}

impl<W: AsyncWrite + Unpin> AsyncWrite for ShutdownSeen<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        self.closed.store(true, Ordering::Release);
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
