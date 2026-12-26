//! Duplex / MockIo unit tests for read/write I/O edge cases.
//!
//! These drive [`read::run`] / [`write::run`] over `tokio::io::duplex` or tiny
//! test-only mocks ([`StallWrite`], [`FailWrite`]) — no `TcpListener`.

use std::io;
use std::num::NonZeroU16;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use bytestring::ByteString;
use futures_util::{FutureExt, StreamExt};
use rstest::rstest;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::codec::{FramedRead, FramedWrite};

use crate::codec::{
    DecodedFrame, DisconnectReason, InboundMessage, Packet, PublishDelivery, PublishMessage, QoS, V5Codec,
    encode_publish,
};
use crate::connection::packet_id::InflightPots;
use crate::connection::read::{ReadOutcome, ReadSession};
use crate::connection::subscriptions::SubscriptionRegistry;
use crate::connection::write::{WriteOutcome, WriteSession};
use crate::connection::{ClientCommand, ControlMessage, Generation, PendingOutboundPublish, StopSignal};
use crate::error::{ProtocolError, TransportError};

/// Encoded QoS0 PUBLISH used as a multi-byte frame for split / reset tests.
fn sample_qos0_publish_wire() -> Bytes {
    let message = PublishMessage {
        topic: ByteString::from_static("io/mock"),
        payload: Bytes::from_static(b"partial-payload"),
        properties: Default::default(),
    };
    let delivery = PublishDelivery {
        dup: false,
        retain: false,
        qos: QoS::AtMostOnce,
        packet_id: None,
    };
    let mut buf = BytesMut::new();
    encode_publish(&message, delivery, u32::MAX, &mut buf).expect("encode qos0 publish");
    buf.freeze()
}

struct ReadTaskHandle {
    cancel: StopSignal,
    inbound_activity: Arc<AtomicBool>,
    handoff_stalled: Arc<crate::connection::read::HandoffStall>,
    handoff_rx: flume::Receiver<InboundMessage>,
    control_tx: mpsc::Sender<ControlMessage>,
    control_rx: mpsc::Receiver<ControlMessage>,
    writer: crate::connection::write::SharedWriter<tokio::io::Sink>,
    join: JoinHandle<ReadOutcome>,
    _stub_tx: mpsc::Sender<()>,
}

fn spawn_read_task<R>(framed: FramedRead<R, V5Codec>) -> ReadTaskHandle
where
    R: AsyncRead + Unpin + Send + 'static,
{
    spawn_read_task_with_handoff_cap(framed, 8)
}

/// A shared writer the write task holds for good: the read task queues every PUBACK in its
/// pending queue, where these tests look for it.
fn busy_writer() -> crate::connection::write::SharedWriter<tokio::io::Sink> {
    let writer = crate::connection::write::SharedWriter::new(FramedWrite::new(
        tokio::io::sink(),
        V5Codec::with_max_packet_size(0),
    ));
    std::mem::forget(writer.try_lock().expect("fresh writer"));
    writer
}

fn spawn_read_task_with_handoff_cap<R>(framed: FramedRead<R, V5Codec>, handoff_cap: usize) -> ReadTaskHandle
where
    R: AsyncRead + Unpin + Send + 'static,
{
    let (control_tx, control_rx) = mpsc::channel(crate::connection::CONTROL_CHANNEL_CAPACITY);
    let (stub_tx, stub_rx) = mpsc::channel(1);
    let (handoff_tx, handoff_rx) = flume::bounded(handoff_cap);
    let cancel = StopSignal::new();
    let (read_done_tx, _read_done_rx) = oneshot::channel();
    let inbound_activity = Arc::new(AtomicBool::new(false));
    let handoff_stalled = Arc::new(crate::connection::read::HandoffStall::default());
    let writer = busy_writer();

    let join = tokio::spawn(crate::connection::read::run(
        ReadSession {
            cancel: cancel.clone(),
            topic_aliases: crate::connection::topic_alias::InboundTopicAliases::new(0),
            response_router: Arc::default(),
            stats: Default::default(),
            reauth: None,
            generation: Generation(1),
            handoff_stalled: Arc::clone(&handoff_stalled),
            inbound_activity: Arc::clone(&inbound_activity),
            inbound_publish_ack_counter: None,
            receive_maximum: NonZeroU16::MAX,
            resumed_session: false,
        },
        stub_rx,
        framed,
        handoff_tx,
        control_tx.clone(),
        writer.clone(),
        read_done_tx,
    ));

    ReadTaskHandle {
        cancel,
        inbound_activity,
        handoff_stalled,
        handoff_rx,
        control_tx,
        control_rx,
        writer,
        join,
        _stub_tx: stub_tx,
    }
}

struct WriteTaskHandle {
    control_tx: mpsc::Sender<ControlMessage>,
    cancel: StopSignal,
    shutdown_notify: StopSignal,
    join: JoinHandle<WriteOutcome>,
    _stub_tx: mpsc::Sender<()>,
    command_tx: mpsc::Sender<ClientCommand>,
}

fn spawn_write_task<W>(framed: FramedWrite<W, V5Codec>) -> WriteTaskHandle
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (control_tx, control_rx) = mpsc::channel(8);
    let (command_tx, command_rx) = mpsc::channel(8);
    let (stub_tx, stub_rx) = mpsc::channel(1);
    let cancel = StopSignal::new();
    let shutdown_notify = StopSignal::new();
    let (read_done_tx, read_done_rx) = oneshot::channel();
    let _ = read_done_tx.send(());

    let session = WriteSession {
        keep_alive: Duration::from_secs(3600),
        subscription_registry: Arc::new(RwLock::new(SubscriptionRegistry::default())),
        cancel: cancel.clone(),
        shutdown_notify: shutdown_notify.clone(),
        shutdown_timeout: Duration::from_millis(200),
        publish_limits: super::write::BrokerPublishLimits {
            max_qos: QoS::AtLeastOnce,
            retain_available: true,
        },
        handoff_stalled: Arc::default(),
        inbound_activity: Arc::new(AtomicBool::new(false)),
        bench_inbound_publish_ack_counter: None,
        session_carry: None,
        resumable: false,
        read_stop: StopSignal::new(),
        outbound_topic_aliases: 0,
        subscription_identifiers_available: true,
        filter_support: Default::default(),
        socket_written: None,
        stats: Default::default(),
        ack_timeout: Duration::from_secs(30),
        ack_stall_timeout: None,
        will_on_drop: None,
        restore_ready: None,
        keep_alive_from: None,
    };
    let join = tokio::spawn(async move {
        let mut command_rx = command_rx;
        crate::connection::write::run(
            control_rx,
            &mut command_rx,
            stub_rx,
            crate::connection::write::SharedWriter::new(framed),
            session,
            InflightPots::new(NonZeroU16::new(4).expect("nz")),
            read_done_rx,
        )
        .await
    });

    WriteTaskHandle {
        control_tx,
        cancel,
        shutdown_notify,
        join,
        _stub_tx: stub_tx,
        command_tx,
    }
}

/// Named handles for [`StallWrite`] so callers avoid a clippy `type_complexity` 4-tuple.
struct StallWriteHarness {
    io: Option<StallWrite>,
    stall: Arc<AtomicBool>,
    waker: Arc<Mutex<Option<Waker>>>,
    written: Arc<Mutex<Vec<u8>>>,
}

impl StallWriteHarness {
    fn new() -> Self {
        let stall = Arc::new(AtomicBool::new(true));
        let waker = Arc::new(Mutex::new(None));
        let written = Arc::new(Mutex::new(Vec::new()));
        Self {
            io: Some(StallWrite {
                stall: Arc::clone(&stall),
                waker: Arc::clone(&waker),
                written: Arc::clone(&written),
            }),
            stall,
            waker,
            written,
        }
    }

    fn take_io(&mut self) -> StallWrite {
        self.io.take().expect("StallWrite io already taken")
    }

    fn release(&self) {
        release_stall(&self.stall, &self.waker);
    }
}

/// Test-only `AsyncWrite` that returns [`Poll::Pending`] while `stall` is set.
struct StallWrite {
    stall: Arc<AtomicBool>,
    waker: Arc<Mutex<Option<Waker>>>,
    written: Arc<Mutex<Vec<u8>>>,
}

fn release_stall(stall: &AtomicBool, waker: &Mutex<Option<Waker>>) {
    stall.store(false, Ordering::Release);
    if let Some(waker) = waker.lock().expect("waker lock").take() {
        waker.wake();
    }
}

impl AsyncWrite for StallWrite {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        if self.stall.load(Ordering::Acquire) {
            *self.waker.lock().expect("waker lock") = Some(cx.waker().clone());
            return Poll::Pending;
        }
        self.written.lock().expect("written lock").extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Which `AsyncWrite` poll fails with [`io::ErrorKind::ConnectionReset`] (1-based index).
#[derive(Debug, Clone, Copy)]
enum FailOn {
    Write(usize),
    Flush(usize),
}

/// Test-only `AsyncWrite` that injects [`ConnectionReset`] on the nth write or flush poll.
struct FailWrite {
    fail_on: FailOn,
    write_polls: usize,
    flush_polls: usize,
}

impl FailWrite {
    fn new(fail_on: FailOn) -> Self {
        Self {
            fail_on,
            write_polls: 0,
            flush_polls: 0,
        }
    }

    fn connection_reset() -> io::Error {
        io::Error::new(io::ErrorKind::ConnectionReset, "injected connection reset")
    }
}

impl AsyncWrite for FailWrite {
    fn poll_write(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let this = self.as_mut().get_mut();
        this.write_polls += 1;
        if matches!(this.fail_on, FailOn::Write(target) if target == this.write_polls) {
            return Poll::Ready(Err(Self::connection_reset()));
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.as_mut().get_mut();
        this.flush_polls += 1;
        if matches!(this.fail_on, FailOn::Flush(target) if target == this.flush_polls) {
            return Poll::Ready(Err(Self::connection_reset()));
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

async fn wait_until(flag: &AtomicBool, want: bool, label: &str) {
    timeout(Duration::from_secs(2), async {
        loop {
            if flag.load(Ordering::Acquire) == want {
                return;
            }
            // A sleep, not a yield: on the paused clock time moves only while every task waits.
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timeout waiting for {label} == {want}"));
}

/// Partial read: frame split across peer writes — decoder waits, then completes (no `TcpListener`).
#[rstest]
#[case::split_after_fixed_header(1)]
#[case::split_after_remaining_length(2)]
#[case::split_mid_topic(7)]
#[case::split_mid_frame(8)]
#[case::split_mid_payload(19)]
#[tokio::test(start_paused = true)]
async fn read_task_partial_frame_over_duplex(#[case] split_at: usize) {
    let wire = sample_qos0_publish_wire();
    assert!(
        split_at > 0 && split_at < wire.len(),
        "split must leave a non-empty remainder"
    );

    let (task_end, mut peer) = tokio::io::duplex(256);
    let framed = FramedRead::new(task_end, V5Codec::with_max_packet_size(0));
    let mut harness = spawn_read_task(framed);

    peer.write_all(&wire[..split_at]).await.expect("partial write");
    peer.flush().await.expect("flush partial");

    tokio::select! {
        biased;
        outcome = &mut harness.join => {
            panic!("read task must stay pending on an incomplete frame, got {outcome:?}");
        }
        _ = tokio::time::sleep(Duration::from_millis(80)) => {}
    }
    assert!(
        !harness.inbound_activity.load(Ordering::Acquire),
        "incomplete frame must not mark inbound activity"
    );
    assert!(
        harness.handoff_rx.is_empty(),
        "incomplete frame must not hand off a publish"
    );

    peer.write_all(&wire[split_at..]).await.expect("remainder write");
    peer.flush().await.expect("flush remainder");

    let message = timeout(Duration::from_secs(2), harness.handoff_rx.recv_async())
        .await
        .expect("handoff timeout")
        .expect("handoff recv");
    assert_eq!(&*message.topic, "io/mock");
    assert_eq!(&*message.payload, b"partial-payload");
    assert!(harness.inbound_activity.load(Ordering::Acquire));

    harness.cancel.cancel();
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("join timeout")
        .expect("join");
    assert_eq!(outcome, ReadOutcome::Cancelled);
}

/// Reset mid-frame: peer closes after a partial write — transport / peer-closed style outcome.
#[tokio::test(start_paused = true)]
async fn read_task_reset_mid_frame_over_duplex() {
    let wire = sample_qos0_publish_wire();
    let split_at = 1;

    let (task_end, mut peer) = tokio::io::duplex(256);
    let framed = FramedRead::new(task_end, V5Codec::with_max_packet_size(0));
    let harness = spawn_read_task(framed);

    peer.write_all(&wire[..split_at]).await.expect("partial write");
    peer.flush().await.expect("flush partial");
    peer.shutdown().await.expect("peer shutdown mid-frame");
    drop(peer);

    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("join timeout")
        .expect("join");
    assert!(
        matches!(
            outcome,
            ReadOutcome::Transport(TransportError::Connection(_)) | ReadOutcome::PeerClosed
        ),
        "mid-frame peer reset must surface transport/peer-closed, got {outcome:?}"
    );
    assert!(
        harness.handoff_rx.is_empty(),
        "reset mid-frame must not deliver a publish"
    );
}

/// Write task over duplex (no `TcpListener`): PINGREQ reaches the peer as wire bytes.
#[tokio::test(start_paused = true)]
async fn write_task_pingreq_over_duplex() {
    let (task_end, peer) = tokio::io::duplex(256);
    let framed = FramedWrite::new(task_end, V5Codec::with_max_packet_size(0));
    let harness = spawn_write_task(framed);

    let peer_read = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer, V5Codec::with_max_packet_size(0));
        framed.next().await
    });

    harness.control_tx.send(ControlMessage::PingReq).await.expect("pingreq");

    let frame = timeout(Duration::from_secs(2), peer_read)
        .await
        .expect("peer timeout")
        .expect("peer join");
    assert!(
        matches!(frame, Some(Ok((DecodedFrame::Control(Packet::PingRequest), _)))),
        "{frame:?}"
    );

    drop(harness.control_tx);
    harness.cancel.cancel();
    let _ = timeout(Duration::from_secs(2), harness.join).await;
}

/// Hanging write: `poll_write` stays `Pending` until the stall is released.
#[tokio::test(start_paused = true)]
async fn write_task_hanging_poll_write_stalls_until_released() {
    let mut stall = StallWriteHarness::new();
    let framed = FramedWrite::new(stall.take_io(), V5Codec::with_max_packet_size(0));
    let mut harness = spawn_write_task(framed);

    harness.control_tx.send(ControlMessage::PingReq).await.expect("pingreq");

    tokio::select! {
        biased;
        outcome = &mut harness.join => {
            panic!("write task must stay pending while poll_write stalls, got {outcome:?}");
        }
        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
    }
    assert!(
        stall.written.lock().expect("written lock").is_empty(),
        "no bytes may leave the framed write while stall is armed"
    );

    stall.release();

    // Allow the write task to complete the stalled flush before we cancel.
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(30)).await;

    let bytes = stall.written.lock().expect("written lock").clone();
    assert_eq!(bytes, b"\xc0\x00", "PINGREQ must flush after stall release");

    drop(harness.control_tx);
    harness.cancel.cancel();
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("join timeout")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
}

/// Write I/O error: FailWrite injects ConnectionReset on the chosen poll — task exits Transport.
#[rstest]
#[case::fail_first_write(FailOn::Write(1))]
#[case::fail_first_flush(FailOn::Flush(1))]
#[tokio::test(start_paused = true)]
async fn write_task_io_error_on_nth_poll(#[case] fail_on: FailOn) {
    let framed = FramedWrite::new(FailWrite::new(fail_on), V5Codec::with_max_packet_size(0));
    let harness = spawn_write_task(framed);

    harness.control_tx.send(ControlMessage::PingReq).await.expect("pingreq");

    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("join timeout")
        .expect("join");
    assert!(
        matches!(outcome, WriteOutcome::Transport(TransportError::Connection(_))),
        "injected write/flush reset must surface Transport, got {outcome:?}"
    );
}

/// A burst that ends on the batch limit, with nothing behind it, leaves the read task marked as
/// waiting for the socket: else the watchdogs would take it for busy and never blame a silent
/// broker.
#[tokio::test]
async fn a_burst_that_ends_on_the_batch_limit_leaves_the_reader_idle() {
    let burst = crate::connection::io_batch::io_batch(false);
    let (task_end, mut peer) = tokio::io::duplex(64 * 1024);
    let harness =
        spawn_read_task_with_handoff_cap(FramedRead::new(task_end, V5Codec::with_max_packet_size(0)), 2 * burst);
    // QoS 0 PUBLISHes to `t` without properties or payload.
    let frames: Vec<u8> = std::iter::repeat_n([0x30, 0x04, 0x00, 0x01, b't', 0x00], burst)
        .flatten()
        .collect();
    peer.write_all(&frames).await.expect("write");
    timeout(Duration::from_secs(2), async {
        while harness.handoff_rx.len() < burst || !harness.handoff_stalled.reading_state().0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("all read, and the reader waits for the socket");
    harness.cancel.cancel();
    let _ = harness.join.await;
}

/// A SUBSCRIBE taken from the channel behind a batch of publishes whose flush fails is
/// answered with `ConnectionLost`, not dropped: a dropped reply reads as a stopped client.
#[tokio::test(start_paused = true)]
async fn subscribe_behind_a_failed_publish_flush_is_answered() {
    let framed = FramedWrite::new(FailWrite::new(FailOn::Flush(1)), V5Codec::with_max_packet_size(0));
    let harness = spawn_write_task(framed);
    let (reply, _ticket) = crate::connection::publish_reply(false);
    harness
        .command_tx
        .try_send(ClientCommand::Publish(PendingOutboundPublish {
            message: PublishMessage::new("t/batch", "x"),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        }))
        .expect("publish");
    let (reply_tx, reply_rx) = oneshot::channel();
    harness
        .command_tx
        .try_send(ClientCommand::Subscribe {
            id: None,
            filters: vec![(
                ByteString::from_static("t/sub"),
                crate::codec::SubscriptionOptions::default(),
            )],
            reply: reply_tx,
        })
        .expect("subscribe");

    let reply = timeout(Duration::from_secs(2), reply_rx).await.expect("answered");
    assert!(
        matches!(reply, Ok(Err(crate::ClientError::ConnectionLost))),
        "{reply:?}"
    );
    let _ = harness.join.await;
}

/// A shutdown that cuts short the flush of such a batch answers the SUBSCRIBE behind it with
/// `ShuttingDown`, as `shutdown()` promises queued subscribes: it was never sent.
#[tokio::test(start_paused = true)]
async fn subscribe_behind_a_flush_cut_by_shutdown_is_answered_shutting_down() {
    // A peer that never reads: the flush waits for room until the shutdown.
    let (task_end, _peer) = tokio::io::duplex(1);
    let harness = spawn_write_task(FramedWrite::new(task_end, V5Codec::with_max_packet_size(0)));
    let (reply, _ticket) = crate::connection::publish_reply(false);
    harness
        .command_tx
        .try_send(ClientCommand::Publish(PendingOutboundPublish {
            message: PublishMessage::new("t/batch", "x"),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        }))
        .expect("publish");
    let (reply_tx, reply_rx) = oneshot::channel();
    harness
        .command_tx
        .try_send(ClientCommand::Subscribe {
            id: None,
            filters: vec![(
                ByteString::from_static("t/sub"),
                crate::codec::SubscriptionOptions::default(),
            )],
            reply: reply_tx,
        })
        .expect("subscribe");
    tokio::time::sleep(Duration::from_millis(10)).await;
    harness.shutdown_notify.cancel();

    let reply = timeout(Duration::from_secs(2), reply_rx).await.expect("answered");
    assert!(matches!(reply, Ok(Err(crate::ClientError::ShuttingDown))), "{reply:?}");
    harness.cancel.cancel();
    let _ = harness.join.await;
}

/// Truncated / illegal inbound bytes: read task surfaces protocol or transport without hanging.
///
/// A packet the codec rejects is answered with a DISCONNECT carrying the matching reason before
/// the connection closes ([MQTT-3.14.1-1], §4.13); a stream that merely ends gets none.
#[rstest]
// Packet type 0 is forbidden (§2.1.2).
#[case::reserved_packet_type(&[0x00, 0x00], Some(DisconnectReason::MalformedPacket))]
// [MQTT-3.3.1-4] PUBLISH with both QoS bits set is a protocol error and delivers nothing
#[case::malformed_publish_qos3(&[0x36, 0x00], Some(DisconnectReason::MalformedPacket))]
// [MQTT-3.14.1-1] DISCONNECT with a reserved fixed-header bit set.
#[case::disconnect_reserved_bit(&[0xE1, 0x00], Some(DisconnectReason::MalformedPacket))]
#[case::truncated_then_eof(&[0x30, 0x80], None)]
#[tokio::test(start_paused = true)]
async fn read_task_malformed_or_truncated_inbound(#[case] bytes: &[u8], #[case] disconnect: Option<DisconnectReason>) {
    let (task_end, mut peer) = tokio::io::duplex(256);
    let framed = FramedRead::new(task_end, V5Codec::with_max_packet_size(0));
    let mut harness = spawn_read_task(framed);

    peer.write_all(bytes).await.expect("inject bytes");
    peer.flush().await.expect("flush inject");
    if disconnect.is_none() {
        peer.shutdown().await.expect("eof after truncated");
        drop(peer);
    }

    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("join timeout")
        .expect("join");
    if disconnect.is_some() {
        assert!(
            matches!(outcome, ReadOutcome::Protocol(ProtocolError::Decode(_))),
            "illegal MQTT bytes must yield Protocol(Decode), got {outcome:?}"
        );
    } else {
        assert!(
            matches!(
                outcome,
                ReadOutcome::Transport(TransportError::Connection(_)) | ReadOutcome::PeerClosed
            ),
            "truncated frame + EOF must yield transport/peer-closed, got {outcome:?}"
        );
    }
    let queued = harness.control_rx.try_recv().ok();
    assert_eq!(
        queued,
        disconnect.map(ControlMessage::ProtocolDisconnect),
        "DISCONNECT the read task asked the write task to send"
    );
    assert!(harness.handoff_rx.is_empty(), "bad inbound must not deliver a publish");
}

/// The PUBACK of a message taken in the same burst as a malformed packet is queued before the
/// DISCONNECT: the write task sends nothing after that, and a resumed session would deliver the
/// message again.
#[tokio::test(start_paused = true)]
async fn read_task_hands_over_pubacks_before_a_malformed_packet_ends_it() {
    let (task_end, mut peer) = tokio::io::duplex(256);
    let mut harness = spawn_read_task(FramedRead::new(task_end, V5Codec::with_max_packet_size(0)));
    // Full, so the read task still waits to queue its DISCONNECT when the PUBACKs are looked at.
    for _ in 0..harness.control_tx.capacity() {
        harness.control_tx.try_send(ControlMessage::PingReq).expect("room");
    }

    // PUBLISH QoS 1, topic "t", id 7, no properties; then a DISCONNECT with a reserved bit set.
    peer.write_all(&[0x32, 0x06, 0x00, 0x01, b't', 0x00, 0x07, 0x00, 0xE1, 0x00])
        .await
        .expect("inject burst");
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(harness.handoff_rx.len(), 1, "the message was taken");
    assert_eq!(harness.writer.pending_acks().len(), 1, "its PUBACK goes first");
    while !matches!(
        harness.control_rx.recv().await,
        Some(ControlMessage::ProtocolDisconnect(_))
    ) {}
    let outcome = harness.join.await.expect("join");
    assert!(matches!(outcome, ReadOutcome::Protocol(_)), "{outcome:?}");
}

/// Cancel / shutdown_notify while poll_write is Pending: task exits without releasing the stall.
#[rstest]
#[case::session_cancel(false)]
#[case::shutdown_notify(true)]
#[tokio::test(start_paused = true)]
async fn write_task_cancel_while_poll_write_pending(#[case] use_shutdown_notify: bool) {
    let mut stall = StallWriteHarness::new();
    let written = Arc::clone(&stall.written);
    let framed = FramedWrite::new(stall.take_io(), V5Codec::with_max_packet_size(0));
    let mut harness = spawn_write_task(framed);

    harness.control_tx.send(ControlMessage::PingReq).await.expect("pingreq");

    tokio::select! {
        biased;
        outcome = &mut harness.join => {
            panic!("write task must stay pending while poll_write stalls, got {outcome:?}");
        }
        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
    }
    assert!(
        written.lock().expect("written lock").is_empty(),
        "stall must still hold bytes before cancel/shutdown"
    );

    if use_shutdown_notify {
        harness.shutdown_notify.cancel();
    } else {
        harness.cancel.cancel();
    }

    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("join timeout")
        .expect("join");
    if use_shutdown_notify {
        assert_eq!(outcome, WriteOutcome::Shutdown);
    } else {
        assert_eq!(outcome, WriteOutcome::Cancelled);
    }
}

/// Stuck hot flush aborted by shutdown, then stall released so graceful DISCONNECT can flush.
#[tokio::test(start_paused = true)]
async fn write_task_stuck_flush_shutdown_then_disconnect() {
    let mut stall = StallWriteHarness::new();
    let written = Arc::clone(&stall.written);
    let framed = FramedWrite::new(stall.take_io(), V5Codec::with_max_packet_size(0));
    let mut harness = spawn_write_task(framed);

    harness.control_tx.send(ControlMessage::PingReq).await.expect("pingreq");

    tokio::select! {
        biased;
        outcome = &mut harness.join => {
            panic!("write task must stay pending while poll_write stalls, got {outcome:?}");
        }
        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
    }
    assert!(
        written.lock().expect("written lock").is_empty(),
        "stall must still hold bytes before shutdown"
    );

    harness.shutdown_notify.cancel();
    // Release after Hot flush abort so Graceful DISCONNECT flush can proceed.
    stall.release();

    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("join timeout")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Shutdown);

    let bytes = written.lock().expect("written lock").clone();
    assert!(
        bytes.iter().any(|b| (b & 0xF0) == 0xE0),
        "graceful path must emit DISCONNECT after stall release; got {bytes:?}"
    );
}

/// Handoff full then drain: second publish stalls until recv frees capacity.
#[tokio::test(start_paused = true)]
async fn read_task_handoff_full_then_drain() {
    let wire = sample_qos0_publish_wire();
    let (task_end, mut peer) = tokio::io::duplex(512);
    let framed = FramedRead::new(task_end, V5Codec::with_max_packet_size(0));
    let mut harness = spawn_read_task_with_handoff_cap(framed, 1);

    peer.write_all(&wire).await.expect("first publish");
    peer.flush().await.expect("flush first");
    timeout(Duration::from_secs(2), async {
        loop {
            if harness.handoff_rx.len() == 1 {
                break;
            }
            // A sleep, not a yield: on the paused clock time moves only while every task waits.
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("first publish should fill handoff");
    assert!(
        !harness.handoff_stalled.is_stalled(),
        "accepted fill must not mark handoff_stalled"
    );

    peer.write_all(&wire).await.expect("second publish");
    peer.flush().await.expect("flush second");
    wait_until(&harness.handoff_stalled.stalled, true, "handoff_stalled").await;

    tokio::select! {
        biased;
        outcome = &mut harness.join => {
            panic!("read task must stay pending on full handoff, got {outcome:?}");
        }
        _ = tokio::time::sleep(Duration::from_millis(80)) => {}
    }
    assert_eq!(
        harness.handoff_rx.len(),
        1,
        "only one publish may sit in a full handoff"
    );

    let first = harness.handoff_rx.recv_async().await.expect("drain first slot");
    assert_eq!(&*first.topic, "io/mock");

    let second = timeout(Duration::from_secs(2), harness.handoff_rx.recv_async())
        .await
        .expect("second handoff timeout")
        .expect("second handoff");
    assert_eq!(&*second.topic, "io/mock");
    wait_until(&harness.handoff_stalled.stalled, false, "handoff_stalled cleared").await;

    harness.cancel.cancel();
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("join timeout")
        .expect("join");
    assert_eq!(outcome, ReadOutcome::Cancelled);
}

/// A QoS 1 PUBLISH still waiting for room in a full inbound sink when shutdown cuts the read
/// task off was never accepted, so it is not acknowledged: the PUBACK follows accepting
/// ownership of the message ([MQTT-4.3.2-4]).
#[tokio::test(start_paused = true)]
async fn read_task_cut_off_by_shutdown_does_not_puback_unaccepted_publish() {
    let wire_for = |packet_id: u16| {
        let delivery = PublishDelivery {
            dup: false,
            retain: false,
            qos: QoS::AtLeastOnce,
            packet_id: NonZeroU16::new(packet_id),
        };
        let message = PublishMessage {
            topic: ByteString::from_static("io/mock"),
            payload: Bytes::from_static(b"p"),
            properties: Default::default(),
        };
        let mut buf = BytesMut::new();
        encode_publish(&message, delivery, u32::MAX, &mut buf).expect("encode qos1 publish");
        buf
    };
    let (task_end, mut peer) = tokio::io::duplex(512);
    let framed = FramedRead::new(task_end, V5Codec::with_max_packet_size(0));
    let mut harness = spawn_read_task_with_handoff_cap(framed, 1);

    // Id 1 fills the one-slot sink and is acknowledged; id 2 then waits for room.
    peer.write_all(&wire_for(1)).await.expect("first publish");
    peer.write_all(&wire_for(2)).await.expect("second publish");
    peer.flush().await.expect("flush");
    wait_until(&harness.handoff_stalled.stalled, true, "handoff_stalled").await;

    harness.cancel.cancel();
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("join timeout")
        .expect("join");
    assert_eq!(outcome, ReadOutcome::Cancelled);

    while let Ok(message) = harness.control_rx.try_recv() {
        assert!(
            matches!(message, ControlMessage::AcksPending),
            "unexpected control message {message:?}"
        );
    }
    let acked: Vec<u16> = harness
        .writer
        .pending_acks()
        .snapshot()
        .iter()
        .map(|id| id.get())
        .collect();
    assert_eq!(acked, [1], "only the accepted publish may be acknowledged");
    assert_eq!(
        harness.handoff_rx.len(),
        1,
        "the cut-off publish never entered the sink"
    );
}

/// PUBACKs read together reach the write task as one message, in order with the frames
/// around them.
#[tokio::test(start_paused = true)]
async fn read_task_hands_over_a_burst_of_pubacks_at_once() {
    let puback = |id: u8| [0x40, 0x02, 0x00, id];
    let mut wire = Vec::new();
    for id in 1..=5 {
        wire.extend(puback(id));
    }
    // SUBACK for packet 9, QoS 0 granted.
    wire.extend([0x90, 0x04, 0x00, 0x09, 0x00, 0x00]);
    wire.extend(puback(6));
    let (task_end, mut peer) = tokio::io::duplex(256);
    let mut harness = spawn_read_task(FramedRead::new(task_end, V5Codec::with_max_packet_size(0)));

    peer.write_all(&wire).await.expect("write");
    let mut next = async || {
        timeout(Duration::from_secs(2), harness.control_rx.recv())
            .await
            .expect("control timeout")
            .expect("control")
    };
    match next().await {
        ControlMessage::PublishAcks(acks) => {
            let ids: Vec<u16> = acks.iter().map(|ack| ack.packet_id.get()).collect();
            assert_eq!(ids, [1, 2, 3, 4, 5]);
        }
        other => panic!("expected the five PUBACKs in one message, got {other:?}"),
    }
    assert!(matches!(next().await, ControlMessage::SubscribeAck(ack) if ack.packet_id.get() == 9));
    assert!(matches!(next().await, ControlMessage::PublishAck(ack) if ack.packet_id.get() == 6));
    harness.cancel.cancel();
}

/// A broker that floods the client with large PUBACKs while the write task waits for the socket
/// is read no further than [`CONTROL_QUEUE_BYTES`](crate::connection::CONTROL_QUEUE_BYTES).
#[tokio::test(start_paused = true)]
async fn large_pubacks_the_write_task_has_not_handled_stop_the_read_task() {
    let puback = Packet::PublishAck(crate::codec::PublishAck {
        packet_id: NonZeroU16::MIN,
        reason_code: crate::codec::PublishAckReason::Success,
        properties: Default::default(),
        reason_string: Some("a".repeat(60_000).into()),
    });
    let mut wire = BytesMut::new();
    tokio_util::codec::Encoder::encode(&mut V5Codec::with_max_packet_size(0), puback, &mut wire).expect("encode");
    let (task_end, mut peer) = tokio::io::duplex(wire.len());
    let mut harness = spawn_read_task(FramedRead::new(task_end, V5Codec::with_max_packet_size(0)));

    let limit = crate::connection::CONTROL_QUEUE_BYTES;
    let mut sent = 0;
    while timeout(Duration::from_secs(1), peer.write_all(&wire)).await.is_ok() {
        sent += wire.len();
        assert!(sent < 2 * limit, "read on without a bound");
    }
    assert!(sent > limit - wire.len(), "stopped early, at {sent} bytes");

    while harness.control_rx.try_recv().is_ok() {}
    timeout(Duration::from_secs(1), peer.write_all(&wire[..1]))
        .await
        .expect("reads on once the write task caught up")
        .expect("write");
    harness.cancel.cancel();
}

/// The write task is gone (its write failed on the closing socket) when the read task hands
/// over answers: the broker's DISCONNECT behind them still decides the outcome.
#[rstest]
#[case::puback(vec![vec![0x40, 2, 0, 1]])]
#[case::suback(vec![vec![0x90, 4, 0, 1, 0, 0]])]
#[case::puback_and_qos0_publish(vec![vec![0x40, 2, 0, 1, 0x30, 4, 0, 1, b't', 0]])]
#[case::puback_and_qos1_publish(vec![vec![0x40, 2, 0, 1, 0x32, 6, 0, 1, b't', 0, 7, 0]])]
#[case::reads_of_their_own(vec![vec![0x40, 2, 0, 1], vec![0x32, 6, 0, 1, b't', 0, 7, 0], vec![0xD0, 0]])]
#[tokio::test(start_paused = true)]
async fn a_broker_disconnect_behind_answers_survives_a_gone_write_task(#[case] mut before: Vec<Vec<u8>>) {
    let (task_end, mut peer) = tokio::io::duplex(256);
    let harness = spawn_read_task(FramedRead::new(task_end, V5Codec::with_max_packet_size(0)));
    drop(harness.control_rx);

    // DISCONNECT 0x8E Session taken over, in one read with the last of them
    before.last_mut().expect("one at least").extend([0xE0, 0x01, 0x8E]);
    for packets in before {
        peer.write_all(&packets).await.expect("write");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("read task ends")
        .expect("join");
    assert!(
        matches!(&outcome, ReadOutcome::BrokerDisconnect(d) if d.reason_code == DisconnectReason::SessionTakenOver),
        "{outcome:?}"
    );
}

/// With the shared writer free, the read task writes the PUBACK itself: it reaches the wire
/// and the write task (the control channel) never hears of it. The clock is paused and never
/// advanced, so the PUBACK must not wait for a timer: a broker that keeps fewer deliveries in
/// flight than the Receive Maximum allows waits for it, and holding PUBACKs back for more
/// messages or for time cut such a broker to a few thousand msg/s.
#[tokio::test(start_paused = true)]
async fn read_task_writes_puback_itself_when_the_writer_is_free() {
    let delivery = PublishDelivery {
        dup: false,
        retain: false,
        qos: QoS::AtLeastOnce,
        packet_id: NonZeroU16::new(7),
    };
    let message = PublishMessage {
        topic: ByteString::from_static("io/mock"),
        payload: Bytes::from_static(b"p"),
        properties: Default::default(),
    };
    let mut wire = BytesMut::new();
    encode_publish(&message, delivery, u32::MAX, &mut wire).expect("encode qos1 publish");

    let (read_end, mut broker_writes) = tokio::io::duplex(512);
    let (write_end, broker_reads) = tokio::io::duplex(512);
    let writer =
        crate::connection::write::SharedWriter::new(FramedWrite::new(write_end, V5Codec::with_max_packet_size(0)));
    let (control_tx, mut control_rx) = mpsc::channel(8);
    let (_stub_tx, stub_rx) = mpsc::channel(1);
    let (handoff_tx, handoff_rx) = flume::bounded(4);
    let (read_done_tx, _read_done_rx) = oneshot::channel();
    let stop = StopSignal::new();
    let join = tokio::spawn(crate::connection::read::run(
        ReadSession {
            cancel: stop.clone(),
            topic_aliases: crate::connection::topic_alias::InboundTopicAliases::new(0),
            response_router: Arc::default(),
            stats: Default::default(),
            generation: Generation(1),
            handoff_stalled: Arc::default(),
            inbound_activity: Arc::new(AtomicBool::new(false)),
            reauth: None,
            inbound_publish_ack_counter: None,
            receive_maximum: NonZeroU16::MAX,
            resumed_session: false,
        },
        stub_rx,
        FramedRead::new(read_end, V5Codec::with_max_packet_size(0)),
        handoff_tx,
        control_tx,
        writer,
        read_done_tx,
    ));

    broker_writes.write_all(&wire).await.expect("publish");
    let mut broker = FramedRead::new(broker_reads, V5Codec::with_max_packet_size(0));
    // Busy-polling keeps the paused clock from advancing on its own.
    let mut frame = None;
    for _ in 0..10_000 {
        if let Some(next) = broker.next().now_or_never() {
            frame = next;
            break;
        }
        tokio::task::yield_now().await;
    }
    match frame.expect("PUBACK without the clock advancing").expect("decodes") {
        (DecodedFrame::Control(Packet::PublishAck(ack)), _) => assert_eq!(ack.packet_id.get(), 7),
        other => panic!("expected PUBACK, got {other:?}"),
    }
    assert_eq!(handoff_rx.len(), 1, "accepted before the PUBACK");
    assert!(control_rx.try_recv().is_err(), "the write task was not involved");

    stop.cancel();
    let outcome = timeout(Duration::from_secs(2), join)
        .await
        .expect("join timeout")
        .expect("join");
    assert_eq!(outcome, ReadOutcome::Cancelled);
}
