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

/// App timeout / cancel after SUBSCRIBE is sent must not drop the waiter —
/// late SUBACK still updates the registry and frees the packet id.
#[tokio::test(start_paused = true)]
async fn timed_out_subscribe_keeps_waiter_until_suback() {
    use crate::codec::{DecodedFrame, Packet, SubscribeAck, SubscribeAckReason};

    let (wired_tx, wired_rx) = oneshot::channel::<NonZeroU16>();
    let (framed, peer_end) = duplex_framed_write();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        let mut wired_tx = Some(wired_tx);
        while let Some(frame) = framed.next().await {
            match frame {
                Ok((DecodedFrame::Control(Packet::Subscribe(sub)), _)) => {
                    if let Some(tx) = wired_tx.take() {
                        let _ = tx.send(sub.packet_id);
                    }
                }
                Ok((DecodedFrame::Control(Packet::Disconnect(_)), _)) => break,
                _ => {}
            }
        }
    });

    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: nonzero!(8u16),
            ..Default::default()
        },
    );

    let (reply_tx, reply_rx) = oneshot::channel();
    harness
        .command_tx
        .try_send(ClientCommand::Subscribe {
            id: None,
            filters: vec![(ByteString::from_static("t/late"), SubscriptionOptions::default())],
            reply: reply_tx,
        })
        .expect("subscribe command");

    let packet_id = timeout(Duration::from_secs(2), wired_rx)
        .await
        .expect("wire timeout")
        .expect("wired packet id");

    // A subscribe timeout / cancel must not drop the waiter or free the packet id early.
    drop(reply_rx);
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    harness
        .control_tx
        .try_send(ControlMessage::SubscribeAck {
            ack: SubscribeAck {
                packet_id,
                properties: Vec::new(),
                reason_string: None,
                status: vec![SubscribeAckReason::GrantedQos1],
            },
            generation: Generation(1),
        })
        .expect("suback");

    // Allow write task to apply SUBACK.
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(30)).await;

    let snap = harness.subscription_registry.read().expect("registry").snapshot();
    assert_eq!(
        snap.len(),
        1,
        "late SUBACK after app timeout must still update the subscription registry"
    );
    assert_eq!(&*snap[0].0, "t/late");

    drop(harness.command_tx);
    drop(harness.control_tx);
    harness.cancel.cancel();
    let _ = timeout(Duration::from_secs(2), harness.join).await;
    let _ = timeout(Duration::from_secs(2), peer).await;
}

/// WriteOutcome → ClientError mapping for waiter failure paths.
#[test]
fn app_error_from_write_outcome_mapping() {
    assert!(matches!(
        app_error_from_write_outcome(&WriteOutcome::Transport(TransportError::Connection(
            "broken pipe".into()
        ))),
        ClientError::ConnectionLost
    ));
    assert!(matches!(
        app_error_from_write_outcome(&WriteOutcome::Protocol(ProtocolError::Violation("encode".into()))),
        ClientError::ConnectionLost
    ));
    assert_eq!(
        app_error_from_write_outcome(&WriteOutcome::CommandChannelClosed),
        ClientError::Stopped
    );
    assert_eq!(
        app_error_from_write_outcome(&WriteOutcome::ControlChannelClosed),
        ClientError::Stopped
    );
    assert_eq!(
        app_error_from_write_outcome(&WriteOutcome::Cancelled),
        ClientError::ConnectionLost
    );
    assert_eq!(
        app_error_from_write_outcome(&WriteOutcome::Shutdown),
        ClientError::ConnectionLost
    );
    assert_eq!(
        app_error_from_write_outcome(&WriteOutcome::StubExit),
        ClientError::Stopped
    );
}

/// Transport loss fails waiting QoS1 publishes as ConnectionLost (same as a read-side loss),
/// never as channel-closed.
#[tokio::test(start_paused = true)]
async fn fail_waiters_for_outcome_maps_transport_not_command_channel_closed() {
    let mut waiters = SubUnsubWaiters::new();
    let mut publish_waiters = PublishWaiters::new();
    let mut inflight = InflightPots::new(nonzero!(4u16));
    let id = inflight.alloc_publish().expect("alloc");
    let (tx, ticket) = publish_reply(true);
    let rx = ticket.rx;
    publish_waiters.insert(id, tx);

    let outcome = WriteOutcome::Transport(TransportError::Connection("broken pipe".into()));
    fail_waiters_for_outcome(&mut waiters, &mut publish_waiters, &mut inflight, &outcome);

    assert!(publish_waiters.is_empty());
    assert!(!inflight.publish_contains(id));
    let err = rx.await.expect("oneshot").expect_err("waiter must fail");
    assert!(
        matches!(err, ClientError::ConnectionLost),
        "transport loss must fail waiters with ConnectionLost, got {err:?}"
    );
}

/// Shutdown fails every waiter with the shutdown error: subscribes (the application's and the
/// driver's own restore retry, which has no reply), unsubscribes and publishes all leave
/// their tables and give their Packet Identifiers back.
#[tokio::test(start_paused = true)]
async fn shutdown_fail_all_waiters_releases_subscribe_unsubscribe_and_publish() {
    let mut waiters = SubUnsubWaiters::new();
    let mut publish_waiters = PublishWaiters::new();
    let mut inflight = InflightPots::new(nonzero!(4u16));
    let filter = || ByteString::from_static("t/1");

    let subscribe_id = inflight.alloc_subscribe().expect("alloc subscribe");
    let (subscribe_tx, subscribe_rx) = oneshot::channel();
    waiters.subscribe.insert(
        subscribe_id,
        PendingSubscribe::new(
            Some(subscribe_tx),
            vec![(filter(), SubscriptionOptions::default())],
            None,
        ),
    );
    let retry_id = inflight.alloc_subscribe().expect("alloc restore retry");
    waiters.subscribe.insert(
        retry_id,
        PendingSubscribe::new(None, vec![(filter(), SubscriptionOptions::default())], None),
    );
    let unsubscribe_id = inflight.alloc_subscribe().expect("alloc unsubscribe");
    let (unsubscribe_tx, unsubscribe_rx) = oneshot::channel();
    waiters
        .unsubscribe
        .insert(unsubscribe_id, PendingUnsubscribe::new(unsubscribe_tx, vec![filter()]));
    let publish_id = inflight.alloc_publish().expect("alloc publish");
    let (publish_tx, publish_ticket) = publish_reply(true);
    let publish_rx = publish_ticket.rx;
    publish_waiters.insert(publish_id, publish_tx);

    let error = app_error_from_write_outcome(&WriteOutcome::Shutdown);
    fail_all_waiters(&mut waiters, &mut publish_waiters, &mut inflight, &error);

    assert!(waiters.subscribe.is_empty() && waiters.unsubscribe.is_empty());
    assert!(publish_waiters.is_empty());
    for id in [subscribe_id, retry_id, unsubscribe_id] {
        assert!(!inflight.subscribe_contains(id), "packet id {id} still held");
    }
    assert!(!inflight.publish_contains(publish_id));
    assert_eq!(
        subscribe_rx
            .await
            .expect("subscribe reply")
            .expect_err("subscribe must fail"),
        ClientError::ConnectionLost
    );
    assert_eq!(
        unsubscribe_rx
            .await
            .expect("unsubscribe reply")
            .expect_err("unsubscribe must fail"),
        ClientError::ConnectionLost
    );
    assert_eq!(
        publish_rx.await.expect("publish reply").expect_err("publish must fail"),
        ClientError::ConnectionLost
    );
}

/// [MQTT-3.8.3-4] No Local on a Shared Subscription is refused before anything is sent.
#[test]
fn validate_subscribe_request_rejects_no_local_on_shared_filter() {
    let filters = [(
        ByteString::from_static("$share/g/t/1"),
        SubscriptionOptions {
            no_local: true,
            ..SubscriptionOptions::default()
        },
    )];
    let err = validate_subscribe_request(&filters).expect_err("no_local on $share must fail");
    assert!(matches!(err, ClientError::Invalid(_)));
}

/// A filter over the 65 535 bytes of a UTF-8 Encoded String fails the whole request before any
/// filter is answered locally, so a wildcard on a broker without wildcard support cannot hide it.
#[test]
fn validate_subscribe_request_rejects_an_oversized_filter() {
    let long = ByteString::from(format!("{}/#", "a".repeat(usize::from(u16::MAX))));
    let filters = vec![
        (ByteString::from_static("ok"), SubscriptionOptions::default()),
        (long, SubscriptionOptions::default()),
    ];
    let err = validate_subscribe_request(&filters).expect_err("oversized filter must fail");
    assert!(matches!(err, ClientError::Invalid(_)), "{err:?}");
}

/// QoS 2 subscriptions would let the broker deliver QoS 2 PUBLISHes, which the read task
/// treats as a protocol violation (disconnect, then the registry resubscribes → loop).
#[test]
fn validate_subscribe_request_rejects_qos2() {
    let filters = [
        (ByteString::from_static("ok/t"), SubscriptionOptions::default()),
        (
            ByteString::from_static("q2/t"),
            SubscriptionOptions {
                qos: QoS::ExactlyOnce,
                ..SubscriptionOptions::default()
            },
        ),
    ];
    let err = validate_subscribe_request(&filters).expect_err("QoS 2 subscription must fail");
    assert!(matches!(err, ClientError::Invalid(_)));
}

/// SUBSCRIBE and UNSUBSCRIBE carry at least one Topic Filter ([MQTT-3.8.3-2], [MQTT-3.10.3-2]),
/// each at least one character long ([MQTT-4.7.3-1]); an UNSUBSCRIBE filter is a valid UTF-8
/// Encoded String, without U+0000 ([MQTT-3.10.3-1]).
#[test]
fn validate_request_rejects_empty_lists_and_invalid_unsubscribe_filters() {
    let empty = ByteString::from_static("");
    let err = validate_subscribe_request(&[(empty.clone(), SubscriptionOptions::default())]).expect_err("empty");
    assert!(matches!(err, ClientError::Invalid(_)), "{err:?}");
    let err = validate_unsubscribe_request(&[empty]).expect_err("empty");
    assert!(matches!(err, ClientError::Invalid(_)), "{err:?}");
    let err = validate_subscribe_request(&[]).expect_err("no filters");
    assert!(matches!(err, ClientError::Invalid(_)), "{err:?}");
    let err = validate_unsubscribe_request(&[]).expect_err("no filters");
    assert!(matches!(err, ClientError::Invalid(_)), "{err:?}");
    let err = validate_unsubscribe_request(&[ByteString::from_static("a\0b")]).expect_err("NUL");
    assert!(matches!(err, ClientError::Invalid(_)), "{err:?}");
}

#[test]
fn validate_subscribe_request_accepts_shared_filter_without_no_local() {
    let filters = [(ByteString::from_static("$share/g/t/1"), SubscriptionOptions::default())];
    validate_subscribe_request(&filters).expect("default options on shared filter");
}

/// Shared Subscription filters need a non-empty ShareName without `/`, `+`, `#`, followed by
/// `/` and a Topic Filter ([MQTT-4.8.2-1], [MQTT-4.8.2-2]); U+0000 in a filter is refused
/// ([MQTT-4.7.3-2], [MQTT-3.8.3-1]).
#[rstest]
#[case::empty_share_name("$share//topic")]
#[case::plus_in_share_name("$share/a+b/topic")]
#[case::missing_topic_segment("$share/g")]
#[case::empty_topic_after_slash("$share/g/")]
#[case::nul_in_plain_filter("a\0b")]
#[case::nul_in_shared_topic("$share/g/a\0b")]
fn validate_subscribe_request_rejects_invalid_share_name(#[case] filter: &str) {
    let filters = [(ByteString::from(filter), SubscriptionOptions::default())];
    let err = validate_subscribe_request(&filters).expect_err(filter);
    assert!(
        matches!(err, ClientError::Invalid(_)),
        "{filter}: expected Invalid, got {err:?}"
    );
}

/// Wiring smoke: placement rules reach subscribe/unsubscribe as `Invalid`.
#[rstest]
#[case::hash_glued("sport/tennis#")]
#[case::plus_glued("sport+")]
#[case::share_name_empty("$share//t")]
#[case::share_name_wildcard("$share/+/t")]
#[case::share_name_hash("$share/#")]
#[case::share_without_filter("$share/g")]
#[case::share_filter_empty("$share/g/")]
fn validate_request_rejects_misplaced_wildcards(#[case] filter: &str) {
    let sub = [(ByteString::from(filter), SubscriptionOptions::default())];
    let sub_err = validate_subscribe_request(&sub).expect_err(filter);
    assert!(
        matches!(sub_err, ClientError::Invalid(_)),
        "subscribe {filter}: {sub_err:?}"
    );

    let unsub = [ByteString::from(filter)];
    let unsub_err = validate_unsubscribe_request(&unsub).expect_err(filter);
    assert!(
        matches!(unsub_err, ClientError::Invalid(_)),
        "unsubscribe {filter}: {unsub_err:?}"
    );
}

#[test]
fn validate_request_accepts_valid_wildcard_filters() {
    let filter = "$share/g/a/+/b/#";
    let sub = [(ByteString::from_static(filter), SubscriptionOptions::default())];
    validate_subscribe_request(&sub).unwrap_or_else(|e| panic!("subscribe {filter}: {e:?}"));

    let unsub = [ByteString::from_static(filter)];
    validate_unsubscribe_request(&unsub).unwrap_or_else(|e| panic!("unsubscribe {filter}: {e:?}"));
}

#[rstest]
#[case::empty("", "publish topic must not be empty")]
#[case::plus_wildcard("a/+", "publish topic must not contain wildcard characters")]
#[case::hash_wildcard("a/#", "publish topic must not contain wildcard characters")]
#[case::embedded_nul(
    "a\0b",
    "publish topic must not contain U+0000, control characters or non-characters"
)]
#[case::control_character(
    "a\u{1}b",
    "publish topic must not contain U+0000, control characters or non-characters"
)]
fn finish_publish_encode_error_maps_bad_topic_to_invalid_request(#[case] topic: &str, #[case] expected: &str) {
    use bytes::BytesMut;

    let delivery = PublishDelivery {
        dup: false,
        retain: false,
        qos: QoS::AtMostOnce,
        packet_id: None,
    };
    let message = PublishMessage {
        topic: ByteString::from(topic),
        payload: Bytes::from_static(b"x"),
        properties: Default::default(),
    };
    let mut buf = BytesMut::new();
    let err = encode_publish(&message, delivery, u32::MAX, &mut buf).expect_err(topic);
    let (reply_tx, reply_ticket) = publish_reply(true);
    let reply_rx = reply_ticket.rx;
    finish_publish_encode_error(reply_tx, err).expect("session must stay up");
    let app_err = reply_rx.blocking_recv().expect("reply").expect_err("must reject");
    match app_err {
        ClientError::Invalid(detail) => assert_eq!(detail.message(), expected),
        other => panic!("{topic:?}: expected Invalid({expected:?}), got {other:?}"),
    }
}

/// [MQTT-3.14.4-1], [MQTT-3.14.4-2]: protocol-error DISCONNECT is last frame; write half closes (peer EOF)
/// before the write task waits for supervisor cancel. The DISCONNECT carries a defined Reason
/// Code, Protocol Error ([MQTT-3.14.2-1]).
#[tokio::test(start_paused = true)]
async fn protocol_disconnect_is_terminal_no_frames_after() {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        let mut frames = Vec::new();
        while let Some(frame) = framed.next().await {
            match frame {
                Ok((DecodedFrame::Control(Packet::Disconnect(d)), _)) => {
                    frames.push(format!("disconnect:{:?}", d.reason_code));
                }
                Ok((DecodedFrame::Control(Packet::PingRequest), _)) => {
                    frames.push("ping".into());
                }
                Ok((DecodedFrame::Control(Packet::PublishAck(_)), _)) => {
                    frames.push("puback".into());
                }
                Ok(_) => frames.push("other".into()),
                Err(_) => break,
            }
        }
        // Stream ended → peer observed Network Connection close ([MQTT-3.14.4-2]).
        frames
    });

    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            max_qos: QoS::ExactlyOnce,
            ..Default::default()
        },
    );

    harness
        .control_tx
        .send(ControlMessage::ProtocolDisconnect(DisconnectReason::ProtocolError))
        .await
        .expect("protocol disconnect");
    harness
        .control_tx
        .send(ControlMessage::PingReq)
        .await
        .expect("late ping");
    // A PUBACK queued once the DISCONNECT is fed (the read task queues none later; this one
    // stands for one that raced it) must stay off the wire.
    timeout(Duration::from_secs(1), async {
        while !(harness.acks_closed)() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("DISCONNECT fed");
    harness.queue_inbound_acks(&[7]);
    drop(harness.control_tx);

    // Peer must see DISCONNECT then EOF without waiting for supervisor cancel.
    let frames = timeout(Duration::from_secs(2), peer)
        .await
        .expect("peer must EOF after protocol DISCONNECT closes the write half")
        .expect("peer join");
    assert_eq!(
        frames,
        vec!["disconnect:ProtocolError".to_string()],
        "only protocol DISCONNECT may appear on the wire; got {frames:?}"
    );
    // The read task writes held PUBACKs itself once the writer is free: the closed queue is
    // what keeps them off the wire after the DISCONNECT ([MQTT-3.14.4-1]).
    assert!(
        (harness.acks_closed)(),
        "PUBACK queue must be closed after the DISCONNECT"
    );

    harness.cancel.cancel();
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("write join timeout")
        .expect("write join");
    assert_eq!(
        outcome,
        WriteOutcome::Cancelled,
        "write waits for supervisor cancel after closing the socket"
    );
}

/// `shutdown()` while a protocol DISCONNECT is fed but its flush waits for a full socket: the
/// DISCONNECT stays the last packet, no PUBACK or second DISCONNECT from the graceful drain
/// follows it ([MQTT-3.14.4-1]).
#[tokio::test(start_paused = true)]
async fn shutdown_during_a_blocked_protocol_disconnect_sends_nothing_after_it() {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    // A publish that fills the pipe exactly: the broker is slow to read.
    let delivery = PublishDelivery {
        dup: false,
        retain: false,
        qos: QoS::AtMostOnce,
        packet_id: None,
    };
    let filling = (DUPLEX_BUFFER - 16..DUPLEX_BUFFER)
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
        .expect("a publish of exactly the pipe size");
    let (reply, _ticket) = publish_reply(true);
    harness
        .command_tx
        .send(ClientCommand::Publish {
            message: filling,
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        })
        .await
        .expect("publish");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness
        .control_tx
        .send(ControlMessage::ProtocolDisconnect(DisconnectReason::ProtocolError))
        .await
        .expect("protocol disconnect");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.queue_inbound_acks(&[7]);
    harness.shutdown_notify.cancel();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut peer = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
    let mut frames = Vec::new();
    while let Ok(Some(Ok((frame, _)))) = timeout(Duration::from_secs(3), peer.next()).await {
        frames.push(match frame {
            DecodedFrame::Publish(_) => "PUBLISH".to_owned(),
            DecodedFrame::Control(Packet::Disconnect(d)) => format!("DISCONNECT({:?})", d.reason_code),
            DecodedFrame::Control(other) => format!("{:?}", other.packet_type()),
        });
    }
    assert_eq!(frames, ["PUBLISH", "DISCONNECT(ProtocolError)"]);
    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("write task ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Shutdown);
}

/// Ten restore SUBSCRIBEs, together larger than the pipe a broker that stopped reading leaves.
fn blocking_restore() -> Vec<String> {
    (0..10)
        .map(|index| format!("restore/{index}/{}", "x".repeat(500)))
        .collect()
}

/// A restore window of 8 to 16 KiB on a socket that does not drain, as a broker that stopped
/// reading leaves it: `shutdown()` still ends the write task. The SUBSCRIBEs past
/// `FramedWrite`'s 8 KiB boundary must not flush inside the feed, where nothing stops it.
#[tokio::test(start_paused = true)]
async fn shutdown_ends_a_restore_window_past_the_feed_boundary() {
    let (framed, _peer_end) = duplex_framed_write();
    let restore = (0..10)
        .map(|index| format!("restore/{index}/{}", "x".repeat(1400)))
        .collect();
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            restore,
            ..WriteSessionOverrides::default()
        },
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.shutdown_notify.cancel();
    let outcome = timeout(Duration::from_secs(5), harness.join)
        .await
        .expect("the write task ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Shutdown);
}

/// The restore SUBSCRIBE waits behind a backlog that takes longer than `ack_timeout` to leave
/// a slow uplink: its SUBACK deadline counts from when it left, so the SUBACK that follows
/// in time completes the restore instead of the connection ending over a missing answer.
#[tokio::test(start_paused = true)]
async fn a_restore_slow_to_leave_gets_its_whole_ack_timeout() {
    use crate::codec::{DecodedFrame, Packet};
    use tokio_util::codec::Decoder;

    let written = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = OpensLater {
        open_at: Box::pin(tokio::time::sleep(Duration::from_secs(10))),
        written: Arc::clone(&written),
    };
    let mut framed = FramedWrite::new(writer, V5Codec::with_max_packet_size(0));
    framed.write_buffer_mut().extend_from_slice(&[0xC0, 0x00]); // a PINGREQ not yet written
    let (ready_tx, mut ready_rx) = oneshot::channel();
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            restore: vec!["restore/a".to_owned()],
            restore_ready: Some(ready_tx),
            ack_timeout: Duration::from_secs(5),
            ..WriteSessionOverrides::default()
        },
    );
    tokio::time::sleep(Duration::from_millis(10_500)).await;
    assert!(
        !harness.join.is_finished(),
        "the connection ended before the broker could answer"
    );
    let mut codec = V5Codec::with_max_packet_size(0);
    let mut bytes = BytesMut::from(&written.lock().expect("written")[..]);
    let mut subscribe_id = None;
    while let Ok(Some((frame, _))) = codec.decode(&mut bytes) {
        if let DecodedFrame::Control(Packet::Subscribe(subscribe)) = frame {
            subscribe_id = Some(subscribe.packet_id);
        }
    }
    harness
        .control_tx
        .try_send(subscribe_ack(subscribe_id.expect("the restore SUBSCRIBE went out")))
        .expect("suback");
    timeout(Duration::from_secs(1), &mut ready_rx)
        .await
        .expect("Connected after the SUBACK")
        .expect("ready");
    harness.cancel.cancel();
}

/// `shutdown()` while the restore SUBSCRIBEs wait for a full socket: once the broker reads
/// again it gets them and one Normal DISCONNECT, the last packet; `Connected` never fires.
#[tokio::test(start_paused = true)]
async fn shutdown_while_the_restore_waits_for_the_socket_sends_one_disconnect_last() {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let (ready_tx, mut ready_rx) = oneshot::channel();
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            restore: blocking_restore(),
            restore_ready: Some(ready_tx),
            ..WriteSessionOverrides::default()
        },
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.shutdown_notify.cancel();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut peer = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
    let mut frames = Vec::new();
    while let Ok(Some(Ok((frame, _)))) = timeout(Duration::from_secs(3), peer.next()).await {
        frames.push(match frame {
            DecodedFrame::Control(Packet::Disconnect(d)) => format!("DISCONNECT({:?})", d.reason_code),
            DecodedFrame::Control(other) => format!("{:?}", other.packet_type()),
            DecodedFrame::Publish(_) => "PUBLISH".to_owned(),
        });
    }
    let disconnects: Vec<_> = frames.iter().filter(|f| f.starts_with("DISCONNECT")).collect();
    assert_eq!(disconnects, ["DISCONNECT(NormalDisconnection)"], "{frames:?}");
    assert_eq!(
        frames.last().map(String::as_str),
        Some("DISCONNECT(NormalDisconnection)")
    );
    assert!(frames.len() > 1, "the restore SUBSCRIBEs went out first: {frames:?}");
    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("write task ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Shutdown);
    assert!(
        ready_rx.try_recv().is_err(),
        "no Connected for a restore never answered"
    );
}

/// A broker that stops reading while the restore SUBSCRIBEs wait for the socket: the write
/// stall ends the connection as unresponsive, and `Connected` never fires.
#[tokio::test(start_paused = true)]
async fn a_restore_stuck_on_a_full_socket_ends_the_connection() {
    let (framed, _peer_end) = duplex_framed_write();
    let (ready_tx, mut ready_rx) = oneshot::channel();
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            restore: blocking_restore(),
            restore_ready: Some(ready_tx),
            keep_alive: Duration::from_millis(200),
            ..WriteSessionOverrides::default()
        },
    );
    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("write task ends")
        .expect("join");
    assert!(
        matches!(
            outcome,
            WriteOutcome::Transport(TransportError::Unresponsive {
                awaited: crate::error::Awaited::WriteProgress,
                ..
            })
        ),
        "{outcome:?}"
    );
    assert!(
        ready_rx.try_recv().is_err(),
        "no Connected for a restore never answered"
    );
}

#[tokio::test(start_paused = true)]
async fn complete_publish_ack_ignores_stale_generation_without_releasing_waiter() {
    let mut waiters = PublishWaiters::new();
    let mut inflight = InflightPots::new(nonzero!(4u16));
    let id = inflight.alloc_publish().expect("alloc");
    let (tx, ticket) = publish_reply(true);
    let mut rx = ticket.rx;
    waiters.insert(id, tx);

    complete_publish_ack(
        &mut waiters,
        &mut inflight,
        Generation(2),
        Generation(1),
        PublishAck {
            packet_id: id,
            reason_code: PublishAckReason::Success,
            properties: Vec::new(),
            reason_string: None,
        },
    );

    assert!(
        !waiters.is_empty(),
        "stale-generation PUBACK must leave the production PublishWaiters entry in place"
    );
    assert!(inflight.publish_contains(id));
    assert!(
        timeout(Duration::from_millis(20), &mut rx).await.is_err(),
        "waiter must stay pending after stale-generation PUBACK"
    );

    complete_publish_ack(
        &mut waiters,
        &mut inflight,
        Generation(2),
        Generation(2),
        PublishAck {
            packet_id: id,
            reason_code: PublishAckReason::Success,
            properties: Vec::new(),
            reason_string: None,
        },
    );
    assert!(waiters.is_empty());
    assert!(!inflight.publish_contains(id));
    assert!(matches!(rx.await, Ok(Ok(_))));
}

#[tokio::test(start_paused = true)]
async fn complete_publish_ack_maps_failure_reason_to_publish_rejected() {
    let mut waiters = PublishWaiters::new();
    let mut inflight = InflightPots::new(nonzero!(4u16));
    let id = inflight.alloc_publish().expect("alloc");
    let (tx, ticket) = publish_reply(true);
    let rx = ticket.rx;
    waiters.insert(id, tx);

    complete_publish_ack(
        &mut waiters,
        &mut inflight,
        Generation(1),
        Generation(1),
        PublishAck {
            packet_id: id,
            reason_code: PublishAckReason::NotAuthorized,
            properties: Vec::new(),
            reason_string: None,
        },
    );

    assert!(waiters.is_empty());
    assert!(!inflight.publish_contains(id));
    let err = rx.await.expect("oneshot").expect_err("failure PUBACK");
    assert!(
        matches!(err, ClientError::PublishRejected(_)),
        "expected PublishRejected, got {err:?}"
    );
}

/// [MQTT-2.2.1-3]: after QoS1 PUBLISH is on the wire, dropping the caller oneshot must not
/// free the packet id — a second publish at capacity waits (parked) until that PUBACK
/// ([MQTT-4.3.2-1]: only unused identifiers are assigned).
#[tokio::test(start_paused = true)]
async fn cancelled_qos1_publish_keeps_packet_id_until_puback() {
    use crate::codec::{DecodedFrame, Packet, PublishAck, PublishAckReason};

    let (wired_tx, mut wired_rx) = mpsc::unbounded_channel::<NonZeroU16>();
    let (framed, peer_end) = duplex_framed_write();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        while let Some(frame) = framed.next().await {
            match frame {
                Ok((DecodedFrame::Publish(p), _)) => {
                    let _ = wired_tx.send(p.meta.packet_id.expect("QoS1 packet id"));
                }
                Ok((DecodedFrame::Control(Packet::Disconnect(_)), _)) => break,
                _ => {}
            }
        }
    });

    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: nonzero!(1u16),
            ..Default::default()
        },
    );

    let message = PublishMessage {
        topic: ByteString::from_static("t/cancel"),
        payload: Bytes::from_static(b"x"),
        properties: Default::default(),
    };
    let (reply_tx, reply_ticket) = publish_reply(true);
    let reply_rx = reply_ticket.rx;
    harness
        .command_tx
        .try_send(ClientCommand::Publish {
            message: message.clone(),
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: reply_tx,
        })
        .expect("first publish command");

    let packet_id = timeout(Duration::from_secs(2), wired_rx.recv())
        .await
        .expect("wire timeout")
        .expect("wired packet id");

    // Caller cancels after encode must not free the packet id until PUBACK.
    drop(reply_rx);
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    let (reply2_tx, reply2_ticket) = publish_reply(true);
    let mut reply2_rx = reply2_ticket.rx;
    harness
        .command_tx
        .try_send(ClientCommand::Publish {
            message: message.clone(),
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: reply2_tx,
        })
        .expect("second publish command");
    assert!(
        timeout(Duration::from_millis(200), &mut reply2_rx).await.is_err(),
        "second publish must wait (parked) while the cancelled publish still holds the only slot"
    );
    assert!(
        wired_rx.try_recv().is_err(),
        "parked publish must not reach the wire before the slot is freed"
    );

    harness
        .control_tx
        .try_send(ControlMessage::PublishAck {
            ack: PublishAck {
                packet_id,
                reason_code: PublishAckReason::Success,
                properties: Vec::new(),
                reason_string: None,
            },
            generation: Generation(1),
        })
        .expect("puback");

    // PUBACK frees the slot: the parked publish goes out and now awaits its own PUBACK.
    let second_id = timeout(Duration::from_secs(2), wired_rx.recv())
        .await
        .expect("parked publish must reach the wire after PUBACK")
        .expect("wired packet id");
    assert_eq!(second_id, packet_id, "freed id is reused for the parked publish");
    assert!(
        timeout(Duration::from_millis(50), reply2_rx).await.is_err(),
        "parked publish completes only on its own PUBACK"
    );

    drop(harness.command_tx);
    drop(harness.control_tx);
    harness.cancel.cancel();
    let _ = timeout(Duration::from_secs(2), harness.join).await;
    let _ = timeout(Duration::from_secs(2), peer).await;
}

/// Pre-encode cancel: a publish whose caller is gone is not sent and takes no Packet
/// Identifier, so the only one (capacity 1) is left for the next publish.
#[tokio::test(start_paused = true)]
async fn closed_publish_reply_before_encode_skips_packet_id_alloc() {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        let mut topics = Vec::new();
        let _ = timeout(Duration::from_millis(150), async {
            while let Some(frame) = framed.next().await {
                if let Ok((DecodedFrame::Publish(publish), _)) = &frame {
                    topics.push(publish.message.topic.to_string());
                }
                if let Ok((DecodedFrame::Control(Packet::Disconnect(_)), _)) = frame {
                    break;
                }
            }
        })
        .await;
        topics
    });

    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: nonzero!(1u16),
            ..Default::default()
        },
    );

    let message = PublishMessage {
        topic: ByteString::from_static("t/pre-cancel"),
        payload: Bytes::from_static(b"x"),
        properties: Default::default(),
    };
    let (reply_tx, reply_ticket) = publish_reply(true);
    drop(reply_ticket);
    harness
        .command_tx
        .try_send(ClientCommand::Publish {
            message: message.clone(),
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: reply_tx,
        })
        .expect("cancelled publish command");

    // Give the write task a turn to observe the closed oneshot and skip alloc.
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    let (reply2_tx, reply2_ticket) = publish_reply(true);
    let reply2_rx = reply2_ticket.rx;
    harness
        .command_tx
        .try_send(ClientCommand::Publish {
            message: PublishMessage {
                topic: ByteString::from_static("t/live"),
                ..message
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: reply2_tx,
        })
        .expect("follow-up publish command");
    assert!(
        timeout(Duration::from_millis(100), reply2_rx).await.is_err(),
        "pre-encode cancel must leave publish capacity free for a subsequent QoS1 publish"
    );

    drop(harness.command_tx);
    drop(harness.control_tx);
    harness.cancel.cancel();
    let _ = timeout(Duration::from_secs(2), harness.join).await;
    let topics = timeout(Duration::from_secs(2), peer)
        .await
        .expect("peer timeout")
        .expect("peer join");
    assert_eq!(
        topics,
        ["t/live"],
        "only the live publish, with the only Packet Identifier"
    );
}

/// Pending inbound PUBACKs are flushed before DISCONNECT.
///
/// Uses a test gate so a late inbound PUBACK arrives while the shutdown is already running;
/// shutdown must flush pending inbound PUBACKs before DISCONNECT is sent.
#[tokio::test(start_paused = true)]
async fn shutdown_flushes_pending_inbound_publish_acks_before_disconnect() {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        let mut order = Vec::new();
        while let Some(frame) = framed.next().await {
            match frame {
                Ok((DecodedFrame::Control(Packet::PublishAck(ack)), _)) => {
                    order.push(("puback", ack.packet_id.get()));
                }
                Ok((DecodedFrame::Control(Packet::Disconnect(_)), _)) => {
                    order.push(("disconnect", 0));
                    break;
                }
                Ok(_) => {}
                Err(_) => break,
            }
        }
        order
    });

    let gate = Arc::new(shutdown_test_hook::Gate::default());
    shutdown_test_hook::install(Arc::clone(&gate));

    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            max_qos: QoS::ExactlyOnce,
            ..Default::default()
        },
    );

    harness
        .command_tx
        .send(ClientCommand::Shutdown)
        .await
        .expect("queue Shutdown");
    timeout(Duration::from_secs(2), gate.entered.notified())
        .await
        .expect("write must enter Shutdown arm");

    harness.queue_inbound_acks(&[42]);
    // Kept as a permit if the write task is not waiting yet.
    gate.release.notify_one();

    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("write join timeout")
        .expect("write join");
    assert_eq!(outcome, WriteOutcome::Shutdown);

    let order = timeout(Duration::from_secs(2), peer)
        .await
        .expect("peer timeout")
        .expect("peer join");
    assert!(
        order.iter().any(|(kind, _)| *kind == "puback") && order.iter().any(|(kind, _)| *kind == "disconnect"),
        "expected PUBACK and DISCONNECT on the wire, got {order:?}"
    );
    let puback_pos = order.iter().position(|(kind, _)| *kind == "puback").expect("puback");
    let disconnect_pos = order
        .iter()
        .position(|(kind, _)| *kind == "disconnect")
        .expect("disconnect");
    assert!(
        puback_pos < disconnect_pos,
        "ack means flushed: PUBACK must precede DISCONNECT on the wire (got {order:?})"
    );
    assert_eq!(order[puback_pos].1, 42);
}

/// A publish the write path refuses is answered with `Invalid` and writes nothing:
/// a wildcard Topic Name ([MQTT-3.3.2-2], [MQTT-4.7.0-1]), a QoS above the broker's Maximum
/// QoS ([MQTT-3.2.2-11]), retain when the broker has no Retain Available ([MQTT-3.2.2-14]),
/// and QoS 2, refused although the broker would allow it (the client API refuses it first).
#[rstest]
#[case::wildcard_topic(
    QoS::AtLeastOnce,
    true,
    "a/+",
    QoS::AtMostOnce,
    false,
    "publish topic must not contain wildcard characters"
)]
#[case::qos_above_maximum(
    QoS::AtMostOnce,
    true,
    "t/1",
    QoS::AtLeastOnce,
    false,
    "publish QoS 1 exceeds broker Maximum QoS 0"
)]
#[case::retain_unavailable(
    QoS::AtMostOnce,
    false,
    "t/1",
    QoS::AtMostOnce,
    true,
    "retain publish is not available on this broker session"
)]
#[case::qos2(
    QoS::ExactlyOnce,
    true,
    "t/qos2",
    QoS::ExactlyOnce,
    false,
    "QoS 2 publish is not supported"
)]
#[tokio::test(start_paused = true)]
async fn handle_publish_rejects_without_wire_publish(
    #[case] max_qos: QoS,
    #[case] retain_available: bool,
    #[case] topic: &'static str,
    #[case] qos: QoS,
    #[case] retain: bool,
    #[case] expected: &str,
) {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        let mut frames = 0;
        let _ = timeout(Duration::from_millis(100), async {
            while let Some(frame) = framed.next().await {
                if let Ok((DecodedFrame::Control(Packet::Disconnect(_)), _)) = frame {
                    break;
                }
                frames += 1;
            }
        })
        .await;
        frames
    });

    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            max_qos,
            retain_available,
            ..Default::default()
        },
    );

    let (tx, ticket) = publish_reply(true);
    let rx = ticket.rx;
    harness
        .command_tx
        .send(ClientCommand::Publish {
            message: PublishMessage {
                topic: ByteString::from_static(topic),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos,
            retain,
            reply: tx,
        })
        .await
        .expect("publish command");
    let err = timeout(Duration::from_secs(1), rx)
        .await
        .expect("reply timeout")
        .expect("oneshot")
        .expect_err("publish must be refused");
    assert_eq!(err, ClientError::Invalid(expected.into()));

    drop(harness.command_tx);
    drop(harness.control_tx);
    harness.cancel.cancel();
    let _ = timeout(Duration::from_secs(2), harness.join).await;

    let frames = timeout(Duration::from_secs(2), peer)
        .await
        .expect("peer timeout")
        .expect("peer join");
    assert_eq!(frames, 0, "a refused publish must write nothing");
}

/// With the broker's Receive Maximum window full, the write task parks at most
/// [`MAX_PARKED_PUBLISHES`] publishes and then stops reading commands, so the application
/// meets a full command channel instead of an ever-growing queue.
#[tokio::test(start_paused = true)]
async fn full_parked_queue_leaves_commands_in_the_channel() {
    let (framed, peer_end) = duplex_framed_write();
    // Swallow what is written; the window never opens (no PUBACK).
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        while framed.next().await.is_some() {}
    });
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: nonzero!(1u16),
            ..Default::default()
        },
    );

    let publish = |reply| ClientCommand::Publish {
        message: PublishMessage {
            topic: ByteString::from_static("t/parked"),
            payload: Bytes::from_static(b"x"),
            properties: Default::default(),
        },
        qos: QoS::AtLeastOnce,
        retain: false,
        reply,
    };
    // One in flight, a full parked queue, and the command channel's capacity on top.
    let channel_capacity = harness.command_tx.max_capacity();
    let mut replies = Vec::new();
    for n in 0..1 + MAX_PARKED_PUBLISHES + channel_capacity {
        let (tx, ticket) = publish_reply(true);
        replies.push(ticket.rx);
        let sent = timeout(Duration::from_secs(2), harness.command_tx.send(publish(tx))).await;
        assert!(matches!(sent, Ok(Ok(()))), "publish {n} must still fit");
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (tx, _ticket) = publish_reply(true);
    assert!(
        matches!(
            harness.command_tx.try_send(publish(tx)),
            Err(mpsc::error::TrySendError::Full(_))
        ),
        "the write task must stop taking commands once the parked queue is full"
    );
    assert!(
        replies.iter_mut().all(|reply| reply.try_recv().is_err()),
        "nothing is answered while the window stays full"
    );

    drop(harness.command_tx);
    drop(harness.control_tx);
    harness.cancel.cancel();
    let _ = timeout(Duration::from_secs(2), harness.join).await;
    let _ = timeout(Duration::from_secs(2), peer).await;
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

/// Closing the transport after a protocol DISCONNECT is bounded: a close that never completes
/// must not keep the write task (and with it the supervisor and `shutdown()`) waiting.
#[tokio::test(start_paused = true)]
async fn protocol_disconnect_does_not_wait_for_a_stalled_close() {
    let (task_end, mut peer_end) = tokio::io::duplex(DUPLEX_BUFFER);
    let framed = FramedWrite::new(StalledClose(task_end), V5Codec::with_max_packet_size(0));
    let (sent_tx, sent_rx) = oneshot::channel();
    let peer = tokio::spawn(async move {
        let mut first = [0u8; 1];
        let _ = tokio::io::AsyncReadExt::read_exact(&mut peer_end, &mut first).await;
        let _ = sent_tx.send(first[0]);
        let mut rest = Vec::new();
        let _ = tokio::io::AsyncReadExt::read_to_end(&mut peer_end, &mut rest).await;
    });
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());

    harness
        .control_tx
        .send(ControlMessage::ProtocolDisconnect(DisconnectReason::ProtocolError))
        .await
        .expect("protocol disconnect");
    let first = timeout(Duration::from_secs(2), sent_rx)
        .await
        .expect("DISCONNECT on the wire")
        .expect("peer alive");
    assert_eq!(first >> 4, 14, "the DISCONNECT went out before the close");
    // Let the write task reach the close before the supervisor cancels.
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.cancel.cancel();
    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("the write task must give up on a close that never completes")
        .expect("write join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    peer.abort();
}

/// A protocol DISCONNECT queued behind inbound PUBACKs goes out with them and closes the
/// transport once: a close that never completes holds the write task for one budget after the
/// cancel, not two.
#[tokio::test(start_paused = true)]
async fn a_queued_protocol_disconnect_waits_for_a_stalled_close_once() {
    let (task_end, mut peer_end) = tokio::io::duplex(DUPLEX_BUFFER);
    let framed = FramedWrite::new(StalledClose(task_end), V5Codec::with_max_packet_size(0));
    let peer = tokio::spawn(async move {
        let mut seen = Vec::new();
        let _ = tokio::io::AsyncReadExt::read_to_end(&mut peer_end, &mut seen).await;
    });
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    // Queued before the write task first runs, so the DISCONNECT is taken up behind the PUBACKs.
    harness.queue_inbound_acks(&[1, 2]);
    harness
        .control_tx
        .try_send(ControlMessage::ProtocolDisconnect(DisconnectReason::ProtocolError))
        .expect("protocol disconnect");
    tokio::time::sleep(Duration::from_millis(50)).await;

    let cancelled_at = tokio::time::Instant::now();
    harness.cancel.cancel();
    let outcome = timeout(Duration::from_secs(5), harness.join)
        .await
        .expect("the write task gives up on the close")
        .expect("write join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    let waited = cancelled_at.elapsed();
    assert!(
        waited <= io::PENDING_DISCONNECT_BUDGET,
        "waited {waited:?} for the stalled close after the cancel"
    );
    peer.abort();
}

/// PUBACKs that are already queued are all taken before the publishes parked behind the
/// broker's Receive Maximum go out, so the freed slots share one write instead of one each.
#[tokio::test(start_paused = true)]
async fn queued_pubacks_send_the_parked_publishes_in_one_write() {
    use crate::codec::{DecodedFrame, PublishAck};

    const WINDOW: u16 = 4;
    let (task_end, peer_end) = tokio::io::duplex(64 * 1024);
    let writes = Arc::new(AtomicUsize::new(0));
    let framed = FramedWrite::new(
        CountingWriter {
            inner: task_end,
            writes: Arc::clone(&writes),
        },
        V5Codec::with_max_packet_size(0),
    );
    let (wired_tx, mut wired_rx) = mpsc::unbounded_channel::<NonZeroU16>();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        while let Some(Ok((frame, _))) = framed.next().await {
            if let DecodedFrame::Publish(p) = frame {
                let _ = wired_tx.send(p.meta.packet_id.expect("QoS1 packet id"));
            }
        }
    });
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: NonZeroU16::new(WINDOW).expect("nz"),
            ..Default::default()
        },
    );

    // A full window and as many publishes parked behind it.
    let mut replies = Vec::new();
    for _ in 0..2 * WINDOW {
        let (tx, ticket) = publish_reply(true);
        replies.push(ticket.rx);
        let command = ClientCommand::Publish {
            message: PublishMessage {
                topic: ByteString::from_static("t/window"),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: tx,
        };
        harness.command_tx.send(command).await.expect("publish command");
    }
    let mut in_flight = Vec::new();
    for _ in 0..WINDOW {
        let id = timeout(Duration::from_secs(2), wired_rx.recv())
            .await
            .expect("wire timeout")
            .expect("wired packet id");
        in_flight.push(id);
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(wired_rx.try_recv().is_err(), "the rest waits for the window");

    // All PUBACKs are queued before the write task looks at the first one.
    let before = writes.load(Ordering::Relaxed);
    for packet_id in in_flight {
        harness
            .control_tx
            .try_send(ControlMessage::PublishAck {
                ack: PublishAck {
                    packet_id,
                    reason_code: PublishAckReason::Success,
                    properties: Vec::new(),
                    reason_string: None,
                },
                generation: Generation(1),
            })
            .expect("puback");
    }
    for _ in 0..WINDOW {
        timeout(Duration::from_secs(2), wired_rx.recv())
            .await
            .expect("parked publish must reach the wire")
            .expect("wired packet id");
    }
    assert_eq!(
        writes.load(Ordering::Relaxed) - before,
        1,
        "one write for the freed window"
    );
    for reply in &mut replies[..usize::from(WINDOW)] {
        assert!(matches!(reply.try_recv(), Ok(Ok(_))), "acknowledged publish completes");
    }

    drop(harness.command_tx);
    drop(harness.control_tx);
    harness.cancel.cancel();
    let _ = timeout(Duration::from_secs(2), harness.join).await;
    let _ = timeout(Duration::from_secs(2), peer).await;
}

/// Publishers woken together share a write. With one runtime worker the first send wakes the
/// write task, which runs next (Tokio's LIFO slot): it lets the other woken publishers queue
/// theirs before it flushes instead of writing each publish alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn publishers_woken_together_share_a_write() {
    use crate::codec::DecodedFrame;

    const PUBLISHERS: usize = 8;
    let (task_end, peer_end) = tokio::io::duplex(64 * 1024);
    let writes = Arc::new(AtomicUsize::new(0));
    let framed = FramedWrite::new(
        CountingWriter {
            inner: task_end,
            writes: Arc::clone(&writes),
        },
        V5Codec::with_max_packet_size(0),
    );
    let (wired_tx, mut wired_rx) = mpsc::unbounded_channel::<()>();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        while let Some(Ok((frame, _))) = framed.next().await {
            if let DecodedFrame::Publish(_) = frame {
                let _ = wired_tx.send(());
            }
        }
    });
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    let before = writes.load(Ordering::Relaxed);

    let gate = Arc::new(tokio::sync::Barrier::new(PUBLISHERS));
    let mut publishers = Vec::new();
    for _ in 0..PUBLISHERS {
        let gate = Arc::clone(&gate);
        let command_tx = harness.command_tx.clone();
        publishers.push(tokio::spawn(async move {
            gate.wait().await;
            let (reply, ticket) = publish_reply(false);
            let command = ClientCommand::Publish {
                message: PublishMessage {
                    topic: ByteString::from_static("t/together"),
                    payload: Bytes::from_static(b"x"),
                    properties: Default::default(),
                },
                qos: QoS::AtMostOnce,
                retain: false,
                reply,
            };
            command_tx.send(command).await.expect("publish command");
            // Held until joined: a dropped ticket withdraws its publish.
            ticket
        }));
    }
    for _ in 0..PUBLISHERS {
        timeout(Duration::from_secs(2), wired_rx.recv())
            .await
            .expect("publish must reach the wire")
            .expect("peer alive");
    }
    let used = writes.load(Ordering::Relaxed) - before;
    assert!(used <= 2, "{PUBLISHERS} publishes woken together took {used} writes");
    for publisher in publishers {
        drop(publisher.await.expect("publisher"));
    }

    drop(harness.command_tx);
    drop(harness.control_tx);
    harness.cancel.cancel();
    let _ = timeout(Duration::from_secs(2), harness.join).await;
    // The harness keeps a writer clone, so the duplex never closes on its own.
    peer.abort();
}

/// A publish that comes in during the callers' turn after the connection ended stays queued
/// for the next connection instead of being written to the ended one.
#[tokio::test(start_paused = true)]
async fn a_publish_arriving_during_the_callers_turn_after_a_cancel_stays_queued() {
    let (task_end, _peer) = tokio::io::duplex(1 << 20);
    let framed = FramedWrite::new(task_end, V5Codec::with_max_packet_size(0));
    let carry = Arc::new(std::sync::Mutex::new(Carry::default()));
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: nonzero!(16u16),
            session_carry: Some(Arc::clone(&carry)),
            ..Default::default()
        },
    );
    let (first, _first_ticket) = publish_reply(true);
    harness
        .command_tx
        .try_send(ClientCommand::Publish {
            message: PublishMessage {
                topic: ByteString::from_static("t"),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: first,
        })
        .expect("first publish");
    // One worker: the write task takes the first publish, finds the channel empty and gives
    // the callers their turn, which is this task's next step.
    tokio::task::yield_now().await;
    let (second, _second_ticket) = publish_reply(true);
    harness
        .command_tx
        .try_send(ClientCommand::Publish {
            message: PublishMessage {
                topic: ByteString::from_static("t"),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: second,
        })
        .expect("second publish");
    harness.cancel.cancel();
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    assert_eq!(
        carry.lock().expect("test value").unacked.len(),
        1,
        "only the publish taken before the cancel was written"
    );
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

/// A large window freed at once does not put all of its parked publishes into one buffer:
/// they are flushed at the hard limit, as a burst of commands is.
#[tokio::test(start_paused = true)]
async fn a_freed_window_of_large_publishes_is_flushed_at_the_hard_limit() {
    use crate::codec::{DecodedFrame, PublishAck};

    const WINDOW: u16 = 8;
    const PAYLOAD: usize = 256 * 1024;
    let (task_end, peer_end) = tokio::io::duplex(8 * 1024 * 1024);
    let largest = Arc::new(AtomicUsize::new(0));
    let framed = FramedWrite::new(
        LargestWrite {
            inner: task_end,
            largest: Arc::clone(&largest),
        },
        V5Codec::with_max_packet_size(0),
    );
    let (wired_tx, mut wired_rx) = mpsc::unbounded_channel::<NonZeroU16>();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        while let Some(Ok((frame, _))) = framed.next().await {
            if let DecodedFrame::Publish(p) = frame {
                let _ = wired_tx.send(p.meta.packet_id.expect("QoS1 packet id"));
            }
        }
    });
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: NonZeroU16::new(WINDOW).expect("nz"),
            ..Default::default()
        },
    );
    let mut replies = Vec::new();
    for _ in 0..2 * WINDOW {
        let (tx, ticket) = publish_reply(true);
        replies.push(ticket.rx);
        let command = ClientCommand::Publish {
            message: PublishMessage {
                topic: ByteString::from_static("t/large"),
                payload: Bytes::from(vec![b'x'; PAYLOAD]),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: tx,
        };
        harness.command_tx.send(command).await.expect("publish command");
    }
    let mut in_flight = Vec::new();
    for _ in 0..WINDOW {
        in_flight.push(
            timeout(Duration::from_secs(2), wired_rx.recv())
                .await
                .expect("wire timeout")
                .expect("wired packet id"),
        );
    }
    // The rest is taken from the channel and parked behind the window.
    tokio::time::sleep(Duration::from_millis(100)).await;
    for packet_id in in_flight {
        harness
            .control_tx
            .try_send(ControlMessage::PublishAck {
                ack: PublishAck {
                    packet_id,
                    reason_code: PublishAckReason::Success,
                    properties: Vec::new(),
                    reason_string: None,
                },
                generation: Generation(1),
            })
            .expect("puback");
    }
    for _ in 0..WINDOW {
        timeout(Duration::from_secs(2), wired_rx.recv())
            .await
            .expect("parked publish must reach the wire")
            .expect("wired packet id");
    }
    let largest = largest.load(Ordering::Relaxed);
    assert!(
        largest <= WRITE_BUFFER_HARD_FLUSH_BYTES + PAYLOAD + 64,
        "one write of {largest} bytes"
    );

    drop(harness.command_tx);
    drop(harness.control_tx);
    harness.cancel.cancel();
    let _ = timeout(Duration::from_secs(2), harness.join).await;
    let _ = timeout(Duration::from_secs(2), peer).await;
}

/// Runs [`graceful_disconnect`] with a free window and one publish still parked, the read
/// task already gone.
async fn graceful_disconnect_with_one_parked_publish<W>(framed: &mut FramedWrite<W, V5Codec>) -> WriteOutcome
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (_control_tx, control_rx) = mpsc::channel(8);
    // The window has room again, yet a publish still waits in the parked queue.
    let mut parts = GracefulParts::new(control_rx, nonzero!(1u16));
    let (reply, _reply_ticket) = publish_reply(true);
    parts.publish_waiters.parked.push_back(PendingOutboundPublish {
        message: PublishMessage {
            topic: ByteString::from_static("t/parked"),
            payload: Bytes::from_static(b"x"),
            properties: Default::default(),
        },
        qos: QoS::AtLeastOnce,
        retain: false,
        reply,
    });
    // The read task is gone: nothing more is acknowledged.
    let (_, read_done) = oneshot::channel();
    parts.disconnect(framed, Duration::from_secs(2), read_done).await
}

/// The PUBACK that frees the window can be handled in the same step that then runs into
/// shutdown (coalesced with inbound PUBACKs, followed by a flush that waits for room). The
/// publish parked behind it must still go out on the graceful path: no further PUBACK is
/// coming to send it.
#[tokio::test(start_paused = true)]
async fn graceful_disconnect_sends_publishes_parked_behind_a_freed_window() {
    use crate::codec::{DecodedFrame, Packet};

    let (mut framed, peer_end) = duplex_framed_write();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        let mut wire = Vec::new();
        while let Some(Ok((frame, _))) = framed.next().await {
            match frame {
                DecodedFrame::Publish(publish) => wire.push(publish.message.topic.to_string()),
                DecodedFrame::Control(Packet::Disconnect(_)) => {
                    wire.push("DISCONNECT".to_owned());
                    break;
                }
                _ => {}
            }
        }
        wire
    });

    let outcome = graceful_disconnect_with_one_parked_publish(&mut framed).await;
    assert_eq!(outcome, WriteOutcome::Shutdown);
    drop(framed);

    let wire = timeout(Duration::from_secs(2), peer)
        .await
        .expect("peer timeout")
        .expect("peer join");
    assert_eq!(wire, ["t/parked", "DISCONNECT"]);
}

/// A connection reset while `shutdown()` drains still ends as a shutdown, not as a lost
/// connection.
#[tokio::test(start_paused = true)]
async fn graceful_disconnect_into_a_reset_connection_is_still_a_shutdown() {
    let (mut framed, peer_end) = duplex_framed_write();
    drop(peer_end);
    let outcome = graceful_disconnect_with_one_parked_publish(&mut framed).await;
    assert_eq!(outcome, WriteOutcome::Shutdown);
}

/// Inbound PUBACKs queued together are coalesced into one write, and a protocol DISCONNECT
/// queued behind them still ends the connection with its reason ([MQTT-3.14.4-1]).
#[tokio::test(start_paused = true)]
async fn coalesced_inbound_acks_keep_a_queued_protocol_disconnect() {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        let mut frames = Vec::new();
        while let Some(Ok((frame, _))) = framed.next().await {
            frames.push(match frame {
                DecodedFrame::Control(Packet::PublishAck(ack)) => format!("puback:{}", ack.packet_id),
                DecodedFrame::Control(Packet::Disconnect(d)) => format!("disconnect:{:?}", d.reason_code),
                _ => "other".into(),
            });
        }
        frames
    });

    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    // Queued before the write task first runs, so it finds them all in one wakeup.
    harness.queue_inbound_acks(&[1, 2, 3]);
    harness
        .control_tx
        .try_send(ControlMessage::ProtocolDisconnect(DisconnectReason::TopicAliasInvalid))
        .expect("protocol disconnect");

    let frames = timeout(Duration::from_secs(2), peer)
        .await
        .expect("peer must EOF after the protocol DISCONNECT")
        .expect("peer join");
    assert_eq!(
        frames,
        ["puback:1", "puback:2", "puback:3", "disconnect:TopicAliasInvalid"],
        "got {frames:?}"
    );

    harness.cancel.cancel();
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("write join timeout")
        .expect("write join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
}

/// Large publishes queued together share a write: the 16 KiB soft-flush threshold alone used to
/// flush after every 16 KiB publish, one write each.
#[tokio::test(start_paused = true)]
async fn large_publishes_of_one_burst_share_a_write() {
    use crate::codec::DecodedFrame;

    // The harness's command channel holds 8.
    const PUBLISHES: usize = 8;
    let (task_end, peer_end) = tokio::io::duplex(4 * 1024 * 1024);
    let writes = Arc::new(AtomicUsize::new(0));
    let framed = FramedWrite::new(
        CountingWriter {
            inner: task_end,
            writes: Arc::clone(&writes),
        },
        V5Codec::with_max_packet_size(0),
    );
    let (wired_tx, mut wired_rx) = mpsc::unbounded_channel::<()>();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        while let Some(Ok((frame, _))) = framed.next().await {
            if let DecodedFrame::Publish(_) = frame {
                let _ = wired_tx.send(());
            }
        }
    });
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());

    // Queued before the write task first runs (current-thread runtime), so one burst takes all.
    let payload = Bytes::from(vec![7u8; 16 * 1024]);
    let mut replies = Vec::new();
    for _ in 0..PUBLISHES {
        let (tx, ticket) = publish_reply(false);
        replies.push(ticket.rx);
        harness
            .command_tx
            .try_send(ClientCommand::Publish {
                message: PublishMessage {
                    topic: ByteString::from_static("t/large"),
                    payload: payload.clone(),
                    properties: Default::default(),
                },
                qos: QoS::AtMostOnce,
                retain: false,
                reply: tx,
            })
            .expect("publish command");
    }
    for _ in 0..PUBLISHES {
        timeout(Duration::from_secs(2), wired_rx.recv())
            .await
            .expect("publish must reach the wire")
            .expect("peer open");
    }
    let writes = writes.load(Ordering::Relaxed);
    assert!(writes <= 2, "{PUBLISHES} large publishes took {writes} writes");

    drop(replies);
    harness.cancel.cancel();
    let _ = timeout(Duration::from_secs(2), harness.join).await;
    let _ = timeout(Duration::from_secs(2), peer).await;
}

/// An empty buffer that a burst grew is given back at the keep-alive tick; a small one, or one
/// still holding bytes, is left alone.
#[test]
fn idle_write_buffer_shrinks_only_when_large_and_empty() {
    use super::{WRITE_BUFFER_START_BYTES, release_idle_write_buffer};

    let mut grown = BytesMut::with_capacity(1024 * 1024);
    assert!(release_idle_write_buffer(&mut grown));
    assert!(grown.capacity() >= WRITE_BUFFER_START_BYTES && grown.capacity() < 64 * 1024);

    let mut small = BytesMut::with_capacity(WRITE_BUFFER_START_BYTES);
    assert!(!release_idle_write_buffer(&mut small));

    let mut busy = BytesMut::with_capacity(1024 * 1024);
    busy.extend_from_slice(b"unflushed");
    assert!(!release_idle_write_buffer(&mut busy));
    assert_eq!(&busy[..], b"unflushed");

    // As a flush leaves it: written and advanced past, so `capacity()` reports next to nothing
    // although the allocation is still 256 KiB.
    let mut flushed = BytesMut::with_capacity(8 * 1024);
    flushed.extend_from_slice(&[0u8; 256 * 1024]);
    bytes::Buf::advance(&mut flushed, 256 * 1024);
    assert!(flushed.capacity() < 64 * 1024, "the case this covers");
    assert!(release_idle_write_buffer(&mut flushed));
    assert!(flushed.capacity() >= WRITE_BUFFER_START_BYTES && flushed.capacity() < 64 * 1024);
}

/// Parked publishes whose callers gave up do not keep the command gate closed: they were never
/// sent and are dropped once the parked queue is full, and the ones still waited for stay.
#[test]
fn abandoned_parked_publishes_do_not_hold_the_gate() {
    let parked = |ticket_kept: bool, tickets: &mut Vec<_>| {
        let (reply, ticket) = publish_reply(true);
        if ticket_kept {
            tickets.push(ticket);
        }
        PendingOutboundPublish {
            message: PublishMessage {
                topic: ByteString::from_static("t/parked"),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply,
        }
    };
    let mut tickets = Vec::new();
    let mut publish_waiters = PublishWaiters::new();
    for index in 0..MAX_PARKED_PUBLISHES {
        let entry = parked(index % 2 == 0, &mut tickets);
        publish_waiters.parked.push_back(entry);
    }
    assert!(!publish_waiters.parked_full(), "half of them were given up");
    assert_eq!(publish_waiters.parked.len(), MAX_PARKED_PUBLISHES / 2);

    let mut publish_waiters = PublishWaiters::new();
    for _ in 0..MAX_PARKED_PUBLISHES {
        let entry = parked(true, &mut tickets);
        publish_waiters.parked.push_back(entry);
    }
    assert!(publish_waiters.parked_full(), "every caller still waits");
}

/// Callers of parked publishes that give up after the command gate closed open it again
/// without any other event: a broker withholding PUBACKs would otherwise keep a QoS 0
/// publish out until the next keep-alive tick, or for good with Keep Alive off.
#[tokio::test(start_paused = true)]
async fn gate_reopens_when_parked_callers_give_up_later() {
    let (framed, peer_end) = duplex_framed_write();
    let peer = tokio::spawn(async move {
        let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
        while framed.next().await.is_some() {}
    });
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: nonzero!(1u16),
            ..Default::default()
        },
    );
    let publish = |qos, reply| ClientCommand::Publish {
        message: PublishMessage {
            topic: ByteString::from_static("t/parked"),
            payload: Bytes::from_static(b"x"),
            properties: Default::default(),
        },
        qos,
        retain: false,
        reply,
    };
    let mut tickets = Vec::new();
    for _ in 0..1 + MAX_PARKED_PUBLISHES {
        let (tx, ticket) = publish_reply(true);
        tickets.push(ticket);
        harness
            .command_tx
            .send(publish(QoS::AtLeastOnce, tx))
            .await
            .expect("fits");
    }
    tokio::time::sleep(Duration::from_millis(100)).await; // gate is closed now
    for ticket in &mut tickets[1..] {
        assert!(matches!(ticket.abandon(), crate::connection::Abandoned::NotWritten));
    }
    let (tx, mut qos0) = publish_reply(false);
    harness
        .command_tx
        .send(publish(QoS::AtMostOnce, tx))
        .await
        .expect("queued");
    let answered = timeout(Duration::from_secs(2), &mut qos0.rx).await;
    assert!(
        answered.is_ok(),
        "QoS 0 publish still kept out 2 s after every parked caller gave up"
    );
    harness.cancel.cancel();
    let _ = timeout(Duration::from_secs(2), harness.join).await;
    peer.abort();
}

/// A publish that fits the broker's Maximum Packet Size only without a Topic Alias property
/// goes out without binding one, instead of being refused for a few bytes it does not need.
#[test]
fn publish_that_only_fits_without_a_new_alias_is_sent_without_one() {
    use crate::codec::OutboundTopicAlias;
    use crate::connection::topic_alias::OutboundTopicAliases;

    let message = PublishMessage {
        topic: ByteString::from_static("t/close-to-the-limit"),
        payload: Bytes::from(vec![7u8; 200]),
        properties: Default::default(),
    };
    let delivery = PublishDelivery {
        dup: false,
        retain: false,
        qos: QoS::AtMostOnce,
        packet_id: None,
    };
    let mut plain = BytesMut::new();
    encode_publish(&message, delivery, u32::MAX, &mut plain).expect("encode");
    let mut codec = V5Codec::with_max_packet_size(0);
    codec.set_max_outbound_size(u32::try_from(plain.len()).expect("small"));
    let mut framed = FramedWrite::new(tokio::io::sink(), codec);
    let mut aliases = OutboundTopicAliases::new(4);

    io::feed_publish(&mut framed, &mut aliases, &message, delivery).expect("fits without an alias");
    assert_eq!(framed.write_buffer().len(), plain.len());
    assert!(
        matches!(aliases.choose(&message.topic), Some(OutboundTopicAlias::Assign(_))),
        "no alias was bound"
    );
}

/// A one-byte topic gains bytes from a reused alias (its property outweighs the topic it
/// replaces): a publish that fits only without one goes out with the topic, and the binding
/// stays.
#[test]
fn publish_that_only_fits_without_its_bound_alias_is_sent_without_it() {
    use crate::codec::OutboundTopicAlias;
    use crate::connection::topic_alias::OutboundTopicAliases;

    let message = |payload: usize| PublishMessage {
        topic: ByteString::from_static("t"),
        payload: Bytes::from(vec![7u8; payload]),
        properties: Default::default(),
    };
    let delivery = PublishDelivery {
        dup: false,
        retain: false,
        qos: QoS::AtMostOnce,
        packet_id: None,
    };
    let mut plain = BytesMut::new();
    encode_publish(&message(200), delivery, u32::MAX, &mut plain).expect("encode");
    let mut codec = V5Codec::with_max_packet_size(0);
    codec.set_max_outbound_size(u32::try_from(plain.len()).expect("small"));
    let mut framed = FramedWrite::new(tokio::io::sink(), codec);
    let mut aliases = OutboundTopicAliases::new(4);
    // A small publish binds the alias.
    io::feed_publish(&mut framed, &mut aliases, &message(10), delivery).expect("binds");
    framed.write_buffer_mut().clear();

    io::feed_publish(&mut framed, &mut aliases, &message(200), delivery).expect("fits without the alias");
    assert_eq!(framed.write_buffer().len(), plain.len());
    assert!(
        matches!(aliases.choose(&message(0).topic), Some(OutboundTopicAlias::Reuse(_))),
        "the binding stays"
    );
}

/// A connection that fails while the resumed session's publishes are being resent leaves the
/// ones not resent yet, and the never-sent ones, in the carry for the next connection
/// ([MQTT-4.4.0-1]) instead of dropping them.
#[tokio::test(start_paused = true)]
async fn resend_cut_off_by_a_lost_connection_keeps_the_rest() {
    let (framed, _peer_end) = duplex_framed_write(); // peer never reads
    let carry: SessionCarry = Arc::new(std::sync::Mutex::new(Carry::default()));
    let mut tickets = Vec::new();
    {
        let mut slot = carry.lock().expect("test value");
        for index in 0..5u16 {
            let (reply, ticket) = publish_reply(true);
            tickets.push(ticket);
            slot.unacked.push(CarriedPublish {
                packet_id: NonZeroU16::new(index + 1).expect("test value"),
                message: PublishMessage {
                    topic: ByteString::from_static("t/resend"),
                    payload: Bytes::from(vec![0u8; 20 * 1024]),
                    properties: Default::default(),
                },
                retain: false,
                reply,
                expiry: None,
                seq: u64::from(index),
                refusals: 0,
            });
        }
        for _ in 0..2 {
            let (reply, ticket) = publish_reply(true);
            tickets.push(ticket);
            slot.unsent.push_back(PendingOutboundPublish {
                message: PublishMessage {
                    topic: ByteString::from_static("t/unsent"),
                    payload: Bytes::from_static(b"x"),
                    properties: Default::default(),
                },
                qos: QoS::AtLeastOnce,
                retain: false,
                reply,
            });
        }
    }

    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: nonzero!(16u16),
            session_carry: Some(Arc::clone(&carry)),
            ..Default::default()
        },
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    harness.cancel.cancel(); // the connection is lost while the resend is blocked in a flush
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    let slot = carry.lock().expect("test value");
    assert_eq!(
        slot.unacked.len(),
        5,
        "every unacknowledged publish stays session state"
    );
    assert_eq!(slot.unsent.len(), 2, "never-sent publishes go to the next connection");
}

/// A control packet queued behind bytes the read task could not flush (its PUBACKs, with a
/// large Receive Maximum) still obeys the cancel: `feed` alone would flush them inside
/// `poll_ready`, where nothing ends a flush to a broker that stopped reading.
#[tokio::test(start_paused = true)]
async fn control_packet_behind_a_full_buffer_still_obeys_the_cancel() {
    let (task_end, _peer_end) = tokio::io::duplex(64); // the broker stopped reading
    let mut framed = FramedWrite::new(task_end, V5Codec::with_max_packet_size(0));
    framed.write_buffer_mut().extend_from_slice(&[0u8; 16 * 1024]);
    let cancel = StopSignal::new();
    let shutdown_notify = StopSignal::new();
    let abort = FlushAbort::Hot {
        cancel: &cancel,
        shutdown_notify: &shutdown_notify,
        stall_limit: None,
        socket_written: None,
        blocked_progress: &AtomicU32::new(0),
    };
    let send = send_packet(&mut framed, Packet::PingRequest, abort);
    let cancel_soon = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        cancel.cancel();
        std::future::pending::<()>().await
    };
    let outcome = timeout(Duration::from_secs(2), async {
        tokio::select! {
            outcome = send => outcome,
            () = cancel_soon => unreachable!(),
        }
    })
    .await
    .expect("the cancel ends the send");
    assert!(outcome.is_err(), "a cancelled send reports the cancel");
}

/// A slow uplink: the broker drains the full socket a little at a time, and its PINGRESP
/// would wait behind the backlog for longer than Keep Alive. A full socket that drains
/// proves the broker alive, so the watchdog does not end the connection. Also under TLS or
/// WebSocket, which take the write task's buffer whole and drain it in their flush.
#[rstest]
#[case::plain_tcp(false)]
#[case::tls_or_websocket(true)]
#[tokio::test(start_paused = true)]
async fn a_full_socket_the_broker_keeps_draining_is_no_dead_broker(#[case] buffers_whole: bool) {
    use tokio::io::AsyncReadExt;

    let (task_end, mut peer_end) = tokio::io::duplex(DUPLEX_BUFFER);
    let codec = V5Codec::with_max_packet_size(0);
    let overrides = WriteSessionOverrides {
        keep_alive: Duration::from_secs(1),
        ..Default::default()
    };
    let harness = if buffers_whole {
        let written = Arc::new(AtomicBool::new(false));
        let writer = BuffersWhole {
            inner: task_end,
            pending: Vec::new(),
            written: Arc::clone(&written),
        };
        let overrides = WriteSessionOverrides {
            socket_written: Some(written),
            ..overrides
        };
        spawn_write_task(FramedWrite::new(writer, codec), overrides)
    } else {
        spawn_write_task(FramedWrite::new(task_end, codec), overrides)
    };
    // About 5 KiB/s, and never a packet back.
    let broker = tokio::spawn(async move {
        let mut buf = [0u8; 512];
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if peer_end.read(&mut buf).await.unwrap_or(0) == 0 {
                break;
            }
        }
    });
    let message = PublishMessage {
        topic: ByteString::from_static("t"),
        payload: Bytes::from(vec![b'x'; 1024]),
        properties: Default::default(),
    };
    let until = tokio::time::Instant::now() + Duration::from_secs(6);
    // A publish whose caller is gone is not sent: keep the tickets.
    let mut tickets = Vec::new();
    while tokio::time::Instant::now() < until {
        let (reply, ticket) = publish_reply(true);
        tickets.push(ticket);
        let publish = ClientCommand::Publish {
            message: message.clone(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        };
        if harness.command_tx.send(publish).await.is_err() {
            break;
        }
    }
    if harness.join.is_finished() {
        let outcome = harness.join.await.expect("join");
        panic!("the connection ended while the broker kept reading: {outcome:?}");
    }
    harness.cancel.cancel();
    broker.abort();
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

/// `shutdown()` waits for the SUBACK of a SUBSCRIBE already sent whose caller still waits,
/// before it stops the read task and sends DISCONNECT.
#[tokio::test(start_paused = true)]
async fn shutdown_waits_for_the_suback_of_a_subscribe_already_sent() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let (packet_id, reply_rx) = parts.subscribe(true);
    // The read task: delivers the SUBACK a little later, unless it was stopped before.
    let read_stop = parts.read_stop.clone();
    let (read_done_tx, read_done) = oneshot::channel();
    tokio::spawn(async move {
        tokio::select! {
            () = read_stop.cancelled() => {}
            () = tokio::time::sleep(Duration::from_millis(50)) => {
                control_tx.send(subscribe_ack(packet_id)).await.expect("suback");
                read_stop.cancelled().await;
            }
        }
        drop(read_done_tx);
    });
    let (mut framed, _peer) = duplex_framed_write();

    let outcome = parts.disconnect(&mut framed, Duration::from_secs(2), read_done).await;
    assert_eq!(outcome, WriteOutcome::Shutdown);
    let response = reply_rx.expect("caller").await.expect("reply");
    assert!(response.is_ok(), "{response:?}");
    assert!(parts.subscribed());
}

/// The same for an UNSUBSCRIBE: `shutdown()` waits for its UNSUBACK, which completes the
/// caller and takes the filter out of the registry.
#[tokio::test(start_paused = true)]
async fn shutdown_waits_for_the_unsuback_of_an_unsubscribe_already_sent() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    parts
        .registry
        .write()
        .expect("registry")
        .upsert(vec![(ByteString::from_static("t/1"), SubscriptionOptions::default())]);
    let packet_id = parts.inflight.alloc_subscribe().expect("alloc unsubscribe");
    let (reply, reply_rx) = oneshot::channel();
    parts.waiters.unsubscribe.insert(
        packet_id,
        PendingUnsubscribe {
            reply,
            filters: vec![ByteString::from_static("t/1")],
            watched_since: None,
        },
    );
    let read_stop = parts.read_stop.clone();
    let (read_done_tx, read_done) = oneshot::channel();
    tokio::spawn(async move {
        tokio::select! {
            () = read_stop.cancelled() => {}
            () = tokio::time::sleep(Duration::from_millis(50)) => {
                let ack = crate::codec::UnsubscribeAck {
                    packet_id,
                    properties: Vec::new(),
                    reason_string: None,
                    status: vec![crate::codec::UnsubscribeAckReason::Success],
                };
                control_tx
                    .send(ControlMessage::UnsubscribeAck { ack, generation: Generation(1) })
                    .await
                    .expect("unsuback");
                read_stop.cancelled().await;
            }
        }
        drop(read_done_tx);
    });
    let (mut framed, _peer) = duplex_framed_write();

    let outcome = parts.disconnect(&mut framed, Duration::from_secs(2), read_done).await;
    assert_eq!(outcome, WriteOutcome::Shutdown);
    let response = reply_rx.await.expect("reply");
    assert!(response.is_ok(), "{response:?}");
    assert!(!parts.subscribed(), "the UNSUBACK took the filter out");
}

/// A SUBACK the read task forwarded after the shutdown stopped it still updates the
/// subscription registry, though nobody waits for it any more.
#[tokio::test(start_paused = true)]
async fn a_suback_met_while_draining_is_applied() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let (packet_id, _) = parts.subscribe(false);
    control_tx.try_send(subscribe_ack(packet_id)).expect("suback");
    let (read_done_tx, read_done) = oneshot::channel::<()>();
    let read_stop = parts.read_stop.clone();
    tokio::spawn(async move {
        read_stop.cancelled().await;
        drop((read_done_tx, control_tx));
    });
    let (mut framed, _peer) = duplex_framed_write();

    let outcome = parts.disconnect(&mut framed, Duration::from_secs(2), read_done).await;
    assert_eq!(outcome, WriteOutcome::Shutdown);
    assert!(parts.subscribed(), "the SUBACK was dropped");
    assert!(!parts.inflight.subscribe_contains(packet_id));
}

/// A PUBACK the read task queued just before it exited completes its publish instead of
/// failing it as lost.
#[tokio::test(start_paused = true)]
async fn a_puback_queued_by_the_exited_read_task_completes_its_publish() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let packet_id = parts.inflight.alloc_publish().expect("alloc publish");
    let (reply, ticket) = publish_reply(true);
    parts.publish_waiters.insert(packet_id, reply);
    control_tx.try_send(publish_ack(packet_id)).expect("puback");
    let (mut framed, _peer) = duplex_framed_write();
    let mut targets = io::AckTargets {
        waiters: &mut parts.waiters,
        publish_waiters: &mut parts.publish_waiters,
        inflight: &mut parts.inflight,
        subscription_registry: &parts.registry,
        generation: Generation(1),
    };
    let mut reason = DisconnectReason::NormalDisconnection;

    io::drain_inbound_publish_acks_until_read_done(
        &mut framed,
        &mut parts.control_rx,
        &parts.pending_acks,
        &mut targets,
        None,
        FlushAbort::Graceful,
        &mut reason,
    )
    .await
    .expect("drain");
    let mut reply = ticket.rx;
    assert!(matches!(reply.try_recv(), Ok(Ok(_))), "the PUBACK was dropped");
    assert!(!parts.inflight.publish_contains(packet_id));
    assert_eq!(reason, DisconnectReason::NormalDisconnection);
}

/// A SUBACK with the wrong number of reason codes ends the session, but the PUBACKs queued
/// behind it still complete their publishes: the broker took those messages.
#[tokio::test(start_paused = true)]
async fn a_bad_suback_does_not_hold_back_the_pubacks_behind_it() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let (subscribe_id, _) = parts.subscribe(false);
    let publish_id = parts.inflight.alloc_publish().expect("alloc publish");
    let (reply, ticket) = publish_reply(true);
    parts.publish_waiters.insert(publish_id, reply);
    let ControlMessage::SubscribeAck { mut ack, generation } = subscribe_ack(subscribe_id) else {
        unreachable!()
    };
    ack.status.push(crate::codec::SubscribeAckReason::GrantedQos1);
    control_tx
        .try_send(ControlMessage::SubscribeAck { ack, generation })
        .expect("suback");
    control_tx.try_send(publish_ack(publish_id)).expect("puback");

    let queued = apply_queued_acks(
        &mut parts.control_rx,
        &mut parts.waiters,
        &mut parts.publish_waiters,
        &mut parts.inflight,
        &parts.registry,
        Generation(1),
    );
    assert!(queued.is_err(), "{queued:?}");
    let mut reply = ticket.rx;
    assert!(matches!(reply.try_recv(), Ok(Ok(_))), "the PUBACK was dropped");
    assert!(!parts.inflight.publish_contains(publish_id));
}

/// PUBACKs the read task handed over together each complete their publish.
#[tokio::test(start_paused = true)]
async fn pubacks_handed_over_together_complete_each_publish() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let mut acks = Vec::new();
    let mut tickets = Vec::new();
    for _ in 0..3 {
        let packet_id = parts.inflight.alloc_publish().expect("alloc publish");
        let (reply, ticket) = publish_reply(true);
        parts.publish_waiters.insert(packet_id, reply);
        let ControlMessage::PublishAck { ack, .. } = publish_ack(packet_id) else {
            unreachable!()
        };
        acks.push(ack);
        tickets.push(ticket);
    }
    control_tx
        .try_send(ControlMessage::PublishAcks {
            acks,
            generation: Generation(1),
        })
        .expect("pubacks");
    let (mut framed, _peer) = duplex_framed_write();
    let mut targets = io::AckTargets {
        waiters: &mut parts.waiters,
        publish_waiters: &mut parts.publish_waiters,
        inflight: &mut parts.inflight,
        subscription_registry: &parts.registry,
        generation: Generation(1),
    };
    let mut reason = DisconnectReason::NormalDisconnection;

    io::drain_inbound_publish_acks_until_read_done(
        &mut framed,
        &mut parts.control_rx,
        &parts.pending_acks,
        &mut targets,
        None,
        FlushAbort::Graceful,
        &mut reason,
    )
    .await
    .expect("drain");
    for ticket in tickets {
        let mut reply = ticket.rx;
        assert!(matches!(reply.try_recv(), Ok(Ok(_))), "a PUBACK was dropped");
    }
    assert_eq!(reason, DisconnectReason::NormalDisconnection);
}

/// When the shutdown budget runs out, a PUBACK already queued still completes its publish.
#[tokio::test(start_paused = true)]
async fn a_queued_puback_completes_its_publish_when_the_budget_runs_out() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let packet_id = parts.inflight.alloc_publish().expect("alloc publish");
    let (reply, ticket) = publish_reply(true);
    parts.publish_waiters.insert(packet_id, reply);
    // A parked publish larger than the pipe, which nobody reads: its flush never ends.
    let (parked, _parked_ticket) = publish_reply(true);
    parts.publish_waiters.parked.push_back(PendingOutboundPublish {
        message: PublishMessage {
            topic: ByteString::from_static("t/parked"),
            payload: Bytes::from(vec![0u8; 4 * DUPLEX_BUFFER]),
            properties: Default::default(),
        },
        qos: QoS::AtLeastOnce,
        retain: false,
        reply: parked,
    });
    control_tx.try_send(publish_ack(packet_id)).expect("puback");
    let (_read_done_tx, read_done) = oneshot::channel();
    let (mut framed, _peer) = duplex_framed_write();

    let outcome = parts
        .disconnect(&mut framed, Duration::from_millis(50), read_done)
        .await;
    assert_eq!(outcome, WriteOutcome::Shutdown);
    assert!(ticket.rx.await.expect("reply").is_ok(), "the queued PUBACK was dropped");
}

/// `shutdown()` cutting short the flush of what is buffered ahead of a SUBSCRIBE (PUBACKs the
/// read task could not flush) leaves the SUBSCRIBE unsent: its caller gets `ShuttingDown`, as
/// for one still queued, not `ConnectionLost`, which says the broker may have it.
#[tokio::test(start_paused = true)]
async fn a_subscribe_shutdown_stopped_in_the_flush_before_it_is_shutting_down() {
    use crate::codec::{Packet, Subscribe, SubscriptionOptions};

    let writer = OpensLater {
        open_at: Box::pin(tokio::time::sleep(Duration::from_secs(3600))),
        written: Arc::default(),
    };
    let mut framed = FramedWrite::new(writer, V5Codec::with_max_packet_size(0));
    framed.write_buffer_mut().extend_from_slice(&[0x40, 0x02, 0x00, 0x07]);
    let (cancel, shutdown_notify) = (StopSignal::new(), StopSignal::new());
    shutdown_notify.cancel();
    let blocked_progress = AtomicU32::new(0);
    let flush_abort = FlushAbort::Hot {
        cancel: &cancel,
        shutdown_notify: &shutdown_notify,
        stall_limit: None,
        socket_written: None,
        blocked_progress: &blocked_progress,
    };
    let subscribe = Packet::Subscribe(Subscribe {
        packet_id: nonzero!(1u16),
        id: None,
        user_properties: Vec::new(),
        topic_filters: vec![(ByteString::from_static("t/s"), SubscriptionOptions::default())],
    });

    let (error, outcome) = send_request(&mut framed, subscribe, flush_abort).await;
    assert!(matches!(error, Some(ClientError::ShuttingDown)), "{error:?}");
    assert_eq!(outcome, Err(WriteOutcome::Shutdown));
    assert_eq!(framed.write_buffer().len(), 4, "the SUBSCRIBE was not fed");
}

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

/// The graceful budget runs out while the drain's DISCONNECT waits for the socket: the last
/// attempt flushes it once the socket moves, and adds no second one ([MQTT-3.14.4-1]).
#[tokio::test(start_paused = true)]
async fn a_budget_that_runs_out_behind_the_disconnect_still_sends_it_once() {
    let (_control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let written = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = OpensLater {
        open_at: Box::pin(tokio::time::sleep(Duration::from_millis(120))),
        written: Arc::clone(&written),
    };
    let mut framed = FramedWrite::new(writer, V5Codec::with_max_packet_size(0));
    let (read_done_tx, read_done) = oneshot::channel();
    drop(read_done_tx);

    let outcome = parts
        .disconnect(&mut framed, Duration::from_millis(100), read_done)
        .await;
    assert_eq!(outcome, WriteOutcome::Shutdown);
    assert_eq!(
        disconnects_in(&written.lock().expect("written")),
        [DisconnectReason::NormalDisconnection]
    );
}

/// `shutdown()` while the flush in front of a protocol DISCONNECT, coalesced behind inbound
/// PUBACKs, waits for a full socket: the drain sends that DISCONNECT with its reason, so the
/// broker still publishes the Will, and no Normal Disconnection instead.
#[tokio::test(start_paused = true)]
async fn shutdown_during_the_flush_before_a_protocol_disconnect_keeps_its_reason() {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    let delivery = PublishDelivery {
        dup: false,
        retain: false,
        qos: QoS::AtMostOnce,
        packet_id: None,
    };
    // A publish that fills the pipe exactly: the broker is slow to read.
    let filling = (DUPLEX_BUFFER - 16..DUPLEX_BUFFER)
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
        .expect("a publish of exactly the pipe size");
    let (reply, _ticket) = publish_reply(true);
    harness
        .command_tx
        .send(ClientCommand::Publish {
            message: filling,
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        })
        .await
        .expect("publish");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.queue_inbound_acks(&[7]);
    harness
        .control_tx
        .try_send(ControlMessage::ProtocolDisconnect(DisconnectReason::ProtocolError))
        .expect("protocol disconnect");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.shutdown_notify.cancel();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut peer = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
    let mut frames = Vec::new();
    while let Ok(Some(Ok((frame, _)))) = timeout(Duration::from_secs(3), peer.next()).await {
        frames.push(match frame {
            DecodedFrame::Publish(_) => "PUBLISH".to_owned(),
            DecodedFrame::Control(Packet::PublishAck(ack)) => format!("PUBACK({})", ack.packet_id),
            DecodedFrame::Control(Packet::Disconnect(d)) => format!("DISCONNECT({:?})", d.reason_code),
            DecodedFrame::Control(other) => format!("{:?}", other.packet_type()),
        });
    }
    assert_eq!(frames, ["PUBLISH", "PUBACK(7)", "DISCONNECT(ProtocolError)"]);
    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("write task ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Shutdown);
}

/// The budget runs out while a protocol DISCONNECT the write task owes waits behind buffered
/// bytes: the last attempt sends it with its reason, not a Normal Disconnection.
#[tokio::test(start_paused = true)]
async fn a_budget_that_runs_out_before_an_owed_disconnect_keeps_its_reason() {
    let (_control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let written = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = OpensLater {
        open_at: Box::pin(tokio::time::sleep(Duration::from_millis(120))),
        written: Arc::clone(&written),
    };
    let mut framed = FramedWrite::new(writer, V5Codec::with_max_packet_size(0));
    framed.write_buffer_mut().extend_from_slice(&[0xC0, 0x00]); // a PINGREQ not yet written
    parts.pending_acks.owe_disconnect(DisconnectReason::TopicAliasInvalid);
    let (read_done_tx, read_done) = oneshot::channel();
    drop(read_done_tx);

    let outcome = parts
        .disconnect(&mut framed, Duration::from_millis(100), read_done)
        .await;
    assert_eq!(outcome, WriteOutcome::Shutdown);
    assert_eq!(
        disconnects_in(&written.lock().expect("written")),
        [DisconnectReason::TopicAliasInvalid]
    );
}

/// The budget runs out while a protocol error the read task found still waits in the control
/// channel: the last attempt sends its reason, so the broker still publishes the Will.
#[tokio::test(start_paused = true)]
async fn a_budget_that_runs_out_before_a_queued_protocol_error_keeps_its_reason() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let written = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = OpensLater {
        open_at: Box::pin(tokio::time::sleep(Duration::from_millis(120))),
        written: Arc::clone(&written),
    };
    let mut framed = FramedWrite::new(writer, V5Codec::with_max_packet_size(0));
    framed.write_buffer_mut().extend_from_slice(&[0xC0, 0x00]); // a PINGREQ not yet written
    control_tx
        .try_send(ControlMessage::ProtocolDisconnect(DisconnectReason::TopicAliasInvalid))
        .expect("protocol disconnect");
    let (_read_done_tx, read_done) = oneshot::channel();

    let outcome = parts
        .disconnect(&mut framed, Duration::from_millis(100), read_done)
        .await;
    assert_eq!(outcome, WriteOutcome::Shutdown);
    assert_eq!(
        disconnects_in(&written.lock().expect("written")),
        [DisconnectReason::TopicAliasInvalid]
    );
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

/// The session is cancelled (the read task ended on the protocol error) while the flush in
/// front of the protocol DISCONNECT waits for a full socket: the DISCONNECT still goes out
/// with its reason once the socket moves, and the transport is closed after it, as a shutdown
/// does: TLS sends its close_notify and WebSocket its Close frame, which brokers otherwise log
/// as an abrupt end.
#[tokio::test(start_paused = true)]
async fn a_cancel_during_the_flush_before_a_protocol_disconnect_still_sends_it() {
    let (task_end, peer_end) = tokio::io::duplex(DUPLEX_BUFFER);
    let closed = Arc::new(AtomicBool::new(false));
    let framed = FramedWrite::new(
        ShutdownSeen {
            inner: task_end,
            closed: Arc::clone(&closed),
        },
        V5Codec::with_max_packet_size(0),
    );
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    let (reply, _ticket) = publish_reply(true);
    harness
        .command_tx
        .send(ClientCommand::Publish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        })
        .await
        .expect("publish");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness
        .control_tx
        .try_send(ControlMessage::ProtocolDisconnect(DisconnectReason::ProtocolError))
        .expect("protocol disconnect");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.cancel.cancel();
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(frames_on(peer_end).await, ["PUBLISH", "DISCONNECT(ProtocolError)"]);
    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("write task ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    assert!(
        closed.load(Ordering::Acquire),
        "the transport stays open after the DISCONNECT"
    );
}

/// `shutdown()` cuts short the flush in front of a re-authentication AUTH, which the write
/// task took up behind inbound PUBACKs: the drain still sends it, before the DISCONNECT.
#[tokio::test(start_paused = true)]
async fn shutdown_during_the_flush_before_an_auth_still_sends_it() {
    use crate::codec::{Auth, AuthReasonCode};
    use crate::connection::channels::OutboundAuth;

    let (framed, peer_end) = duplex_framed_write();
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    let (reply, _ticket) = publish_reply(true);
    harness
        .command_tx
        .send(ClientCommand::Publish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        })
        .await
        .expect("publish");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.queue_inbound_acks(&[7]);
    let auth = Auth {
        reason_code: AuthReasonCode::ContinueAuth,
        auth_method: Some("m".into()),
        ..Auth::default()
    };
    harness
        .control_tx
        .try_send(ControlMessage::Auth(Box::new(OutboundAuth {
            auth,
            written: Arc::default(),
        })))
        .expect("auth");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.shutdown_notify.cancel();
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert_eq!(
        frames_on(peer_end).await,
        ["PUBLISH", "PUBACK(7)", "AUTH", "DISCONNECT(NormalDisconnection)"]
    );
}

/// A re-authentication AUTH that `shutdown()` left in the buffer behind a full socket is not
/// counted as written: its `ack_timeout` would run while it has not left, and the timed-out
/// exchange would end the drain with a DISCONNECT 0x80.
#[tokio::test(start_paused = true)]
async fn an_auth_the_drain_has_not_sent_yet_is_not_counted_as_written() {
    use crate::codec::{Auth, AuthReasonCode};
    use crate::connection::channels::OutboundAuth;

    let (framed, peer_end) = duplex_framed_write();
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    let (reply, _ticket) = publish_reply(true);
    harness
        .command_tx
        .send(ClientCommand::Publish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        })
        .await
        .expect("publish");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let written: Arc<std::sync::OnceLock<tokio::time::Instant>> = Arc::default();
    let auth = Auth {
        reason_code: AuthReasonCode::ContinueAuth,
        auth_method: Some("m".into()),
        ..Auth::default()
    };
    harness
        .control_tx
        .try_send(ControlMessage::Auth(Box::new(OutboundAuth {
            auth,
            written: Arc::clone(&written),
        })))
        .expect("auth");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.shutdown_notify.cancel();
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert!(written.get().is_none(), "AUTH still behind the full socket");
    assert_eq!(
        frames_on(peer_end).await,
        ["PUBLISH", "AUTH", "DISCONNECT(NormalDisconnection)"]
    );
}

/// `shutdown()` while a SUBSCRIBE already in the buffer waits for a full socket: the drain
/// sends it and waits for its SUBACK, which completes the caller, and its Packet Identifier
/// stays taken until then (no publish of the drain may reuse it).
#[tokio::test(start_paused = true)]
async fn shutdown_during_a_subscribe_flush_waits_for_its_suback() {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            read_task_runs: true,
            ..WriteSessionOverrides::default()
        },
    );
    let (reply, _ticket) = publish_reply(true);
    harness
        .command_tx
        .send(ClientCommand::Publish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        })
        .await
        .expect("publish");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (subscribed, subscribe_rx) = oneshot::channel();
    harness
        .command_tx
        .send(ClientCommand::Subscribe {
            id: None,
            filters: vec![(ByteString::from_static("t/s"), SubscriptionOptions::default())],
            reply: subscribed,
        })
        .await
        .expect("subscribe");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.shutdown_notify.cancel();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut peer = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
    let subscribe_id = loop {
        let frame = timeout(Duration::from_secs(1), peer.next())
            .await
            .expect("a frame")
            .expect("open")
            .expect("decodes");
        if let DecodedFrame::Control(Packet::Subscribe(subscribe)) = frame.0 {
            break subscribe.packet_id;
        }
    };
    harness
        .control_tx
        .try_send(subscribe_ack(subscribe_id))
        .expect("suback");
    let answer = timeout(Duration::from_secs(1), subscribe_rx)
        .await
        .expect("answered")
        .expect("reply");
    assert!(answer.is_ok(), "{answer:?}");
}

/// A SUBACK with the wrong number of reason codes ends the session with a DISCONNECT 0x82,
/// and a PUBACK queued behind it still completes its publish: the broker took that message.
#[tokio::test(start_paused = true)]
async fn a_bad_suback_ends_the_session_but_completes_the_puback_behind_it() {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    let (reply, ticket) = publish_reply(true);
    harness
        .command_tx
        .send(ClientCommand::Publish {
            message: PublishMessage {
                topic: ByteString::from_static("t/a"),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply,
        })
        .await
        .expect("publish");
    let (subscribed, _subscribe_rx) = oneshot::channel();
    harness
        .command_tx
        .send(ClientCommand::Subscribe {
            id: None,
            filters: vec![(ByteString::from_static("t/s"), SubscriptionOptions::default())],
            reply: subscribed,
        })
        .await
        .expect("subscribe");
    let mut peer = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
    let (mut publish_id, mut subscribe_id) = (None, None);
    while publish_id.is_none() || subscribe_id.is_none() {
        let frame = timeout(Duration::from_secs(2), peer.next())
            .await
            .expect("a frame")
            .expect("open")
            .expect("decodes");
        match frame.0 {
            DecodedFrame::Publish(publish) => publish_id = publish.meta.packet_id,
            DecodedFrame::Control(Packet::Subscribe(subscribe)) => subscribe_id = Some(subscribe.packet_id),
            _ => {}
        }
    }
    let ControlMessage::SubscribeAck { mut ack, generation } = subscribe_ack(subscribe_id.expect("subscribe id"))
    else {
        unreachable!()
    };
    ack.status.push(crate::codec::SubscribeAckReason::GrantedQos1);
    harness
        .control_tx
        .try_send(ControlMessage::SubscribeAck { ack, generation })
        .expect("suback");
    harness
        .control_tx
        .try_send(publish_ack(publish_id.expect("publish id")))
        .expect("puback");

    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("write task ends")
        .expect("join");
    assert!(matches!(outcome, WriteOutcome::Protocol(_)), "{outcome:?}");
    assert!(matches!(ticket.rx.await, Ok(Ok(_))), "the PUBACK was dropped");
    let frame = timeout(Duration::from_secs(2), peer.next()).await.expect("a frame");
    assert!(
        matches!(
            frame,
            Some(Ok((DecodedFrame::Control(Packet::Disconnect(ref d)), _))) if d.reason_code == DisconnectReason::ProtocolError
        ),
        "{frame:?}"
    );
}

/// A bad SUBACK still queued when the read task's end cancels the write task: the DISCONNECT
/// says 0x82, but the outcome stays `Cancelled`, so the read task's reason (a broker DISCONNECT,
/// a closed inbound sink) decides the session's end.
#[tokio::test(start_paused = true)]
async fn a_bad_suback_left_at_a_cancel_leaves_the_end_to_the_read_task() {
    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    let (subscribed, _subscribe_rx) = oneshot::channel();
    harness
        .command_tx
        .send(ClientCommand::Subscribe {
            id: None,
            filters: vec![(ByteString::from_static("t/s"), SubscriptionOptions::default())],
            reply: subscribed,
        })
        .await
        .expect("subscribe");
    let mut peer = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
    let subscribe_id = loop {
        let frame = timeout(Duration::from_secs(2), peer.next())
            .await
            .expect("a frame")
            .expect("open")
            .expect("decodes");
        if let DecodedFrame::Control(Packet::Subscribe(subscribe)) = frame.0 {
            break subscribe.packet_id;
        }
    };
    let ControlMessage::SubscribeAck { mut ack, generation } = subscribe_ack(subscribe_id) else {
        unreachable!()
    };
    ack.status.push(crate::codec::SubscribeAckReason::GrantedQos1);
    harness
        .control_tx
        .try_send(ControlMessage::SubscribeAck { ack, generation })
        .expect("suback");
    harness.cancel.cancel();

    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("write task ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    let frame = timeout(Duration::from_secs(2), peer.next()).await.expect("a frame");
    assert!(
        matches!(
            frame,
            Some(Ok((DecodedFrame::Control(Packet::Disconnect(ref d)), _))) if d.reason_code == DisconnectReason::ProtocolError
        ),
        "{frame:?}"
    );
}

/// A wait on a full inbound handoff that ends between two keep-alive ticks: the PINGRESP may
/// still sit unread behind it, so the watchdog gives the broker another interval instead of
/// ending the connection, and fires once an interval passes with no hold-up.
#[tokio::test(start_paused = true)]
async fn a_handoff_wait_between_two_pings_is_no_dead_broker() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::codec::{DecodedFrame, Packet};

    let (framed, peer_end) = duplex_framed_write();
    let handoff_stalled: Arc<crate::connection::read::HandoffStall> = Arc::default();
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            keep_alive: Duration::from_secs(10),
            handoff_stalled: Arc::clone(&handoff_stalled),
            ..Default::default()
        },
    );
    let pings = Arc::new(AtomicUsize::new(0));
    let broker = tokio::spawn({
        let pings = Arc::clone(&pings);
        async move {
            let mut framed = FramedRead::new(peer_end, V5Codec::with_max_packet_size(0));
            while let Some(Ok((DecodedFrame::Control(Packet::PingRequest), _))) = framed.next().await {
                pings.fetch_add(1, Ordering::Relaxed);
            }
        }
    });

    tokio::time::sleep(Duration::from_secs(12)).await;
    assert_eq!(pings.load(Ordering::Relaxed), 1, "the first PINGREQ");
    let stall = handoff_stalled.begin();
    tokio::time::sleep(Duration::from_secs(3)).await;
    drop(stall);
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert!(
        !harness.join.is_finished(),
        "no PINGRESP timeout behind the client's own wait"
    );
    assert_eq!(pings.load(Ordering::Relaxed), 2, "a fresh PINGREQ instead");

    let outcome = timeout(Duration::from_secs(15), harness.join)
        .await
        .expect("a silent broker still ends the connection")
        .expect("join");
    assert!(
        matches!(
            outcome,
            WriteOutcome::Transport(TransportError::Unresponsive {
                awaited: crate::error::Awaited::PingResp,
                ..
            })
        ),
        "{outcome:?}"
    );
    broker.abort();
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

/// Publishes the last connection never sent go out in writes of about 1 MiB when the new
/// broker's window takes them all, not in one buffer as large as all of them.
#[tokio::test]
async fn unsent_publishes_replayed_on_a_new_connection_go_out_in_bounded_writes() {
    let unsent = (0..3)
        .map(|_| {
            let (reply, ticket) = publish_reply(true);
            std::mem::forget(ticket);
            PendingOutboundPublish {
                message: message_of(600 * 1024),
                qos: QoS::AtLeastOnce,
                retain: false,
                reply,
            }
        })
        .collect();
    let mut publish_waiters = PublishWaiters::with_carry(Some(carry_with(Vec::new(), unsent)), true);
    let mut inflight = InflightPots::new(nonzero!(16u16));
    let largest = Arc::new(AtomicUsize::new(0));
    let writer = LargestWrite {
        inner: tokio::io::sink(),
        largest: Arc::clone(&largest),
    };
    let mut framed = FramedWrite::new(writer, V5Codec::with_max_packet_size(0));
    let limits = BrokerPublishLimits {
        max_qos: QoS::AtLeastOnce,
        retain_available: true,
    };

    resend_carried(
        &mut framed,
        &mut inflight,
        &mut publish_waiters,
        limits,
        FlushAbort::Graceful,
    )
    .await
    .expect("resend");
    let largest = largest.load(Ordering::Relaxed);
    assert!(largest > 0 && largest < 3 * 600 * 1024, "one write of {largest} bytes");
}

/// `shutdown()` cuts the resend of carried publishes short on a socket that does not drain:
/// what is left, resent or never sent, is checked against the new broker's limits before it
/// waits for the drain, so a retained publish to a broker that withdrew Retain fails instead
/// of being sent.
#[tokio::test(start_paused = true)]
async fn carried_publishes_left_by_a_shutdown_are_checked_against_the_broker() {
    let (first, _first_ticket) = publish_reply(true);
    let (retained, retained_ticket) = publish_reply(true);
    let unacked = vec![
        CarriedPublish {
            packet_id: nonzero!(1u16),
            message: message_of(20 * 1024),
            retain: false,
            reply: first,
            expiry: None,
            seq: 0,
            refusals: 0,
        },
        CarriedPublish {
            packet_id: nonzero!(2u16),
            message: message_of(16),
            retain: true,
            reply: retained,
            expiry: None,
            seq: 1,
            refusals: 0,
        },
    ];
    let (unsent_retained, unsent_ticket) = publish_reply(true);
    let unsent = vec![PendingOutboundPublish {
        message: message_of(16),
        qos: QoS::AtLeastOnce,
        retain: true,
        reply: unsent_retained,
    }];
    let mut publish_waiters = PublishWaiters::with_carry(Some(carry_with(unacked, unsent)), true);
    let mut inflight = InflightPots::new(nonzero!(16u16));
    let writer = OpensLater {
        open_at: Box::pin(tokio::time::sleep(Duration::from_secs(3600))),
        written: Arc::default(),
    };
    let mut framed = FramedWrite::new(writer, V5Codec::with_max_packet_size(0));
    let (cancel, shutdown_notify) = (StopSignal::new(), StopSignal::new());
    shutdown_notify.cancel();
    let blocked_progress = AtomicU32::new(0);
    let flush_abort = FlushAbort::Hot {
        cancel: &cancel,
        shutdown_notify: &shutdown_notify,
        stall_limit: None,
        socket_written: None,
        blocked_progress: &blocked_progress,
    };
    let limits = BrokerPublishLimits {
        max_qos: QoS::AtLeastOnce,
        retain_available: false,
    };

    let resent = resend_carried(&mut framed, &mut inflight, &mut publish_waiters, limits, flush_abort).await;
    assert_eq!(resent, Err(WriteOutcome::Shutdown));
    assert!(
        publish_waiters.resend_parked.is_empty() && publish_waiters.parked.is_empty(),
        "nothing left to send"
    );
    for ticket in [retained_ticket, unsent_ticket] {
        let mut rx = ticket.rx;
        assert!(matches!(rx.try_recv(), Ok(Err(_))), "the retained publish failed");
    }
}

/// A flush that stops because the task used up its cooperative budget found no full socket: it
/// is no sign of a live broker, and counting it kept the watchdogs from ever firing under load.
#[tokio::test]
async fn a_spent_budget_is_no_blocked_flush() {
    let (socket, mut broker) = tokio::io::duplex(64);
    // A task of its own, like the write task: polled with a cooperative budget.
    tokio::spawn(async move {
        let mut framed = FramedWrite::new(socket, V5Codec::with_max_packet_size(0));
        framed.write_buffer_mut().extend_from_slice(&[0xC0, 0x00]);
        let (cancel, shutdown_notify) = (StopSignal::new(), StopSignal::new());
        let blocked_progress = AtomicU32::new(0);
        let flush_abort = FlushAbort::Hot {
            cancel: &cancel,
            shutdown_notify: &shutdown_notify,
            stall_limit: None,
            socket_written: None,
            blocked_progress: &blocked_progress,
        };
        let mut flush = Box::pin(flush_writes(&mut framed, flush_abort));
        std::future::poll_fn(|cx| {
            while let std::task::Poll::Ready(unit) = tokio::task::coop::poll_proceed(cx) {
                unit.made_progress();
            }
            assert!(flush.as_mut().poll(cx).is_pending(), "flushed with a spent budget");
            std::task::Poll::Ready(())
        })
        .await;
        assert_eq!(flush.await, Ok(()));
        assert_eq!(blocked_progress.load(Ordering::Relaxed), 0, "counted as blocked");

        // A full socket that the broker then reads is one.
        let flush_abort = FlushAbort::Hot {
            cancel: &cancel,
            shutdown_notify: &shutdown_notify,
            stall_limit: None,
            socket_written: None,
            blocked_progress: &blocked_progress,
        };
        framed.write_buffer_mut().extend_from_slice(&[0; 100]);
        let reader = tokio::spawn(async move {
            let mut read = vec![0; 102];
            tokio::io::AsyncReadExt::read_exact(&mut broker, &mut read)
                .await
                .expect("read");
        });
        assert_eq!(flush_writes(&mut framed, flush_abort).await, Ok(()));
        reader.await.expect("broker");
        assert!(blocked_progress.load(Ordering::Relaxed) > 0, "a full socket that moved");
    })
    .await
    .expect("write task");
}

/// A PUBACK that frees a slot of the broker's window while the connection is being lost sends no
/// parked publish into it: the publish was never written and goes to the next connection as one,
/// not as an unacknowledged one resent with DUP.
#[tokio::test(start_paused = true)]
async fn a_lost_connection_sends_no_parked_publish() {
    let gate = FlushGate::default();
    let framed = FramedWrite::new(gate.clone(), V5Codec::with_max_packet_size(0));
    let carry: SessionCarry = Arc::new(std::sync::Mutex::new(Carry::default()));
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: nonzero!(1u16),
            session_carry: Some(Arc::clone(&carry)),
            ..Default::default()
        },
    );
    let publish = |reply| ClientCommand::Publish {
        message: PublishMessage {
            topic: ByteString::from_static("t/parked"),
            payload: Bytes::from_static(b"x"),
            properties: Default::default(),
        },
        qos: QoS::AtLeastOnce,
        retain: false,
        reply,
    };
    let (first_tx, mut first) = publish_reply(true);
    let (second_tx, _second) = publish_reply(true);
    harness.command_tx.send(publish(first_tx)).await.expect("first");
    harness.command_tx.send(publish(second_tx)).await.expect("second");
    tokio::time::sleep(Duration::from_millis(100)).await; // the second waits for the slot

    // The flush after the PUBACK hangs until the connection is lost.
    gate.close();
    harness
        .control_tx
        .try_send(ControlMessage::PublishAck {
            ack: PublishAck {
                packet_id: nonzero!(1u16),
                reason_code: PublishAckReason::Success,
                properties: Vec::new(),
                reason_string: None,
            },
            generation: Generation(1),
        })
        .expect("PUBACK");
    let acked = timeout(Duration::from_secs(2), &mut first.rx).await.expect("answered");
    assert!(matches!(acked, Ok(Ok(_))), "{acked:?}");
    harness.cancel.cancel();
    gate.open();

    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    let slot = carry.lock().expect("test value");
    assert_eq!(slot.unsent.len(), 1, "the parked publish was never sent");
    assert!(slot.unacked.is_empty(), "nothing to resend");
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

/// Carried publishes are not written to a connection that ended before the write task first
/// ran: they stay in the carry for the next one.
#[tokio::test(start_paused = true)]
async fn a_cancelled_connection_gets_no_carried_publish() {
    let (task_end, _peer) = tokio::io::duplex(1 << 20);
    let framed = FramedWrite::new(task_end, V5Codec::with_max_packet_size(0));
    let mut tickets = Vec::new();
    let unsent = (0..2)
        .map(|_| {
            let (reply, ticket) = publish_reply(true);
            tickets.push(ticket);
            PendingOutboundPublish {
                message: message_of(10),
                qos: QoS::AtLeastOnce,
                retain: false,
                reply,
            }
        })
        .collect();
    let carry = carry_with(Vec::new(), unsent);
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: nonzero!(16u16),
            session_carry: Some(Arc::clone(&carry)),
            ..Default::default()
        },
    );
    harness.cancel.cancel(); // before the task's first poll
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    let slot = carry.lock().expect("test value");
    assert_eq!(slot.unsent.len(), 2, "still never sent");
    assert!(slot.unacked.is_empty(), "nothing was written");
}

/// [MQTT-4.3.2-4] The read task queued the PUBACKs of messages the application took (the
/// writer busy in a flush), then asked for DISCONNECT 0x93, and the connection is cancelled: the
/// PUBACKs still go out before the DISCONNECT, or the broker redelivers those messages.
#[tokio::test(start_paused = true)]
async fn queued_pubacks_go_out_before_the_last_disconnect_of_a_cancelled_connection() {
    let (framed, peer_end) = duplex_framed_write();
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    let (reply, _ticket) = publish_reply(true);
    harness
        .command_tx
        .send(ClientCommand::Publish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        })
        .await
        .expect("publish");
    tokio::time::sleep(Duration::from_millis(50)).await;
    // The read task: writer busy, so PUBACKs 1 and 2 go to the pending queue (+ AcksPending),
    // then the third PUBLISH exceeds RM 2: DISCONNECT 0x93, read task exits, supervisor cancels.
    harness.queue_inbound_acks(&[1, 2]);
    harness
        .control_tx
        .try_send(ControlMessage::ProtocolDisconnect(
            DisconnectReason::ReceiveMaximumExceeded,
        ))
        .expect("protocol disconnect");
    harness.cancel.cancel();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let frames = frames_on(peer_end).await;
    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("write task ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    assert_eq!(
        frames,
        [
            "PUBLISH",
            "PUBACK(1)",
            "PUBACK(2)",
            "DISCONNECT(ReceiveMaximumExceeded)"
        ],
        "got {frames:?}"
    );
}

/// A mid-burst flush hangs, the connection is cancelled, then the socket moves before the
/// write task runs again: the drain takes no further publish into the ended connection.
#[tokio::test(start_paused = true)]
async fn a_drain_takes_no_publish_after_its_connection_ended() {
    let gate = FlushGate::default();
    let framed = FramedWrite::new(gate.clone(), V5Codec::with_max_packet_size(0));
    let carry: SessionCarry = Arc::new(std::sync::Mutex::new(Carry::default()));
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: nonzero!(16u16),
            session_carry: Some(Arc::clone(&carry)),
            ..Default::default()
        },
    );
    let publish = |len: usize, reply| ClientCommand::Publish {
        message: message_of(len),
        qos: QoS::AtLeastOnce,
        retain: false,
        reply,
    };
    gate.close();
    let (r1, _t1) = publish_reply(true);
    let (r2, _t2) = publish_reply(true);
    harness.command_tx.send(publish(600 * 1024, r1)).await.expect("p1");
    harness.command_tx.send(publish(600 * 1024, r2)).await.expect("p2");
    tokio::time::sleep(Duration::from_millis(100)).await; // mid-burst flush (1.2 MiB) hangs
    let (r3, _t3) = publish_reply(true);
    harness.command_tx.send(publish(10, r3)).await.expect("p3");
    harness.cancel.cancel(); // read task ended, supervisor cancels
    gate.open(); // the socket moves before the writer is polled
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    let slot = carry.lock().expect("test value");
    assert_eq!(slot.unacked.len(), 2, "only the two written before the cancel");
}

/// [MQTT-4.3.3-9] The coalescer takes a QoS 2 refusal behind a queued PUBACK and `shutdown()`
/// cuts the flush in front of it short: the drain still sends the refusal (0x50 is PUBREC).
#[tokio::test(start_paused = true)]
async fn a_qos2_refusal_survives_a_shutdown_that_cuts_its_flush_short() {
    use crate::codec::Packet;
    let (framed, peer_end) = duplex_framed_write();
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
    let (reply, _ticket) = publish_reply(true);
    harness
        .command_tx
        .send(ClientCommand::Publish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        })
        .await
        .expect("publish");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.queue_inbound_acks(&[7]);
    harness
        .control_tx
        .try_send(ControlMessage::RefuseQos2(Packet::PublishReceived(PublishAck {
            packet_id: nonzero!(9u16),
            reason_code: PublishAckReason::ImplementationSpecificError,
            properties: Vec::new(),
            reason_string: None,
        })))
        .expect("refusal");
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.shutdown_notify.cancel();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let frames = frames_on(peer_end).await;
    assert_eq!(
        frames,
        ["PUBLISH", "PUBACK(7)", "80", "DISCONNECT(NormalDisconnection)"]
    );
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

/// The resend of carried publishes waits in a mid-way flush when the connection ends, and the
/// socket moves before the resend runs again: what it has not written yet stays for the next
/// connection instead of going into the one that ended, unacknowledged ones (flushed one by
/// one) as well as never sent ones (flushed per MiB).
#[rstest::rstest]
#[case::unacknowledged(true, 2)]
#[case::never_sent(false, 1)]
#[tokio::test(start_paused = true)]
async fn a_carried_resend_takes_no_publish_after_its_connection_ended(
    #[case] unacknowledged: bool,
    #[case] left_over: usize,
) {
    let mut tickets = Vec::new();
    let mut reply = || {
        let (reply, ticket) = publish_reply(true);
        tickets.push(ticket);
        reply
    };
    let (unacked, unsent): (Vec<_>, Vec<_>) = if unacknowledged {
        let unacked = (1..=3u16)
            .map(|id| CarriedPublish {
                packet_id: NonZeroU16::new(id).expect("id"),
                message: message_of(600 * 1024),
                retain: false,
                reply: reply(),
                expiry: None,
                seq: u64::from(id),
                refusals: 0,
            })
            .collect();
        (unacked, Vec::new())
    } else {
        let unsent = (0..3)
            .map(|_| PendingOutboundPublish {
                message: message_of(600 * 1024),
                qos: QoS::AtLeastOnce,
                retain: false,
                reply: reply(),
            })
            .collect();
        (Vec::new(), unsent)
    };
    let mut publish_waiters = PublishWaiters::with_carry(Some(carry_with(unacked, unsent)), true);
    let mut inflight = InflightPots::new(nonzero!(16u16));
    let gate = FlushGate::default();
    gate.close();
    let mut framed = FramedWrite::new(gate.clone(), V5Codec::with_max_packet_size(0));
    let (cancel, shutdown_notify) = (StopSignal::new(), StopSignal::new());
    let blocked_progress = AtomicU32::new(0);
    let flush_abort = FlushAbort::Hot {
        cancel: &cancel,
        shutdown_notify: &shutdown_notify,
        stall_limit: None,
        socket_written: None,
        blocked_progress: &blocked_progress,
    };
    let limits = BrokerPublishLimits {
        max_qos: QoS::AtLeastOnce,
        retain_available: true,
    };

    let (resent, ()) = tokio::join!(
        resend_carried(&mut framed, &mut inflight, &mut publish_waiters, limits, flush_abort),
        async {
            tokio::time::sleep(Duration::from_millis(100)).await; // a mid-way flush hangs
            cancel.cancel();
            gate.open(); // the socket moves before the resend is polled
        }
    );
    assert_eq!(resent, Err(WriteOutcome::Cancelled));
    assert_eq!(
        publish_waiters.waiting_for_window(),
        left_over,
        "what was not written waits for the next connection"
    );
}

/// A burst of PUBACKs frees the window for three large parked publishes; the flush between
/// them hangs, the connection ends, then the socket moves before the write task runs again:
/// the third stays parked for the next connection instead of going into the one that ended.
#[tokio::test(start_paused = true)]
async fn parked_publishes_stop_once_their_connection_ended() {
    let gate = FlushGate::default();
    let framed = FramedWrite::new(gate.clone(), V5Codec::with_max_packet_size(0));
    let carry: SessionCarry = Arc::new(std::sync::Mutex::new(Carry::default()));
    let harness = spawn_write_task(
        framed,
        WriteSessionOverrides {
            inflight_capacity: nonzero!(3u16),
            session_carry: Some(Arc::clone(&carry)),
            ..Default::default()
        },
    );
    let mut tickets = Vec::new();
    for len in [10, 10, 10, 600 * 1024, 600 * 1024, 600 * 1024] {
        let (reply, ticket) = publish_reply(true);
        tickets.push(ticket);
        harness
            .command_tx
            .send(ClientCommand::Publish {
                message: message_of(len),
                qos: QoS::AtLeastOnce,
                retain: false,
                reply,
            })
            .await
            .expect("publish");
        if len == 10 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    tokio::time::sleep(Duration::from_millis(50)).await; // three in flight, three parked
    gate.close_writes();
    let acks = [1u16, 2, 3].map(|id| {
        let ControlMessage::PublishAck { ack, .. } = publish_ack(NonZeroU16::new(id).expect("id")) else {
            unreachable!()
        };
        ack
    });
    harness
        .control_tx
        .try_send(ControlMessage::PublishAcks {
            acks: acks.to_vec(),
            generation: Generation(1),
        })
        .expect("acks");
    tokio::time::sleep(Duration::from_millis(100)).await; // the flush of 1.2 MiB hangs
    harness.cancel.cancel();
    gate.open(); // the socket moves before the write task is polled
    let outcome = timeout(Duration::from_secs(2), harness.join)
        .await
        .expect("ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    let slot = carry.lock().expect("test value");
    assert_eq!(slot.unacked.len(), 2, "only the two written before the cancel");
    assert_eq!(slot.unsent.len(), 1, "the third waits for the next connection");
}
