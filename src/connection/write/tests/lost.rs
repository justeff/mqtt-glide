//! A connection that ends: its last DISCONNECT, and what it leaves for the next one.

use super::*;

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
    (harness.queue_acks)(&[7]);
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
        .send(ClientCommand::Publish(PendingOutboundPublish {
            message: filling,
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        }))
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
        .send(ClientCommand::Publish(PendingOutboundPublish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        }))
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
        .send(ClientCommand::Publish(PendingOutboundPublish {
            message: PublishMessage {
                topic: ByteString::from_static("t/a"),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply,
        }))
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
    let ControlMessage::SubscribeAck(mut ack) = subscribe_ack(subscribe_id.expect("subscribe id")) else {
        unreachable!()
    };
    ack.status.push(crate::codec::SubscribeAckReason::GrantedQos1);
    harness
        .control_tx
        .try_send(ControlMessage::SubscribeAck(ack))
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

/// The broker answers a SUBSCRIBE while its flush is not done yet, and the session ends: the SUBACK
/// already queued still answers the caller.
#[tokio::test(start_paused = true)]
async fn a_suback_queued_during_the_subscribe_flush_survives_the_end() {
    use tokio::io::AsyncReadExt;

    // Room for four bytes: the peer reads the Packet Identifier while the rest still waits.
    let (task_end, mut peer) = tokio::io::duplex(4);
    let framed = FramedWrite::new(task_end, V5Codec::with_max_packet_size(0));
    let harness = spawn_write_task(framed, WriteSessionOverrides::default());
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
    let mut head = [0; 4];
    peer.read_exact(&mut head).await.expect("head of the SUBSCRIBE");
    let packet_id = NonZeroU16::new(u16::from_be_bytes([head[2], head[3]])).expect("id");
    harness.control_tx.try_send(subscribe_ack(packet_id)).expect("suback");
    harness.cancel.cancel();

    let outcome = timeout(Duration::from_secs(3), harness.join)
        .await
        .expect("write task ends")
        .expect("join");
    assert_eq!(outcome, WriteOutcome::Cancelled);
    let response = subscribe_rx.await.expect("reply");
    assert!(response.is_ok(), "{response:?}");
}

/// A resend counts the Message Expiry Interval down, but "deliver only at once" stays that.
#[tokio::test(start_paused = true)]
async fn the_expiry_of_a_resend_counts_down_from_what_was_set() {
    let clock = |interval| {
        let mut message = PublishMessage::new("t", "x");
        message.properties.message_expiry_interval = Some(interval);
        ExpiryClock::start(&message)
    };
    let (ten, one) = (clock(10).expect("counts"), clock(1).expect("counts"));
    assert!(clock(0).is_none());
    tokio::time::advance(Duration::from_secs(4)).await;
    assert_eq!((ten.remaining(), one.remaining()), (6, 1));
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
    let ControlMessage::SubscribeAck(mut ack) = subscribe_ack(subscribe_id) else {
        unreachable!()
    };
    ack.status.push(crate::codec::SubscribeAckReason::GrantedQos1);
    harness
        .control_tx
        .try_send(ControlMessage::SubscribeAck(ack))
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
    let publish = |reply| {
        ClientCommand::Publish(PendingOutboundPublish {
            message: PublishMessage {
                topic: ByteString::from_static("t/parked"),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply,
        })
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
        .try_send(ControlMessage::PublishAck(PublishAck {
            packet_id: nonzero!(1u16),
            reason_code: PublishAckReason::Success,
            properties: Vec::new(),
            reason_string: None,
        }))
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
        .send(ClientCommand::Publish(PendingOutboundPublish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        }))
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
    let publish = |len: usize, reply| {
        ClientCommand::Publish(PendingOutboundPublish {
            message: message_of(len),
            qos: QoS::AtLeastOnce,
            retain: false,
            reply,
        })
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
            .send(ClientCommand::Publish(PendingOutboundPublish {
                message: message_of(len),
                qos: QoS::AtLeastOnce,
                retain: false,
                reply,
            }))
            .await
            .expect("publish");
        if len == 10 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    tokio::time::sleep(Duration::from_millis(50)).await; // three in flight, three parked
    gate.close_writes();
    let acks = [1u16, 2, 3].map(|id| {
        let ControlMessage::PublishAck(ack) = publish_ack(NonZeroU16::new(id).expect("id")) else {
            unreachable!()
        };
        ack
    });
    harness
        .control_tx
        .try_send(ControlMessage::PublishAcks(acks.to_vec()))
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
