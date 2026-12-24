//! The `shutdown()` drain: what it still sends and waits for, within its budget.

use super::*;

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
    parts.requests.publish_waiters.parked.push_back(PendingOutboundPublish {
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
        .requests
        .registry
        .write()
        .expect("registry")
        .upsert(vec![(ByteString::from_static("t/1"), SubscriptionOptions::default())]);
    let packet_id = parts.requests.inflight.alloc_subscribe().expect("alloc unsubscribe");
    let (reply, reply_rx) = oneshot::channel();
    parts.requests.waiters.unsubscribe.insert(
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
                    .send(ControlMessage::UnsubscribeAck(ack))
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
    assert!(!parts.requests.inflight.subscribe_contains(packet_id));
}

/// A PUBACK the read task queued just before it exited completes its publish instead of
/// failing it as lost.
#[tokio::test(start_paused = true)]
async fn a_puback_queued_by_the_exited_read_task_completes_its_publish() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let packet_id = parts.requests.inflight.alloc_publish().expect("alloc publish");
    let (reply, ticket) = publish_reply(true);
    parts.requests.publish_waiters.insert(packet_id, reply);
    control_tx.try_send(publish_ack(packet_id)).expect("puback");
    let (mut framed, _peer) = duplex_framed_write();
    let mut reason = DisconnectReason::NormalDisconnection;

    io::drain_inbound_publish_acks_until_read_done(
        &mut framed,
        &mut parts.control_rx,
        &parts.pending_acks,
        &mut parts.requests,
        None,
        FlushAbort::Graceful,
        &mut reason,
    )
    .await
    .expect("drain");
    let mut reply = ticket.rx;
    assert!(matches!(reply.try_recv(), Ok(Ok(_))), "the PUBACK was dropped");
    assert!(!parts.requests.inflight.publish_contains(packet_id));
    assert_eq!(reason, DisconnectReason::NormalDisconnection);
}

/// A SUBACK with the wrong number of reason codes ends the session, but the PUBACKs queued
/// behind it still complete their publishes: the broker took those messages.
#[tokio::test(start_paused = true)]
async fn a_bad_suback_does_not_hold_back_the_pubacks_behind_it() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let (subscribe_id, _) = parts.subscribe(false);
    let publish_id = parts.requests.inflight.alloc_publish().expect("alloc publish");
    let (reply, ticket) = publish_reply(true);
    parts.requests.publish_waiters.insert(publish_id, reply);
    let ControlMessage::SubscribeAck(mut ack) = subscribe_ack(subscribe_id) else {
        unreachable!()
    };
    ack.status.push(crate::codec::SubscribeAckReason::GrantedQos1);
    control_tx.try_send(ControlMessage::SubscribeAck(ack)).expect("suback");
    control_tx.try_send(publish_ack(publish_id)).expect("puback");

    let queued = parts.requests.apply_queued(&mut parts.control_rx);
    assert!(queued.is_err(), "{queued:?}");
    let mut reply = ticket.rx;
    assert!(matches!(reply.try_recv(), Ok(Ok(_))), "the PUBACK was dropped");
    assert!(!parts.requests.inflight.publish_contains(publish_id));
}

/// PUBACKs the read task handed over together each complete their publish.
#[tokio::test(start_paused = true)]
async fn pubacks_handed_over_together_complete_each_publish() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let mut acks = Vec::new();
    let mut tickets = Vec::new();
    for _ in 0..3 {
        let packet_id = parts.requests.inflight.alloc_publish().expect("alloc publish");
        let (reply, ticket) = publish_reply(true);
        parts.requests.publish_waiters.insert(packet_id, reply);
        let ControlMessage::PublishAck(ack) = publish_ack(packet_id) else {
            unreachable!()
        };
        acks.push(ack);
        tickets.push(ticket);
    }
    control_tx.try_send(ControlMessage::PublishAcks(acks)).expect("pubacks");
    let (mut framed, _peer) = duplex_framed_write();
    let mut reason = DisconnectReason::NormalDisconnection;

    io::drain_inbound_publish_acks_until_read_done(
        &mut framed,
        &mut parts.control_rx,
        &parts.pending_acks,
        &mut parts.requests,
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

/// More PUBACKs queued than one turn of the write loop takes: the rest stay for the next turn.
#[tokio::test(start_paused = true)]
async fn pubacks_beyond_one_turn_complete_their_publishes() {
    let count = 2 * MAX_READY_DRAIN + 1;
    let (control_tx, control_rx) = mpsc::channel(count);
    let mut parts = GracefulParts::new(control_rx, NonZeroU16::MAX);
    let mut tickets = Vec::new();
    for _ in 0..count {
        let packet_id = parts.requests.inflight.alloc_publish().expect("alloc publish");
        let (reply, ticket) = publish_reply(true);
        parts.requests.publish_waiters.insert(packet_id, reply);
        control_tx.try_send(publish_ack(packet_id)).expect("puback");
        tickets.push(ticket);
    }
    let (mut framed, _peer) = duplex_framed_write();

    while let Ok(first) = parts.control_rx.try_recv() {
        let mut ctx = ControlCtx {
            framed: &mut framed,
            control_rx: &mut parts.control_rx,
            command_rx: &parts.command_rx,
            requests: &mut parts.requests,
            inbound_publish_ack_counter: None,
            pending_acks: &parts.pending_acks,
            flush_abort: FlushAbort::Graceful,
        };
        handle_control(&mut ctx, first).await.expect("handled");
    }
    let dropped = tickets
        .into_iter()
        .filter_map(|mut ticket| ticket.rx.try_recv().err())
        .count();
    assert_eq!(dropped, 0, "PUBACKs dropped");
}

/// When the shutdown budget runs out, a PUBACK already queued still completes its publish.
#[tokio::test(start_paused = true)]
async fn a_queued_puback_completes_its_publish_when_the_budget_runs_out() {
    let (control_tx, control_rx) = mpsc::channel(8);
    let mut parts = GracefulParts::new(control_rx, nonzero!(4u16));
    let packet_id = parts.requests.inflight.alloc_publish().expect("alloc publish");
    let (reply, ticket) = publish_reply(true);
    parts.requests.publish_waiters.insert(packet_id, reply);
    // A parked publish larger than the pipe, which nobody reads: its flush never ends.
    let (parked, _parked_ticket) = publish_reply(true);
    parts.requests.publish_waiters.parked.push_back(PendingOutboundPublish {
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

/// `shutdown()` cutting short the flush of a SUBSCRIBE and what is buffered ahead of it
/// (PUBACKs the read task could not flush) leaves the SUBSCRIBE in the buffer: the drain sends
/// it and waits for its answer, so its caller gets no error and its Packet Identifier stays taken.
#[tokio::test(start_paused = true)]
async fn a_subscribe_shutdown_cut_short_stays_in_the_buffer_for_the_drain() {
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
    assert!(error.is_none(), "{error:?}");
    assert_eq!(outcome, Err(WriteOutcome::Shutdown));
    assert!(framed.write_buffer().len() > 4, "the SUBSCRIBE waits in the buffer");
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
        .send(ClientCommand::Publish(PendingOutboundPublish {
            message: filling,
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        }))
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
        .send(ClientCommand::Publish(PendingOutboundPublish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        }))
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
        .send(ClientCommand::Publish(PendingOutboundPublish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        }))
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
        .send(ClientCommand::Publish(PendingOutboundPublish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        }))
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
        .send(ClientCommand::Publish(PendingOutboundPublish {
            message: pipe_filling_publish(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        }))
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
