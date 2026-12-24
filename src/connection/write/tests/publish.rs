//! The publish path: windows, parking, batching into writes, aliases, stalled sockets.

use super::*;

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
        .try_send(ClientCommand::Publish(PendingOutboundPublish {
            message: message.clone(),
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: reply_tx,
        }))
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
        .try_send(ClientCommand::Publish(PendingOutboundPublish {
            message: message.clone(),
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: reply2_tx,
        }))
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
        .try_send(ControlMessage::PublishAck(PublishAck {
            packet_id,
            reason_code: PublishAckReason::Success,
            properties: Vec::new(),
            reason_string: None,
        }))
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
        .try_send(ClientCommand::Publish(PendingOutboundPublish {
            message: message.clone(),
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: reply_tx,
        }))
        .expect("cancelled publish command");

    // Give the write task a turn to observe the closed oneshot and skip alloc.
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;

    let (reply2_tx, reply2_ticket) = publish_reply(true);
    let reply2_rx = reply2_ticket.rx;
    harness
        .command_tx
        .try_send(ClientCommand::Publish(PendingOutboundPublish {
            message: PublishMessage {
                topic: ByteString::from_static("t/live"),
                ..message
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: reply2_tx,
        }))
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
        .send(ClientCommand::Publish(PendingOutboundPublish {
            message: PublishMessage {
                topic: ByteString::from_static(topic),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos,
            retain,
            reply: tx,
        }))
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
        let command = ClientCommand::Publish(PendingOutboundPublish {
            message: PublishMessage {
                topic: ByteString::from_static("t/window"),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: tx,
        });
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
            .try_send(ControlMessage::PublishAck(PublishAck {
                packet_id,
                reason_code: PublishAckReason::Success,
                properties: Vec::new(),
                reason_string: None,
            }))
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
            let command = ClientCommand::Publish(PendingOutboundPublish {
                message: PublishMessage {
                    topic: ByteString::from_static("t/together"),
                    payload: Bytes::from_static(b"x"),
                    properties: Default::default(),
                },
                qos: QoS::AtMostOnce,
                retain: false,
                reply,
            });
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
        .try_send(ClientCommand::Publish(PendingOutboundPublish {
            message: PublishMessage {
                topic: ByteString::from_static("t"),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: first,
        }))
        .expect("first publish");
    // One worker: the write task takes the first publish, finds the channel empty and gives
    // the callers their turn, which is this task's next step.
    tokio::task::yield_now().await;
    let (second, _second_ticket) = publish_reply(true);
    harness
        .command_tx
        .try_send(ClientCommand::Publish(PendingOutboundPublish {
            message: PublishMessage {
                topic: ByteString::from_static("t"),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: second,
        }))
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
        let command = ClientCommand::Publish(PendingOutboundPublish {
            message: PublishMessage {
                topic: ByteString::from_static("t/large"),
                payload: Bytes::from(vec![b'x'; PAYLOAD]),
                properties: Default::default(),
            },
            qos: QoS::AtLeastOnce,
            retain: false,
            reply: tx,
        });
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
            .try_send(ControlMessage::PublishAck(PublishAck {
                packet_id,
                reason_code: PublishAckReason::Success,
                properties: Vec::new(),
                reason_string: None,
            }))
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
            .try_send(ClientCommand::Publish(PendingOutboundPublish {
                message: PublishMessage {
                    topic: ByteString::from_static("t/large"),
                    payload: payload.clone(),
                    properties: Default::default(),
                },
                qos: QoS::AtMostOnce,
                retain: false,
                reply: tx,
            }))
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
    let publish = |qos, reply| {
        ClientCommand::Publish(PendingOutboundPublish {
            message: PublishMessage {
                topic: ByteString::from_static("t/parked"),
                payload: Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            qos,
            retain: false,
            reply,
        })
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
        let publish = ClientCommand::Publish(PendingOutboundPublish {
            message: message.clone(),
            qos: QoS::AtMostOnce,
            retain: false,
            reply,
        });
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
