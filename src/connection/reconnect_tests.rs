//! Driver behaviour across reconnects and degraded connections, against scripted brokers.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::time::timeout;

use super::test_support::*;
use crate::NoopLifecycle;
use crate::Publish;
use crate::client::connect;
use crate::codec::{DecodedFrame, InboundMessage, Packet, QoS};

/// Acks every QoS 1 PUBLISH until the client goes away.
async fn ack_publishes(framed_read: &mut MockFramedRead, framed_write: &mut MockFramedWrite) {
    while let Some(Ok(frame)) = framed_read.next().await {
        if let (DecodedFrame::Publish(packet), _) = frame
            && let Some(packet_id) = packet.meta.packet_id
            && framed_write.send(crate::test_util::puback(packet_id)).await.is_err()
        {
            return;
        }
    }
}

/// A publish issued while disconnected waits in the command channel through a reconnect
/// attempt that fails before CONNACK, and goes out on the session after it.
#[tokio::test]
async fn queued_publish_survives_a_failed_reconnect_attempt() {
    let connections = Arc::new(AtomicUsize::new(0));
    // The first session ends once the test has seen it up.
    let seen = Arc::new(tokio::sync::Notify::new());
    let port = spawn_broker_loop({
        let connections = Arc::clone(&connections);
        let seen = Arc::clone(&seen);
        move |mut framed_read, mut framed_write| {
            let connections = Arc::clone(&connections);
            let seen = Arc::clone(&seen);
            async move {
                match connections.fetch_add(1, Ordering::SeqCst) {
                    // Session, then the connection drops.
                    0 => {
                        let _ = accept_connect_send_connack(&mut framed_read, &mut framed_write).await;
                        seen.notified().await;
                    }
                    // Reconnect attempt that dies before CONNACK.
                    1 => {
                        let _ = framed_read.next().await;
                    }
                    _ => {
                        if accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
                            ack_publishes(&mut framed_read, &mut framed_write).await;
                        }
                    }
                }
            }
        }
    })
    .await;

    let options = crate::test_util::options_for(port).ack_timeout(Duration::from_secs(5));
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let reconnect = DelayedReconnect {
        delay: Duration::from_millis(300),
    };
    let (client, connection, mut phase) =
        connect(options, static_test_credentials(), reconnect, tx, NoopLifecycle).expect("wiring");
    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    seen.notify_one();
    await_disconnected(&mut phase).await;

    let published = client
        .try_start_publish(Publish::new("t/q", "x").qos(QoS::AtLeastOnce))
        .expect("queued while disconnected");
    let result = timeout(Duration::from_secs(8), published.wait())
        .await
        .expect("publish resolves");
    assert!(result.is_ok(), "queued publish lost: {result:?}");
    assert!(
        connections.load(Ordering::SeqCst) >= 3,
        "went through the failed attempt"
    );

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(3), run).await;
}

/// A broker that stops reading but keeps the connection open: once the socket is full the
/// write task cannot send PINGREQ either, so the blocked write itself ends the session after
/// 1.5 x Keep Alive, or with Keep Alive off after the ack stall timeout.
#[rstest::rstest]
#[case::keep_alive(Duration::from_secs(1), None)]
#[case::no_keep_alive(Duration::ZERO, Some(Duration::from_secs(1)))]
#[tokio::test]
async fn broker_that_stops_reading_ends_the_session(#[case] keep_alive: Duration, #[case] ack_stall: Option<Duration>) {
    let port = spawn_broker_once(|mut framed_read, mut framed_write| async move {
        if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
            return;
        }
        let _held = (framed_read, framed_write);
        std::future::pending::<()>().await;
    })
    .await;
    let options = crate::test_util::options_for(port)
        .keep_alive(u16::try_from(keep_alive.as_secs()).expect("fits"))
        .ack_timeout(Duration::from_millis(500))
        .ack_stall_timeout(ack_stall);
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, mut phase) =
        connect(options, static_test_credentials(), NoReconnect, tx, NoopLifecycle).expect("wiring");
    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;

    // A QoS 1 caller whose own wait outlasts the test: the end of the session answers it.
    let qos1 = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .publish("t/qos1", "x")
                .qos(QoS::AtLeastOnce)
                .ack_timeout(Some(Duration::from_secs(60)))
                .await
        }
    });
    // Fill the socket buffers in both directions' kernels.
    let payload = bytes::Bytes::from(vec![0u8; 60 * 1024]);
    let mut pending = Vec::new();
    for _ in 0..2000 {
        if let Ok(completion) = client.try_start_publish(Publish::new("t/big", payload.clone())) {
            pending.push(completion);
        }
        tokio::task::yield_now().await;
    }
    let ended = timeout(Duration::from_secs(8), await_disconnected(&mut phase)).await;
    match ended {
        Ok(crate::SessionPhase::Disconnected(crate::ConnectionOutcome::Transport(error))) => {
            assert!(
                matches!(
                    error,
                    crate::TransportError::Unresponsive {
                        awaited: crate::Awaited::WriteProgress,
                        ..
                    }
                ),
                "{error}"
            );
        }
        other => panic!("expected a transport loss within 8 s, got {other:?}"),
    }
    let answered = timeout(Duration::from_secs(2), qos1)
        .await
        .expect("the QoS 1 caller is answered when the session ends")
        .expect("join");
    assert!(
        matches!(&answered, Err(error) if error.error == crate::ClientError::ConnectionLost),
        "{answered:?}"
    );
    client.shutdown().await;
    let _ = timeout(Duration::from_secs(3), run).await;
}

/// Runs `rounds` sessions against a broker that sends `bad_packet` after CONNACK, and returns
/// the DISCONNECT reason the client sent in each (`None`: it closed without one).
async fn disconnect_reasons_after(
    bad_packet: &'static [u8],
    rounds: usize,
) -> Vec<Option<crate::codec::DisconnectReason>> {
    let (seen_tx, seen_rx) = flume::unbounded();
    let port = spawn_broker_loop(move |mut framed_read, mut framed_write| {
        let seen_tx = seen_tx.clone();
        async move {
            use tokio::io::AsyncWriteExt;
            if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
                return;
            }
            if framed_write.get_mut().write_all(bad_packet).await.is_err() {
                let _ = seen_tx.send(None);
                return;
            }
            let mut reason = None;
            while let Ok(Some(frame)) = timeout(Duration::from_secs(2), framed_read.next()).await {
                if let Ok((DecodedFrame::Control(Packet::Disconnect(disconnect)), _)) = frame {
                    reason = Some(disconnect.reason_code);
                }
            }
            let _ = seen_tx.send(reason);
        }
    })
    .await;
    let mut reasons = Vec::with_capacity(rounds);
    for _ in 0..rounds {
        let (tx, _rx) = flume::bounded::<InboundMessage>(4);
        let (_client, connection, _phase) = connect(
            crate::test_util::options_for(port),
            static_test_credentials(),
            NoReconnect,
            tx,
            NoopLifecycle,
        )
        .expect("wiring");
        let _ = timeout(Duration::from_secs(5), connection.run()).await;
        reasons.push(seen_rx.recv_async().await.expect("broker result"));
    }
    reasons
}

/// §4.13: the DISCONNECT with the reason reaches the broker every time, also on a
/// multi-threaded runtime where the supervisor can cancel the write task before it ran.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_packet_disconnect_always_reaches_the_broker() {
    // Packet type 0 is forbidden: Malformed Packet.
    let reasons = disconnect_reasons_after(&[0x00, 0x00], 100).await;
    let missing = reasons
        .iter()
        .filter(|reason| **reason != Some(crate::codec::DisconnectReason::MalformedPacket))
        .count();
    assert_eq!(missing, 0, "DISCONNECT 0x81 missing or wrong in {missing}/100 sessions");
}

/// A packet a client must never receive (here PUBREC: this client sends no QoS 2 PUBLISH) is a
/// Protocol Error and is answered with DISCONNECT 0x82 before the connection closes.
#[tokio::test]
async fn unexpected_control_packet_gets_protocol_error_disconnect() {
    // PUBREC, packet id 1.
    let reasons = disconnect_reasons_after(&[0x50, 0x02, 0x00, 0x01], 1).await;
    assert_eq!(reasons, [Some(crate::codec::DisconnectReason::ProtocolError)]);
}

/// Outbound Topic Aliases are reset per connection: after a reconnect the first PUBLISH of a
/// topic carries its full Topic Name together with the alias again, because the broker's
/// bindings are gone ([MQTT-3.3.2-7]).
#[tokio::test]
async fn outbound_topic_aliases_are_reset_on_reconnect() {
    let connections = Arc::new(AtomicUsize::new(0));
    // (connection index, topic, wire topic alias) of every PUBLISH the broker received.
    let (seen_tx, seen_rx) = flume::unbounded::<(usize, String, Option<u16>)>();
    let (connected_tx, connected_rx) = flume::unbounded::<usize>();
    let port = spawn_broker_loop(move |mut framed_read, mut framed_write| {
        let connections = Arc::clone(&connections);
        let seen_tx = seen_tx.clone();
        let connected_tx = connected_tx.clone();
        async move {
            let index = connections.fetch_add(1, Ordering::SeqCst);
            let ack = crate::codec::ConnectAck {
                topic_alias_max: 4,
                ..Default::default()
            };
            if !accept_connect_send_connack_with(&mut framed_read, &mut framed_write, ack).await {
                return;
            }
            let _ = connected_tx.send(index);
            let mut publishes = 0;
            while let Some(Ok(frame)) = framed_read.next().await {
                if let (DecodedFrame::Publish(packet), _) = frame {
                    let alias = packet.wire_topic_alias.map(std::num::NonZeroU16::get);
                    let _ = seen_tx.send((index, packet.message.topic.to_string(), alias));
                    publishes += 1;
                    // The first connection ends after its two PUBLISHes.
                    if index == 0 && publishes == 2 {
                        return;
                    }
                }
            }
        }
    })
    .await;

    let options = crate::test_util::options_for(port).outbound_topic_alias_maximum(4);
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let reconnect = DelayedReconnect {
        delay: Duration::from_millis(50),
    };
    let (client, connection, _phase) =
        connect(options, static_test_credentials(), reconnect, tx, NoopLifecycle).expect("wiring");
    let run = tokio::spawn(connection.run());

    let next = || async {
        timeout(Duration::from_secs(5), seen_rx.recv_async())
            .await
            .expect("publish in time")
            .expect("broker open")
    };
    assert_eq!(connected_rx.recv_async().await.expect("first connection"), 0);
    client.publish("a/b", "1").await.expect("first publish");
    client.publish("a/b", "2").await.expect("second publish");
    assert_eq!(next().await, (0, "a/b".to_owned(), Some(1)), "binds the alias");
    assert_eq!(next().await, (0, String::new(), Some(1)), "reuses it");

    assert_eq!(connected_rx.recv_async().await.expect("reconnect"), 1);
    client.publish("a/b", "3").await.expect("publish after reconnect");
    assert_eq!(
        next().await,
        (1, "a/b".to_owned(), Some(1)),
        "the new connection starts without bindings"
    );

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(3), run).await;
}
