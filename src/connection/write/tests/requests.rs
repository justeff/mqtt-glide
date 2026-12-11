//! Request checks, error mapping and acknowledgement bookkeeping.

use super::*;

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
