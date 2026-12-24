//! Connection and protocol integration tests without a real broker.

#[path = "common/mod.rs"]
mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::{
    CountingInvalidate, TestClient, join_peer, local_options, local_url, quick_retry, spawn_connack_then_disconnect,
    spawn_peer_broker, static_credentials, wait_for_phase, wait_until,
};
use std::num::NonZeroU16;
use std::num::NonZeroU32;

use futures_util::{SinkExt, StreamExt};
use mqtt_glide::codec::{ConnectAck, DecodedFrame, Packet, PublishDelivery, SubscribeAckReason, encode_publish};
use mqtt_glide::{
    AuthError, ClientId, ConnectAckReason, ConnectOptions, ConnectionOutcome, DEFAULT_MAXIMUM_PACKET_SIZE,
    DisconnectReason, InboundMessage, NoopLifecycle, ProtocolError, Publish, PublishMessage, QoS, SessionPhase,
    StandardReconnectPolicy, WillMessage, connect,
};
use mqtt_glide::{NoReconnect, Password};
use rstest::rstest;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::timeout;

/// An unavailable endpoint must surface a transport failure, not a fake
/// `Connected` event.
#[tokio::test]
async fn unreachable_broker_returns_transport_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ephemeral port");
    let port = listener.local_addr().expect("local addr").port();
    drop(listener);

    let (tx, _rx) = mpsc::channel(4);
    let mut started = TestClient::spawn(
        local_options(port, "connect-down"),
        static_credentials(),
        NoReconnect,
        tx,
    );
    let first = wait_for_phase(&mut started.phase, Duration::from_secs(5), |p| {
        matches!(p, SessionPhase::Disconnected(_) | SessionPhase::Connected { .. })
    })
    .await;

    match first {
        SessionPhase::Disconnected(ConnectionOutcome::Transport(_)) => {}
        other => panic!("expected Disconnected(Transport(_)), got {other:?}"),
    }

    let outcome = timeout(Duration::from_secs(5), started.run)
        .await
        .expect("run must finish after transport failure")
        .expect("run task join");
    assert!(
        matches!(outcome, Err(ConnectionOutcome::Transport(_))),
        "unreachable broker must end run as Transport, got {outcome:?}"
    );
}

/// Broker-sent MQTT DISCONNECT reasons map to Auth, Transport, and Protocol; only the Auth one
/// invalidates the credentials.
#[rstest]
#[case::not_authorized(
    DisconnectReason::NotAuthorized,
    |o: &ConnectionOutcome| matches!(o, ConnectionOutcome::Auth(AuthError::NotAuthorized { .. })),
    1
)]
#[case::keep_alive_timeout(
    DisconnectReason::KeepAliveTimeout,
    |o: &ConnectionOutcome| matches!(o, ConnectionOutcome::Transport(_)),
    0
)]
#[case::protocol_error(
    DisconnectReason::ProtocolError,
    |o: &ConnectionOutcome| matches!(o, ConnectionOutcome::Protocol(ProtocolError::Violation(_))),
    0
)]
#[tokio::test]
async fn broker_disconnect_reason_classifies_auth_transport_protocol(
    #[case] reason: DisconnectReason,
    #[case] expected: fn(&ConnectionOutcome) -> bool,
    #[case] expected_invalidations: usize,
) {
    let (port, peer) = spawn_connack_then_disconnect(reason).await;
    let invalidations = Arc::new(AtomicUsize::new(0));
    let creds = CountingInvalidate {
        invalidations: Arc::clone(&invalidations),
    };
    let (tx, _rx) = mpsc::channel(4);
    let mut started = TestClient::spawn(local_options(port, "disc-reason"), creds, NoReconnect, tx);

    // Broker DISCONNECT right after CONNACK — watch may skip Connected.
    let disconnected = wait_for_phase(&mut started.phase, Duration::from_secs(5), |event| {
        matches!(event, SessionPhase::Disconnected(_))
    })
    .await;
    assert!(
        matches!(&disconnected, SessionPhase::Disconnected(outcome) if expected(outcome)),
        "{reason:?}: {disconnected:?}"
    );
    assert_eq!(invalidations.load(Ordering::SeqCst), expected_invalidations);

    let outcome = timeout(Duration::from_secs(5), started.run)
        .await
        .expect("run join")
        .expect("join");
    assert!(
        matches!(&outcome, Err(outcome) if expected(outcome)),
        "{reason:?}: {outcome:?}"
    );
    join_peer(peer).await;
}

/// A shutdown during the backoff after a refusal still drops the refused credentials, so a
/// provider shared with another client does not hand them out again.
#[tokio::test]
async fn a_shutdown_in_the_backoff_still_invalidates() {
    let (port, peer) = spawn_connack_then_disconnect(DisconnectReason::NotAuthorized).await;
    let invalidations = Arc::new(AtomicUsize::new(0));
    let creds = CountingInvalidate {
        invalidations: Arc::clone(&invalidations),
    };
    let policy = StandardReconnectPolicy::backoff(Duration::from_secs(30), Duration::from_secs(30));
    let (tx, _rx) = mpsc::channel(4);
    let mut started = TestClient::spawn(local_options(port, "invalidate-on-shutdown"), creds, policy, tx);
    wait_for_phase(&mut started.phase, Duration::from_secs(5), |event| {
        matches!(event, SessionPhase::Disconnected(_))
    })
    .await;
    started.shutdown().await;
    assert_eq!(invalidations.load(Ordering::SeqCst), 1);
    join_peer(peer).await;
}

/// Credentials that block inside `invalidate()` until the test releases the latch.
struct LatchedInvalidate {
    started: Arc<AtomicUsize>,
    invalidations: Arc<AtomicUsize>,
    release: Arc<tokio::sync::Notify>,
}

impl mqtt_glide::CredentialsProvider for LatchedInvalidate {
    async fn credentials(&self) -> Result<(String, Password), AuthError> {
        Ok(("user".into(), Password::from("pass")))
    }

    async fn invalidate(&self) {
        self.started.fetch_add(1, Ordering::SeqCst);
        self.release.notified().await;
        self.invalidations.fetch_add(1, Ordering::SeqCst);
    }
}

/// Auth failure on an active session with a retrying policy: the command channel takes
/// application work while the (possibly slow) credential invalidation runs, `Disconnected`
/// comes once it is done, and invalidation happens exactly once.
#[tokio::test]
async fn auth_failure_reconnect_replenishes_channel_before_invalidate() {
    let second_connect = Arc::new(tokio::sync::Notify::new());
    let (port, peer) = spawn_peer_broker({
        let second_connect = Arc::clone(&second_connect);
        move |broker| async move {
            let mut session = broker.accept_connected().await;
            session.send_disconnect(DisconnectReason::NotAuthorized).await;

            let mut session = broker.accept_session().await;
            session.expect_connect().await;
            second_connect.notify_one();
            session.hold().await;
        }
    })
    .await;

    let invalidate_started = Arc::new(AtomicUsize::new(0));
    let invalidations = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(tokio::sync::Notify::new());
    let creds = LatchedInvalidate {
        started: Arc::clone(&invalidate_started),
        invalidations: Arc::clone(&invalidations),
        release: Arc::clone(&release),
    };
    let policy = StandardReconnectPolicy::backoff(Duration::from_millis(300), Duration::from_secs(5));

    let options = local_options(port, "invalidate-order").connect_timeout(Duration::from_secs(1));
    let (tx, _rx) = mpsc::channel(4);
    let mut started = TestClient::spawn(options, creds, policy, tx);

    wait_until(
        Duration::from_secs(5),
        || invalidate_started.load(Ordering::SeqCst) > 0,
        "invalidate start",
    )
    .await;

    // While the credentials provider is refreshing, the command channel must accept
    // application work (not ClientError::Stopped).
    let queued = started.client.try_start_publish(Publish::new("invalidate/order", "x"));
    assert!(
        queued.is_ok(),
        "command channel must stay open during invalidation, got {queued:?}"
    );

    release.notify_one();
    let disconnected = wait_for_phase(&mut started.phase, Duration::from_secs(5), |event| {
        matches!(event, SessionPhase::Disconnected(_))
    })
    .await;
    assert!(matches!(
        disconnected,
        SessionPhase::Disconnected(ConnectionOutcome::Auth(AuthError::NotAuthorized { .. }))
    ));

    timeout(Duration::from_secs(5), second_connect.notified())
        .await
        .expect("client never reconnected after invalidate");
    assert_eq!(
        invalidations.load(Ordering::SeqCst),
        1,
        "invalidate must run exactly once"
    );

    started.shutdown().await;
    peer.abort();
}

/// An `invalidate()` that never returns cannot stop the reconnects, whether the broker refused
/// the CONNECT or ended the session: the driver gives up on it after `connect_timeout` and
/// connects again.
#[rstest]
#[case::refused_connect(true)]
#[case::ended_session(false)]
#[tokio::test]
async fn a_hanging_invalidate_does_not_stop_the_reconnects(#[case] refuse_connect: bool) {
    let second_connect = Arc::new(tokio::sync::Notify::new());
    let (port, peer) = spawn_peer_broker({
        let second_connect = Arc::clone(&second_connect);
        move |broker| async move {
            if refuse_connect {
                let mut session = broker.accept_session().await;
                session.expect_connect().await;
                session
                    .send_connack(ConnectAck {
                        reason_code: ConnectAckReason::NotAuthorized,
                        ..Default::default()
                    })
                    .await;
            } else {
                let mut session = broker.accept_connected().await;
                session.send_disconnect(DisconnectReason::NotAuthorized).await;
            }

            let mut session = broker.accept_session().await;
            session.expect_connect().await;
            second_connect.notify_one();
            session.hold().await;
        }
    })
    .await;

    let creds = LatchedInvalidate {
        started: Arc::default(),
        invalidations: Arc::default(),
        release: Arc::default(),
    };
    let policy = StandardReconnectPolicy::backoff(Duration::from_millis(10), Duration::from_millis(10));
    let options = local_options(port, "invalidate-hangs").connect_timeout(Duration::from_millis(300));
    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::spawn(options, creds, policy, tx);

    timeout(Duration::from_secs(5), second_connect.notified())
        .await
        .expect("the client connects again despite the hanging invalidate");

    started.shutdown().await;
    peer.abort();
}

/// A CONNACK refusing the credentials invalidates them once: the failed attempt does not
/// invalidate them again when it ends.
#[tokio::test]
async fn refused_connack_invalidates_credentials_once() {
    let (port, peer) = spawn_peer_broker(|broker| async move {
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session
            .send_connack(ConnectAck {
                reason_code: ConnectAckReason::NotAuthorized,
                ..Default::default()
            })
            .await;
    })
    .await;

    let options = local_options(port, "refused-creds");
    let invalidations = Arc::new(AtomicUsize::new(0));
    let creds = CountingInvalidate {
        invalidations: Arc::clone(&invalidations),
    };
    let (tx, _rx) = mpsc::channel::<InboundMessage>(4);
    let (_client, connection, _phase) = connect(options, creds, NoReconnect, tx, NoopLifecycle).expect("wiring");

    let outcome = timeout(Duration::from_secs(5), connection.run())
        .await
        .expect("run finishes");
    assert!(matches!(
        outcome,
        Err(ConnectionOutcome::Auth(AuthError::NotAuthorized { .. }))
    ));
    assert_eq!(invalidations.load(Ordering::SeqCst), 1);
    join_peer(peer).await;
}

/// A refused CONNECT closes its socket at once ([MQTT-4.13.2-1]), not after the reconnect
/// backoff: the broker is not left holding a connection the client gave up on.
#[tokio::test]
async fn a_refused_connect_closes_its_socket_before_the_backoff() {
    let closed = Arc::new(tokio::sync::Notify::new());
    let (port, peer) = spawn_peer_broker({
        let closed = Arc::clone(&closed);
        move |broker| async move {
            let mut session = broker.accept_session().await;
            session.expect_connect().await;
            session
                .send_connack(ConnectAck {
                    reason_code: ConnectAckReason::ServerUnavailable,
                    ..Default::default()
                })
                .await;
            // Anything but EOF would be the client still holding the connection.
            if let Some(frame) = session.read.next().await {
                panic!("expected EOF, got {frame:?}");
            }
            closed.notify_one();
        }
    })
    .await;

    let policy = StandardReconnectPolicy::backoff(Duration::from_secs(10), Duration::from_secs(10));
    let (tx, _rx) = mpsc::channel::<InboundMessage>(4);
    let started = TestClient::spawn(
        local_options(port, "refused-closes"),
        mqtt_glide::StaticCredentials::new("u", "p"),
        policy,
        tx,
    );

    timeout(Duration::from_secs(2), closed.notified())
        .await
        .expect("the socket closed during the backoff");
    started.shutdown().await;
    join_peer(peer).await;
}

/// [MQTT-3.2.2-2]: Clean Start = 1 with Session Present = 1 stops the driver (no reconnect loop).
/// Peer observes Protocol Error DISCONNECT before TCP close.
#[tokio::test]
async fn clean_start_session_present_stops_without_reconnect() {
    let (port, peer) = spawn_peer_broker(|broker| async move {
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session
            .send_connack(ConnectAck {
                session_present: true,
                ..Default::default()
            })
            .await;
        session.expect_disconnect(DisconnectReason::ProtocolError).await;
        assert!(
            !broker.try_accept_within(Duration::from_millis(150)).await,
            "must not reconnect after Session Present desync"
        );
    })
    .await;

    let options = local_options(port, "desync-clean")
        .clean_start(true)
        .connect_timeout(Duration::from_secs(1));
    let policy = StandardReconnectPolicy::backoff(Duration::from_millis(50), Duration::from_secs(1));
    let (tx, _rx) = mpsc::channel(4);
    let mut started = TestClient::spawn(options, static_credentials(), policy, tx);

    let disconnected = wait_for_phase(&mut started.phase, Duration::from_secs(5), |event| {
        matches!(event, SessionPhase::Disconnected(_))
    })
    .await;
    assert!(
        matches!(
            disconnected,
            SessionPhase::Disconnected(ConnectionOutcome::Fatal(
                mqtt_glide::FatalError::SessionPresentInconsistent
            ))
        ),
        "expected SessionPresentInconsistent stop, got {disconnected:?}"
    );

    let outcome = timeout(Duration::from_secs(5), started.run)
        .await
        .expect("run join")
        .expect("join");
    assert!(
        matches!(
            outcome,
            Err(ConnectionOutcome::Fatal(
                mqtt_glide::FatalError::SessionPresentInconsistent
            ))
        ),
        "driver must stop, got {outcome:?}"
    );
    join_peer(peer).await;
}

/// [MQTT-3.2.2-4]: a client connecting with Clean Start = 0 holds Session State (empty after
/// a process restart), so the first connection of a process resumes the broker's session:
/// Session Present = 1 is accepted and messages the broker queued for it are delivered,
/// although this process never subscribed to them.
#[tokio::test]
async fn first_connect_resumes_an_existing_broker_session() {
    let (port, peer) = spawn_peer_broker(|broker| async move {
        let mut session = broker.accept_session().await;
        let connect = session.expect_connect().await;
        assert!(!connect.clean_start);
        session
            .send_connack(ConnectAck {
                session_present: true,
                ..Default::default()
            })
            .await;
        // A message queued for the session while the client was gone.
        let delivery = PublishDelivery {
            dup: false,
            retain: false,
            qos: QoS::AtLeastOnce,
            packet_id: NonZeroU16::new(7),
        };
        encode_publish(
            &PublishMessage::new("queued/while/offline", "hello"),
            delivery,
            DEFAULT_MAXIMUM_PACKET_SIZE.get(),
            session.write.write_buffer_mut(),
        )
        .expect("encode");
        session.write.flush().await.expect("flush");
        match session.read.next().await {
            Some(Ok((DecodedFrame::Control(Packet::PublishAck(ack)), _))) => assert_eq!(ack.packet_id.get(), 7),
            other => panic!("expected PUBACK, got {other:?}"),
        }
        session.hold().await;
    })
    .await;

    let options = ConnectOptions::new(local_url(port))
        .client_id(ClientId::try_new("restarted-service").expect("client id"))
        .clean_start(false)
        .session_expiry_interval(60)
        .connect_timeout(Duration::from_secs(1));
    let (tx, mut rx) = mpsc::channel(4);
    let mut started = TestClient::spawn(options, static_credentials(), NoReconnect, tx);

    wait_for_phase(
        &mut started.phase,
        Duration::from_secs(5),
        |event| matches!(event, SessionPhase::Connected { session, .. } if session.session_present),
    )
    .await;
    let message = timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("queued message in time")
        .expect("sink open");
    assert_eq!(&*message.topic, "queued/while/offline");
    assert!(started.client.is_connected(), "resuming must not end the session");

    started.shutdown().await;
    peer.abort();
}

/// A broker that does not offer wildcard (or shared) subscriptions in its CONNACK treats such a
/// SUBSCRIBE as a protocol error and ends the connection. `subscribe()` answers those filters
/// itself with the reason code the broker would give, as the restore does, sends only the
/// others, and the connection stays up.
#[tokio::test]
async fn subscribe_refuses_filters_the_broker_does_not_offer() {
    let (sent_tx, sent_rx) = tokio::sync::oneshot::channel();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session
            .send_connack(ConnectAck {
                wildcard_subscription_available: false,
                shared_subscription_available: false,
                ..ConnectAck::default()
            })
            .await;
        let subscribe = session.next_subscribe().await.expect("SUBSCRIBE");
        session.grant_qos1(&subscribe).await;
        let sent: Vec<String> = subscribe.topic_filters.iter().map(|(f, _)| f.to_string()).collect();
        let _ = sent_tx.send(sent);
        // The call with only refused filters sends nothing: the next packet is the DISCONNECT
        // of the shutdown at the end of the test.
        session.expect_disconnect(DisconnectReason::NormalDisconnection).await;
    })
    .await;

    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::connected(
        local_options(port, "no-wildcards"),
        static_credentials(),
        quick_retry(),
        tx,
    )
    .await;
    let response = started
        .client
        .subscribe([
            ("sensors/+/temp", QoS::AtLeastOnce),
            ("sensors/1/temp", QoS::AtLeastOnce),
            ("$share/group/jobs", QoS::AtLeastOnce),
        ])
        .await
        .expect("subscribe");
    assert_eq!(
        response.reasons,
        [
            SubscribeAckReason::WildcardSubscriptionsNotSupported,
            SubscribeAckReason::GrantedQos1,
            SubscribeAckReason::SharedSubscriptionNotSupported,
        ]
    );
    let sent = timeout(Duration::from_secs(2), sent_rx)
        .await
        .expect("in time")
        .expect("peer alive");
    assert_eq!(sent, ["sensors/1/temp"], "only the offered filter goes to the broker");

    // A call with only refused filters sends nothing at all.
    let response = started
        .client
        .subscribe([("sensors/#", QoS::AtMostOnce)])
        .await
        .expect("subscribe");
    assert_eq!(
        response.reasons,
        [SubscribeAckReason::WildcardSubscriptionsNotSupported]
    );
    assert_eq!(response.reason_string, None, "no SUBACK, so no broker Reason String");
    assert!(started.client.is_connected(), "the connection stays up");

    started.shutdown().await;
    timeout(Duration::from_secs(3), peer)
        .await
        .expect("peer done")
        .expect("nothing but the DISCONNECT followed the one SUBSCRIBE");
}

/// A broker can announce 0 for a feature it has. Not enforcing the CONNACK's subscription
/// capabilities, the client sends what it is asked for, identifier included, and the broker's
/// SUBACK answers.
#[tokio::test]
async fn subscribe_sends_what_the_broker_rules_out_when_not_enforcing() {
    let (sent_tx, sent_rx) = tokio::sync::oneshot::channel();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session
            .send_connack(ConnectAck {
                wildcard_subscription_available: false,
                shared_subscription_available: false,
                subscription_identifiers_available: false,
                ..ConnectAck::default()
            })
            .await;
        let subscribe = session.next_subscribe().await.expect("SUBSCRIBE");
        session.grant_qos1(&subscribe).await;
        let sent: Vec<String> = subscribe.topic_filters.iter().map(|(f, _)| f.to_string()).collect();
        let _ = sent_tx.send((sent, subscribe.id));
        session.expect_disconnect(DisconnectReason::NormalDisconnection).await;
    })
    .await;

    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::connected(
        local_options(port, "not-enforcing").enforce_server_subscription_capabilities(false),
        static_credentials(),
        quick_retry(),
        tx,
    )
    .await;
    match &*started.phase.borrow() {
        SessionPhase::Connected { session, .. } => assert!(
            !session.wildcard_subscription_available
                && !session.shared_subscription_available
                && !session.subscription_identifiers_available,
            "SessionParams shows what the broker announced"
        ),
        other => panic!("not connected: {other:?}"),
    }
    let response = started
        .client
        .subscribe_with_id(
            NonZeroU32::new(7).expect("id"),
            [
                ("sensors/+/temp", QoS::AtLeastOnce),
                ("$share/group/jobs", QoS::AtLeastOnce),
            ],
        )
        .await
        .expect("subscribe");
    assert_eq!(
        response.reasons,
        [SubscribeAckReason::GrantedQos1, SubscribeAckReason::GrantedQos1]
    );
    let (sent, id) = timeout(Duration::from_secs(2), sent_rx)
        .await
        .expect("in time")
        .expect("peer alive");
    assert_eq!(
        sent,
        ["sensors/+/temp", "$share/group/jobs"],
        "both filters reach the broker"
    );
    assert_eq!(id, NonZeroU32::new(7), "and the identifier with them");

    started.shutdown().await;
    timeout(Duration::from_secs(3), peer)
        .await
        .expect("peer done")
        .expect("the broker saw the SUBSCRIBE and the DISCONNECT");
}

/// A QoS 1 publish the broker answers with a DISCONNECT each time (an ACL refusal) is given up
/// after three sends instead of being resent on every reconnect for ever, and the publishes
/// behind it go on. The broker acknowledges in order, so the oldest unacknowledged publish is
/// the one it stopped at.
#[tokio::test]
async fn publish_the_broker_disconnects_on_is_given_up() {
    let connects = Arc::new(AtomicUsize::new(0));
    let refused_sends = Arc::new(AtomicUsize::new(0));
    let (port, broker) = spawn_peer_broker({
        let connects = Arc::clone(&connects);
        let refused_sends = Arc::clone(&refused_sends);
        move |broker| async move {
            loop {
                let mut session = broker.accept_session().await;
                let index = connects.fetch_add(1, Ordering::SeqCst);
                let refused_sends = Arc::clone(&refused_sends);
                tokio::spawn(async move {
                    session.expect_connect().await;
                    session
                        .send_connack(ConnectAck {
                            session_present: index > 0,
                            ..ConnectAck::default()
                        })
                        .await;
                    while let Some(Ok((frame, _))) = session.read.next().await {
                        let DecodedFrame::Publish(packet) = frame else {
                            continue;
                        };
                        if &*packet.message.topic == "forbidden" {
                            refused_sends.fetch_add(1, Ordering::SeqCst);
                            let refusal = mqtt_glide::codec::Disconnect {
                                reason_string: Some("topic not allowed".into()),
                                ..mqtt_glide::codec::Disconnect::new(DisconnectReason::NotAuthorized)
                            };
                            let _ = session.write.send(Packet::Disconnect(refusal)).await;
                            return;
                        }
                        session.send_puback(packet.meta.packet_id.expect("QoS 1")).await;
                    }
                });
            }
        }
    })
    .await;

    let options = ConnectOptions::new(local_url(port))
        .client_id(ClientId::try_new("refused-publish").expect("client id"))
        .clean_start(false)
        .session_expiry_interval(3600);
    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::connected(options, static_credentials(), quick_retry(), tx).await;
    let client = &started.client;

    let refused = timeout(
        Duration::from_secs(5),
        client.publish("forbidden", "x").qos(QoS::AtLeastOnce).ack_timeout(None),
    )
    .await
    .expect("given up in time")
    .expect_err("refused");
    assert!(
        matches!(
            &refused.error,
            mqtt_glide::ClientError::PublishRefusedByDisconnect {
                reason: DisconnectReason::NotAuthorized,
                reason_string: Some(text),
                ..
            } if text == "topic not allowed"
        ),
        "{:?}",
        refused.error
    );
    assert_eq!(refused_sends.load(Ordering::SeqCst), 3);

    timeout(
        Duration::from_secs(5),
        client.publish("allowed", "y").qos(QoS::AtLeastOnce),
    )
    .await
    .expect("in time")
    .expect("the next publish goes through");
    assert_eq!(refused_sends.load(Ordering::SeqCst), 3, "not sent again");
    assert_eq!(connects.load(Ordering::SeqCst), 4);

    started.shutdown().await;
    broker.abort();
}

/// A PUBLISH larger than the link carries in a Keep Alive is no dead broker while its bytes
/// keep going out: the write stall limit (1.5 x Keep Alive) is for a flush that gets nothing
/// out. Here 2 MiB leave at about 640 KiB/s, so the flush takes about twice that limit.
#[tokio::test]
async fn slow_but_progressing_publish_keeps_the_connection() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const PAYLOAD_LEN: usize = 2 * 1024 * 1024;
    // Fixed header (1 + 4 bytes Remaining Length), topic "big/blob" (2 + 8), no properties (1).
    const PUBLISH_WIRE_LEN: usize = 5 + 10 + 1 + PAYLOAD_LEN;

    let (port, broker) = spawn_peer_broker(|broker| async move {
        let session = broker.accept_connected().await;
        // Read raw and slowly; answer the PINGREQs (0xC0 0x00) that follow the publish.
        let mut raw = session.read.into_inner();
        let mut raw_write = session.write.into_inner();
        let mut chunk = vec![0u8; 64 * 1024];
        let mut offset = 0;
        loop {
            match raw.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(read) => {
                    for (index, &byte) in chunk[..read].iter().enumerate() {
                        if offset + index >= PUBLISH_WIRE_LEN && byte == 0xC0 {
                            let _ = raw_write.write_all(&[0xD0, 0x00]).await;
                        }
                    }
                    offset += read;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    })
    .await;

    let options = local_options(port, "slow-out")
        .keep_alive(1)
        .tcp_send_buffer_size(NonZeroU32::new(16 * 1024).expect("nz"));
    let (tx, _rx) = mpsc::channel(4);
    let mut started = TestClient::connected(options, static_credentials(), NoReconnect, tx).await;

    let publish = tokio::spawn({
        let client = started.client.clone();
        async move {
            client
                .publish("big/blob", bytes::Bytes::from(vec![0x55u8; PAYLOAD_LEN]))
                .await
        }
    });
    let lost = timeout(
        Duration::from_secs(4),
        started
            .phase
            .wait_for(|phase| matches!(phase, SessionPhase::Disconnected(_))),
    )
    .await
    .map(|seen| seen.map(|phase| phase.clone()));
    assert!(
        lost.is_err(),
        "connection closed while the publish was going out: {lost:?}"
    );
    timeout(Duration::from_secs(5), publish)
        .await
        .expect("in time")
        .expect("join")
        .expect("written");

    started.shutdown().await;
    broker.abort();
}

/// An inbound PUBLISH larger than the link carries in a Keep Alive is no dead broker while its
/// bytes keep coming: the PINGRESP waits behind it, but every byte counts as traffic. Here
/// 2 MiB arrive at about 640 KiB/s, about three Keep Alive intervals.
#[tokio::test]
async fn slow_but_progressing_inbound_publish_keeps_the_connection() {
    use tokio::io::AsyncWriteExt;

    let (port, broker) = spawn_peer_broker(|broker| async move {
        let mut session = broker.accept_connected().await;
        session.feed_publish("big/in", vec![7u8; 2 * 1024 * 1024], false);
        let wire = session.write.write_buffer_mut().split();
        // Take the client's PINGREQs so its writes never block.
        let mut read = session.read;
        tokio::spawn(async move { while let Some(Ok(_)) = read.next().await {} });
        let mut raw = session.write.into_inner();
        for chunk in wire.chunks(64 * 1024) {
            if raw.write_all(chunk).await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        std::future::pending::<()>().await;
    })
    .await;

    let options = local_options(port, "slow-in")
        .keep_alive(1)
        .maximum_packet_size(NonZeroU32::new(4 * 1024 * 1024).expect("nz"));
    let (tx, mut rx) = mpsc::channel(4);
    let started = TestClient::connected(options, static_credentials(), NoReconnect, tx).await;

    let message = timeout(Duration::from_secs(8), rx.recv())
        .await
        .expect("delivered in time")
        .expect("connection kept");
    // Delivered whole is the proof the connection held: a closed one delivers nothing, and the
    // mock never answers PINGREQ, so `is_connected` afterwards would only measure the next tick.
    assert_eq!(message.payload.len(), 2 * 1024 * 1024);

    started.shutdown().await;
    broker.abort();
}

/// A broker DISCONNECT while the client restores its subscriptions ends the connection as it
/// would a running session: its reason reaches the reconnect policy (a session taken over is
/// no client protocol error) and the client closes without sending anything back
/// ([MQTT-4.13.2-1]).
#[tokio::test]
async fn broker_disconnect_during_resubscribe_keeps_its_reason() {
    let (sent_back_tx, sent_back_rx) = tokio::sync::oneshot::channel();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        broker.accept_connected().await.expect_subscribe_grant_qos0().await;

        // Session Present = 0: the client restores the subscription, and the broker hands the
        // session to another client instead of answering.
        let mut session = broker.accept_connected().await;
        let _subscribe = session.read.next().await;
        session.send_disconnect(DisconnectReason::SessionTakenOver).await;
        let next = timeout(Duration::from_secs(2), session.read.next()).await;
        let _ = sent_back_tx.send(match next {
            Ok(None | Some(Err(_))) => None,
            other => Some(format!("{other:?}")),
        });
        broker.accept_session().await.hold().await;
    })
    .await;

    let policy = StandardReconnectPolicy::backoff(Duration::from_millis(20), Duration::from_secs(30));
    let (tx, _rx) = mpsc::channel(4);
    let mut started = TestClient::connected(local_options(port, "taken-over"), static_credentials(), policy, tx).await;
    started
        .client
        .subscribe([("a/b", QoS::AtMostOnce)])
        .await
        .expect("subscribe");

    let taken_over = |phase: &SessionPhase| {
        matches!(
            phase,
            SessionPhase::Disconnected(ConnectionOutcome::Transport(
                mqtt_glide::TransportError::BrokerDisconnect {
                    reason: DisconnectReason::SessionTakenOver,
                    ..
                }
            ))
        )
    };
    let mut seen = Vec::new();
    timeout(Duration::from_secs(5), async {
        loop {
            started.phase.changed().await.expect("driver alive");
            let current = started.phase.borrow_and_update().clone();
            if taken_over(&current) {
                return;
            }
            seen.push(current);
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no SessionTakenOver outcome; phases: {seen:?}"));
    let sent_back = timeout(Duration::from_secs(3), sent_back_rx)
        .await
        .expect("in time")
        .expect("peer alive");
    assert_eq!(sent_back, None, "the client closed without an answer");

    started.shutdown().await;
    peer.abort();
}

/// Waiting for room in a full inbound sink while restoring subscriptions does not count
/// against the SUBACK deadline: a slow consumer is no broker that does not answer, and the
/// client used to reconnect into the same messages again and again.
#[tokio::test]
async fn slow_consumer_during_resubscribe_keeps_the_connection() {
    let connects = Arc::new(AtomicUsize::new(0));
    let (port, broker) = spawn_peer_broker({
        let connects = Arc::clone(&connects);
        move |broker| async move {
            loop {
                let mut session = broker.accept_session().await;
                let index = connects.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    session.expect_connect().await;
                    session.send_connack_success().await;
                    if index == 0 {
                        session.expect_subscribe_grant_qos0().await;
                        session.expect_subscribe_grant_qos0().await;
                        return;
                    }
                    // Both SUBSCRIBEs of the restore, then retained messages for the first
                    // filter between the two SUBACKs.
                    let ids = session.expect_subscribe_ids(2).await;
                    session.send_suback_qos0(ids[0], 1).await;
                    for payload in ["r1", "r2", "r3"] {
                        session.feed_publish("a/retained", payload, true);
                    }
                    session.send_suback_qos0(ids[1], 1).await;
                    while let Some(Ok(_)) = session.read.next().await {}
                });
            }
        }
    })
    .await;

    let options = local_options(port, "slow-sink").ack_timeout(Duration::from_secs(1));
    let (tx, mut rx) = mpsc::channel(1);
    let mut started = TestClient::connected(options, static_credentials(), quick_retry(), tx).await;
    for filter in ["a/#", "b/#"] {
        started
            .client
            .subscribe([(filter, QoS::AtMostOnce)])
            .await
            .expect("subscribe");
    }

    // One message per 1.5 s: the three retained ones hold the restore for well over the 1 s
    // SUBACK deadline, which still leaves room for a slow scheduler.
    let mut got = Vec::new();
    while got.len() < 3 {
        let message = timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("in time")
            .expect("open");
        got.push(String::from_utf8_lossy(&message.payload).into_owned());
        tokio::time::sleep(Duration::from_millis(1500)).await;
    }
    assert_eq!(got, ["r1", "r2", "r3"]);
    wait_for_phase(&mut started.phase, Duration::from_secs(2), |phase| {
        matches!(phase, SessionPhase::Connected { .. })
    })
    .await;
    assert_eq!(connects.load(Ordering::SeqCst), 2, "no reconnect after the restore");

    started.shutdown().await;
    broker.abort();
}

/// A broker that refuses the client with DISCONNECT 0x87 while subscriptions are restored makes
/// the client drop its cached credentials, as the same DISCONNECT does in a running session.
#[tokio::test]
async fn not_authorized_during_resubscribe_invalidates_credentials() {
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        broker.accept_connected().await.expect_subscribe_grant_qos0().await;

        let mut session = broker.accept_connected().await;
        let _subscribe = session.read.next().await;
        session.send_disconnect(DisconnectReason::NotAuthorized).await;
        session.hold().await;
    })
    .await;

    let invalidations = Arc::new(AtomicUsize::new(0));
    let credentials = CountingInvalidate {
        invalidations: Arc::clone(&invalidations),
    };
    let policy = StandardReconnectPolicy::backoff(Duration::from_millis(20), Duration::from_secs(30));
    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::connected(local_options(port, "refused-restore"), credentials, policy, tx).await;
    started
        .client
        .subscribe([("a/b", QoS::AtMostOnce)])
        .await
        .expect("subscribe");
    wait_until(
        Duration::from_secs(5),
        || invalidations.load(Ordering::SeqCst) == 1,
        "credentials invalidated",
    )
    .await;

    started.shutdown().await;
    peer.abort();
}

/// While a full inbound sink holds the restore of subscriptions, the client keeps the
/// connection alive with PINGREQs and takes the PINGRESPs: nothing else is written then, and a
/// broker closes a client that stays silent for 1.5 times the Keep Alive ([MQTT-3.1.2-22]).
#[tokio::test]
async fn resubscribe_held_by_a_full_sink_keeps_pinging() {
    let (pings_tx, pings_rx) = tokio::sync::oneshot::channel();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_connected().await;
        session.expect_subscribe_grant_qos0().await;
        session.expect_subscribe_grant_qos0().await;
        drop(session);

        let mut session = broker.accept_connected().await;
        let ids = session.expect_subscribe_ids(2).await;
        session.send_suback_qos0(ids[0], 1).await;
        for payload in ["r1", "r2"] {
            session.feed_publish("a/retained", payload, true);
        }
        session.write.flush().await.expect("flush");
        // The sink holds one message and the consumer is asleep: count the PINGREQs meanwhile.
        let mut pings = 0;
        let listen = tokio::time::sleep(Duration::from_millis(2500));
        tokio::pin!(listen);
        loop {
            tokio::select! {
                () = &mut listen => break,
                frame = session.read.next() => match frame {
                    Some(Ok((DecodedFrame::Control(Packet::PingRequest), _))) => {
                        pings += 1;
                        session.write.send(Packet::PingResponse).await.expect("PINGRESP");
                    }
                    Some(Ok(_)) => {}
                    _ => break,
                },
            }
        }
        let _ = pings_tx.send(pings);
        session.send_suback_qos0(ids[1], 1).await;
        session.hold().await;
    })
    .await;

    let options = local_options(port, "pinging-restore")
        .keep_alive(1)
        .ack_timeout(Duration::from_secs(1));
    let (tx, mut rx) = mpsc::channel(1);
    let started = TestClient::connected(options, static_credentials(), quick_retry(), tx).await;
    for filter in ["a/#", "b/#"] {
        started
            .client
            .subscribe([(filter, QoS::AtMostOnce)])
            .await
            .expect("subscribe");
    }

    // Take nothing until the broker has counted; r1 fills the one-slot sink, r2 waits.
    let pings = timeout(Duration::from_secs(8), pings_rx)
        .await
        .expect("in time")
        .expect("peer alive");
    assert!(pings >= 1, "no PINGREQ while the sink held the restore");
    for expected in ["r1", "r2"] {
        let message = timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("in time")
            .expect("open");
        assert_eq!(&message.payload[..], expected.as_bytes());
    }

    started.shutdown().await;
    peer.abort();
}

/// A credentials provider that never answers fails the connect within `connect_timeout`
/// instead of keeping the driver connecting for good.
#[tokio::test]
async fn hanging_credentials_provider_is_bounded_by_the_connect_timeout() {
    struct Hangs;
    impl mqtt_glide::CredentialsProvider for Hangs {
        async fn credentials(&self) -> Result<(String, Password), AuthError> {
            std::future::pending().await
        }
    }

    let (port, peer) = spawn_peer_broker(|broker| async move {
        broker.accept_session().await.hold().await;
    })
    .await;
    let options = local_options(port, "hanging-credentials").connect_timeout(Duration::from_millis(300));
    let (tx, _rx) = mpsc::channel(4);
    let mut started = TestClient::spawn(options, Hangs, NoReconnect, tx);

    let disconnected = wait_for_phase(&mut started.phase, Duration::from_secs(3), |phase| {
        matches!(phase, SessionPhase::Disconnected(_))
    })
    .await;
    assert!(
        format!("{disconnected:?}").contains("credentials timed out"),
        "{disconnected:?}"
    );
    let _ = timeout(Duration::from_secs(5), started.run)
        .await
        .expect("driver stops");
    peer.abort();
}

/// Credentials the CONNECT cannot carry (a token over 65 535 bytes, U+0000 in the user name)
/// fail as the provider's error before anything is written, instead of looping as a protocol
/// error on every reconnect.
#[rstest]
#[case::long_password(String::from("device"), Password::new(vec![b'x'; 70_000]))]
#[case::nul_in_user_name(String::from("dev\0ice"), Password::new("secret"))]
#[tokio::test]
async fn credentials_the_connect_cannot_carry_fail_as_a_provider_error(
    #[case] username: String,
    #[case] password: Password,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let peer = tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        let (mut tcp, _) = listener.accept().await.expect("accept");
        let mut received = Vec::new();
        let _ = timeout(Duration::from_secs(5), tcp.read_to_end(&mut received)).await;
        received
    });
    let (tx, _rx) = mpsc::channel(4);
    let mut started = TestClient::spawn(
        local_options(port, "bad-credentials"),
        mqtt_glide::StaticCredentials::new(username, password),
        NoReconnect,
        tx,
    );

    let disconnected = wait_for_phase(&mut started.phase, Duration::from_secs(3), |phase| {
        matches!(phase, SessionPhase::Disconnected(_))
    })
    .await;
    assert!(
        matches!(
            disconnected,
            SessionPhase::Disconnected(ConnectionOutcome::Auth(AuthError::Provider(_)))
        ),
        "{disconnected:?}"
    );
    let _ = timeout(Duration::from_secs(5), started.run)
        .await
        .expect("driver stops");
    assert!(peer.await.expect("peer").is_empty(), "nothing may reach the broker");
}

/// `shutdown()` while subscriptions are being restored ends the session with one Normal
/// Disconnection, the last packet: the session is up since the CONNACK, and a dropped
/// connection would make the broker publish the Will.
#[tokio::test]
async fn shutdown_during_resubscribe_sends_disconnect() {
    let (in_resubscribe_tx, in_resubscribe_rx) = tokio::sync::oneshot::channel();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        broker.accept_connected().await.expect_subscribe_grant_qos0().await;

        let mut session = broker.accept_connected().await;
        let _subscribe = session.read.next().await; // left unanswered
        let _ = in_resubscribe_tx.send(());
        timeout(
            Duration::from_secs(3),
            session.expect_disconnect(DisconnectReason::NormalDisconnection),
        )
        .await
        .expect("DISCONNECT in time");
        // The one DISCONNECT is the last packet ([MQTT-3.14.4-1]).
        let after = timeout(Duration::from_secs(3), session.read.next()).await;
        assert!(
            matches!(after, Ok(None | Some(Err(_)))),
            "only the close may follow the DISCONNECT: {after:?}"
        );
    })
    .await;

    let options = local_options(port, "will")
        .will(WillMessage::new("status/will", "died"))
        .ack_timeout(Duration::from_secs(10));
    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::connected(options, static_credentials(), quick_retry(), tx).await;
    started
        .client
        .subscribe([("a/b", QoS::AtMostOnce)])
        .await
        .expect("subscribe");
    timeout(Duration::from_secs(5), in_resubscribe_rx)
        .await
        .expect("restore started")
        .expect("peer alive");

    started.shutdown().await;
    join_peer(peer).await;
}

/// A PUBACK that arrives right before the broker closes the connection still completes the
/// publish: the write task applies the acknowledgements already queued before it fails what
/// is left with `ConnectionLost`. Two workers, so the read task's end and the write task race.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn puback_right_before_close_completes_the_publish() {
    let (port, broker) = spawn_peer_broker(|broker| async move {
        loop {
            let mut session = broker.accept_session().await;
            tokio::spawn(async move {
                session.expect_connect().await;
                session.send_connack_success().await;
                while let Some(Ok((frame, _))) = session.read.next().await {
                    if let DecodedFrame::Publish(packet) = frame
                        && let Some(packet_id) = packet.meta.packet_id
                    {
                        session.send_puback(packet_id).await;
                        return; // the PUBACK is on the wire, then the close
                    }
                }
            });
        }
    })
    .await;

    let mut lost = 0;
    for _ in 0..40 {
        let (tx, _rx) = mpsc::channel(4);
        let started =
            TestClient::connected(local_options(port, "ack-close"), static_credentials(), NoReconnect, tx).await;
        match started.client.publish("t/ack", "x").qos(QoS::AtLeastOnce).await {
            Ok(_) => {}
            Err(error) if matches!(error.error, mqtt_glide::ClientError::ConnectionLost) => lost += 1,
            Err(error) => panic!("unexpected {error:?}"),
        }
        let _ = timeout(Duration::from_secs(5), started.run).await;
    }
    assert_eq!(lost, 0, "publishes the broker acknowledged failed with ConnectionLost");
    broker.abort();
}

/// Dropping the driver future of `connect` ends the session with it: the read and write tasks
/// it spawned stop, the socket closes, a publish in flight resolves instead of hanging, and the
/// client no longer reports the session as up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_driver_ends_the_session() {
    use tokio::io::AsyncReadExt;

    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let (published_tx, published_rx) = tokio::sync::oneshot::channel();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        let session = broker.accept_connected().await;
        // Never acknowledges; reports the PUBLISH, then when the client closes the socket.
        let mut raw = session.read.into_inner();
        let mut buf = vec![0u8; 4096];
        let mut published = Some(published_tx);
        while let Ok(read) = raw.read(&mut buf).await {
            if read == 0 {
                break;
            }
            let _ = published.take().map(|tx| tx.send(()));
        }
        let _ = closed_tx.send(());
        drop(session.write);
    })
    .await;

    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::connected(
        local_options(port, "dropped-driver"),
        static_credentials(),
        NoReconnect,
        tx,
    )
    .await;

    let publish = tokio::spawn({
        let client = started.client.clone();
        async move {
            client
                .publish("t/hang", "x")
                .qos(QoS::AtLeastOnce)
                .ack_timeout(None)
                .await
        }
    });
    timeout(Duration::from_secs(3), published_rx)
        .await
        .expect("publish on the wire")
        .expect("peer alive");
    started.run.abort();
    let _ = started.run.await;

    timeout(Duration::from_secs(3), closed_rx)
        .await
        .expect("socket closed")
        .expect("peer alive");
    let in_flight = timeout(Duration::from_secs(3), publish)
        .await
        .expect("the publish in flight resolves")
        .expect("join");
    assert!(in_flight.is_err(), "{in_flight:?}");
    // A health check must not see the dropped session as up.
    assert!(!started.client.is_connected(), "still reported as connected");
    assert!(
        matches!(
            *started.phase.borrow(),
            SessionPhase::Disconnected(ConnectionOutcome::Shutdown(_))
        ),
        "{:?}",
        *started.phase.borrow()
    );
    peer.abort();
}

/// A `requester()` call given up before its SUBACK leaves no route behind: a later message on
/// that topic reaches the application instead of being swallowed as a response nobody waits for.
#[tokio::test]
async fn cancelled_requester_leaves_no_route_behind() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
    let broker = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut buf = vec![0u8; 4096];
        let _ = socket.read(&mut buf).await.expect("CONNECT");
        socket
            .write_all(&[0x20, 0x03, 0x00, 0x00, 0x00])
            .await
            .expect("CONNACK");
        // Never answers the SUBSCRIBE; on cue delivers a QoS 0 PUBLISH with Correlation Data.
        let _ = go_rx.await;
        let topic = b"svc/replies";
        let mut body = Vec::new();
        body.extend_from_slice(&u16::try_from(topic.len()).expect("short").to_be_bytes());
        body.extend_from_slice(topic);
        body.extend_from_slice(&[5, 0x09, 0, 2, b'c', b'1']);
        body.extend_from_slice(b"payload");
        let mut frame = vec![0x30, u8::try_from(body.len()).expect("short")];
        frame.extend_from_slice(&body);
        socket.write_all(&frame).await.expect("PUBLISH");
        std::future::pending::<()>().await;
    });

    let (tx, mut rx) = mpsc::channel::<InboundMessage>(4);
    let client = mqtt_glide::ClientBuilder::new(format!("mqtt://127.0.0.1:{port}"))
        .expect("url")
        .inbound_sink(tx)
        .connect()
        .await
        .expect("connect");
    let gave_up = timeout(Duration::from_millis(200), client.requester("svc/replies")).await;
    assert!(gave_up.is_err(), "the SUBACK never comes");

    let _ = go_tx.send(());
    let message = timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("delivered to the application")
        .expect("open");
    assert_eq!(&*message.topic, "svc/replies");
    client.shutdown().await;
    broker.abort();
}

/// `shutdown()` while the CONNACK is still due ends the attempt with a Normal Disconnection: the
/// broker may have accepted the CONNECT already, and a dropped connection would make it publish
/// the Will. DISCONNECT may precede the CONNACK (§3.1.4).
#[tokio::test]
async fn shutdown_before_the_connack_sends_disconnect() {
    let (connect_seen_tx, connect_seen_rx) = tokio::sync::oneshot::channel();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        let _ = connect_seen_tx.send(());
        timeout(
            Duration::from_secs(3),
            session.expect_disconnect(DisconnectReason::NormalDisconnection),
        )
        .await
        .expect("DISCONNECT in time");
    })
    .await;

    let options = local_options(port, "will-before-connack").will(WillMessage::new("status/will", "died"));
    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::spawn(options, static_credentials(), NoReconnect, tx);
    timeout(Duration::from_secs(5), connect_seen_rx)
        .await
        .expect("CONNECT in time")
        .expect("peer alive");

    started.client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), started.run)
        .await
        .expect("driver stops");
    join_peer(peer).await;
}

/// `shutdown()` in the moment the CONNACK arrives (here from the lifecycle hook, which runs
/// right after it) still ends the session with a Normal Disconnection instead of dropping it.
#[tokio::test]
async fn shutdown_racing_the_connack_sends_disconnect() {
    use futures_util::FutureExt;

    struct ShutdownOnConnected(Arc<std::sync::OnceLock<mqtt_glide::MqttClient>>);
    impl mqtt_glide::LifecycleHook for ShutdownOnConnected {
        fn on_lifecycle(&self, phase: &SessionPhase) {
            if matches!(phase, SessionPhase::Connected { .. })
                && let Some(client) = self.0.get()
            {
                let _ = client.shutdown().now_or_never();
            }
        }
    }

    let (port, peer) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_connected().await;
        timeout(
            Duration::from_secs(3),
            session.expect_disconnect(DisconnectReason::NormalDisconnection),
        )
        .await
        .expect("DISCONNECT in time");
    })
    .await;

    let shared = Arc::new(std::sync::OnceLock::new());
    let options = local_options(port, "will-at-connack").will(WillMessage::new("status/will", "died"));
    let (tx, _rx) = mpsc::channel::<InboundMessage>(4);
    let (client, connection, _phase) = connect(
        options,
        static_credentials(),
        NoReconnect,
        tx,
        ShutdownOnConnected(Arc::clone(&shared)),
    )
    .expect("wiring");
    let _ = shared.set(client);
    let outcome = timeout(Duration::from_secs(5), connection.run())
        .await
        .expect("driver stops");
    assert!(outcome.is_ok(), "a shutdown ends the driver cleanly: {outcome:?}");
    join_peer(peer).await;
}

/// A broker reached on reconnect that announces no Wildcard or Shared Subscriptions (a failover
/// node configured differently) gets only the filters it accepts; the others are listed as
/// refused with the reason it would give, instead of a SUBSCRIBE it ends the connection over
/// and a reconnect that restores it again, for ever.
#[tokio::test]
async fn restore_leaves_out_filters_the_broker_does_not_accept() {
    let (restored_tx, restored_rx) = tokio::sync::oneshot::channel();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        broker.accept_connected().await.expect_subscribe_grant_qos0().await;

        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session
            .send_connack(ConnectAck {
                wildcard_subscription_available: false,
                shared_subscription_available: false,
                ..ConnectAck::default()
            })
            .await;
        let mut restored = Vec::new();
        while let Ok(Some(Ok((frame, _)))) = timeout(Duration::from_millis(500), session.read.next()).await {
            if let DecodedFrame::Control(Packet::Subscribe(subscribe)) = frame {
                restored.extend(subscribe.topic_filters.iter().map(|(filter, _)| filter.to_string()));
                session
                    .send_suback_qos0(subscribe.packet_id, subscribe.topic_filters.len())
                    .await;
            }
        }
        let _ = restored_tx.send(restored);
        session.hold().await;
    })
    .await;

    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::connected(local_options(port, "failover"), static_credentials(), quick_retry(), tx).await;
    let mut refused = started.client.refused_subscriptions();
    started
        .client
        .subscribe([
            ("plain/topic", QoS::AtMostOnce),
            ("wild/#", QoS::AtMostOnce),
            ("$share/group/shared/topic", QoS::AtMostOnce),
        ])
        .await
        .expect("subscribe");

    let restored = timeout(Duration::from_secs(5), restored_rx)
        .await
        .expect("restore in time")
        .expect("peer alive");
    assert_eq!(restored, ["plain/topic"]);
    let listed = timeout(Duration::from_secs(5), refused.wait_for(|refused| refused.len() == 2))
        .await
        .expect("listed in time")
        .expect("watch")
        .clone();
    let reasons: Vec<_> = listed
        .iter()
        .map(|refused| (&*refused.filter, refused.reason))
        .collect();
    assert_eq!(
        reasons,
        [
            (
                "$share/group/shared/topic",
                SubscribeAckReason::SharedSubscriptionNotSupported
            ),
            ("wild/#", SubscribeAckReason::WildcardSubscriptionsNotSupported),
        ]
    );
    assert!(started.client.is_connected(), "the restore kept the connection");
    started.shutdown().await;
    peer.abort();
}

/// Not enforcing, the restore on a broker that announces none of the SUBSCRIBE features sends
/// every filter and the identifier as subscribed.
#[tokio::test]
async fn restore_sends_what_the_broker_rules_out_when_not_enforcing() {
    let (restored_tx, restored_rx) = tokio::sync::oneshot::channel();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        broker.accept_connected().await.expect_subscribe_grant_qos0().await;

        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session
            .send_connack(ConnectAck {
                wildcard_subscription_available: false,
                shared_subscription_available: false,
                subscription_identifiers_available: false,
                ..ConnectAck::default()
            })
            .await;
        let subscribe = session.next_subscribe().await.expect("restored SUBSCRIBE");
        session
            .send_suback_qos0(subscribe.packet_id, subscribe.topic_filters.len())
            .await;
        let filters: Vec<String> = subscribe.topic_filters.iter().map(|(f, _)| f.to_string()).collect();
        let _ = restored_tx.send((filters, subscribe.id));
        session.hold().await;
    })
    .await;

    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::connected(
        local_options(port, "not-enforcing-restore").enforce_server_subscription_capabilities(false),
        static_credentials(),
        quick_retry(),
        tx,
    )
    .await;
    started
        .client
        .subscribe_with_id(
            NonZeroU32::new(7).expect("id"),
            [("wild/#", QoS::AtMostOnce), ("$share/group/jobs", QoS::AtMostOnce)],
        )
        .await
        .expect("subscribe");

    let (mut restored, id) = timeout(Duration::from_secs(5), restored_rx)
        .await
        .expect("restore in time")
        .expect("peer alive");
    restored.sort(); // the restore order is not the subscribe order
    assert_eq!(restored, ["$share/group/jobs", "wild/#"]);
    assert_eq!(id, NonZeroU32::new(7));
    started.shutdown().await;
    peer.abort();
}

/// A filter too long for the Maximum Packet Size a broker announces on reconnect is listed as
/// refused instead of forgotten, and restored by a later connection whose limit takes it.
#[tokio::test]
async fn filter_too_long_for_one_connection_is_restored_by_the_next() {
    let long = format!("long/{}", "x".repeat(200));
    let (restored_tx, mut restored_rx) = mpsc::channel::<Vec<String>>(4);
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        broker.accept_connected().await.expect_subscribe_grant_qos0().await;
        for max_packet_size in [Some(128), None] {
            let mut session = broker.accept_session().await;
            session.expect_connect().await;
            session
                .send_connack(ConnectAck {
                    max_packet_size,
                    ..ConnectAck::default()
                })
                .await;
            let mut restored = Vec::new();
            while let Ok(Some(Ok((frame, _)))) = timeout(Duration::from_millis(300), session.read.next()).await {
                if let DecodedFrame::Control(Packet::Subscribe(subscribe)) = frame {
                    restored.extend(subscribe.topic_filters.iter().map(|(filter, _)| filter.to_string()));
                    session
                        .send_suback_qos0(subscribe.packet_id, subscribe.topic_filters.len())
                        .await;
                }
            }
            // The registry keeps no order among the filters of one SUBSCRIBE.
            restored.sort();
            let _ = restored_tx.send(restored).await;
        }
        broker.accept_session().await.hold().await;
    })
    .await;

    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::connected(
        local_options(port, "packet-size"),
        static_credentials(),
        quick_retry(),
        tx,
    )
    .await;
    let mut refused = started.client.refused_subscriptions();
    started
        .client
        .subscribe([("short/topic", QoS::AtMostOnce), (long.as_str(), QoS::AtMostOnce)])
        .await
        .expect("subscribe");

    let small = timeout(Duration::from_secs(5), restored_rx.recv())
        .await
        .expect("in time");
    assert_eq!(small, Some(vec!["short/topic".to_owned()]));
    let listed = timeout(Duration::from_secs(5), refused.wait_for(|refused| refused.len() == 1))
        .await
        .expect("listed in time")
        .expect("watch")
        .clone();
    assert_eq!(&*listed[0].filter, long.as_str());
    assert_eq!(
        listed[0].reason_string.as_deref(),
        Some("too long for the broker's Maximum Packet Size")
    );

    let roomy = timeout(Duration::from_secs(5), restored_rx.recv())
        .await
        .expect("in time");
    assert_eq!(roomy, Some(vec![long.clone(), "short/topic".to_owned()]));
    timeout(Duration::from_secs(5), refused.wait_for(Vec::is_empty))
        .await
        .expect("cleared in time")
        .expect("watch");
    started.shutdown().await;
    peer.abort();
}

/// A `ClientBuilder::connect()` the caller gives up on (a timeout around it) does not leave
/// the driver behind: the attempt ends and no reconnect follows, although the policy retries.
#[tokio::test]
async fn connect_given_up_by_the_caller_stops_the_driver() {
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_session().await;
        session.expect_connect().await; // never answered
        // A Normal Disconnection (the CONNECT may have been accepted), then the socket closes.
        let closed = timeout(Duration::from_secs(3), async {
            loop {
                match session.read.next().await {
                    Some(Ok((DecodedFrame::Control(Packet::Disconnect(_)), _))) => continue,
                    Some(Ok(_)) => return false,
                    None | Some(Err(_)) => return true,
                }
            }
        })
        .await;
        let _ = closed_tx.send(closed.unwrap_or(false));
        assert!(
            !broker.try_accept_within(Duration::from_millis(1500)).await,
            "the driver dialed again after connect() was given up"
        );
    })
    .await;

    let connecting = mqtt_glide::ClientBuilder::new(format!("mqtt://127.0.0.1:{port}"))
        .expect("url")
        .options(|options| options.connect_timeout(Duration::from_millis(500)))
        .reconnect(quick_retry())
        .discard_inbound()
        .connect();
    assert!(
        timeout(Duration::from_millis(100), connecting).await.is_err(),
        "no CONNACK, no client"
    );

    let closed = timeout(Duration::from_secs(5), closed_rx)
        .await
        .expect("in time")
        .expect("peer alive");
    assert!(closed, "the connection the caller gave up on was left open");
    join_peer(peer).await;
}

/// A broker that keeps the connection up but never answers a SUBSCRIBE or UNSUBSCRIBE: the ack
/// watchdog ends the connection as unresponsive, naming the answer it waited for.
#[rstest]
#[case::subscribe(mqtt_glide::Awaited::SubAck)]
#[case::unsubscribe(mqtt_glide::Awaited::UnsubAck)]
#[tokio::test]
async fn a_broker_that_drops_a_request_is_left_after_the_ack_stall_timeout(#[case] awaited: mqtt_glide::Awaited) {
    let (port, peer) = spawn_peer_broker(|broker| async move {
        let mut session = broker.accept_connected().await;
        // Reads everything, answers nothing.
        while session.read.next().await.is_some() {}
    })
    .await;
    let options = local_options(port, "dropped-request")
        .ack_timeout(Duration::from_millis(300))
        .ack_stall_timeout(Some(Duration::from_secs(1)));
    let (tx, _rx) = mpsc::channel(4);
    let mut started = TestClient::connected(options, static_credentials(), NoReconnect, tx).await;

    let started_at = tokio::time::Instant::now();
    let answer = if awaited == mqtt_glide::Awaited::SubAck {
        started
            .client
            .subscribe([("dropped/t", QoS::AtLeastOnce)])
            .await
            .map(drop)
    } else {
        started.client.unsubscribe(["dropped/t"]).await.map(drop)
    };
    assert!(answer.is_err(), "no answer: the caller's ack timeout ends the wait");
    let ended = wait_for_phase(&mut started.phase, Duration::from_secs(5), |phase| {
        matches!(phase, SessionPhase::Disconnected(_))
    })
    .await;
    assert!(
        started_at.elapsed() >= Duration::from_millis(900),
        "{:?}",
        started_at.elapsed()
    );
    assert!(
        matches!(
            ended,
            SessionPhase::Disconnected(ConnectionOutcome::Transport(mqtt_glide::TransportError::Unresponsive {
                awaited: found,
                ..
            })) if found == awaited
        ),
        "{ended:?}"
    );
    peer.abort();
}

/// A response topic the broker refuses to subscribe or to unsubscribe: the error carries the
/// broker's Reason String along with its reason code.
#[tokio::test]
async fn a_refused_response_topic_carries_the_reason_string() {
    use mqtt_glide::codec::{SubscribeAck, UnsubscribeAck, UnsubscribeAckReason};

    let (port, peer) = spawn_peer_broker(|broker| async move {
        let mut session = broker.accept_connected().await;
        let denied = session.next_subscribe().await.expect("SUBSCRIBE");
        session
            .write
            .send(Packet::SubscribeAck(SubscribeAck {
                packet_id: denied.packet_id,
                status: vec![SubscribeAckReason::NotAuthorized],
                properties: Default::default(),
                reason_string: Some("acl: replies/denied".into()),
            }))
            .await
            .expect("SUBACK");
        let kept = session.next_subscribe().await.expect("SUBSCRIBE");
        session.grant_qos1(&kept).await;
        while let Some(Ok((frame, _))) = session.read.next().await {
            if let DecodedFrame::Control(Packet::Unsubscribe(unsubscribe)) = frame {
                session
                    .write
                    .send(Packet::UnsubscribeAck(UnsubscribeAck {
                        packet_id: unsubscribe.packet_id,
                        properties: Default::default(),
                        reason_string: Some("acl: keep replies/kept".into()),
                        status: vec![UnsubscribeAckReason::NotAuthorized],
                    }))
                    .await
                    .expect("UNSUBACK");
            }
        }
    })
    .await;
    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::connected(
        local_options(port, "refused-reply"),
        static_credentials(),
        NoReconnect,
        tx,
    )
    .await;

    let refused = started.client.requester("replies/denied").await.expect_err("refused");
    let mqtt_glide::ClientError::SubscribeRefused(refusal) = &refused else {
        panic!("{refused:?}");
    };
    assert_eq!(refusal.filter, "replies/denied");
    assert_eq!(refusal.reason, SubscribeAckReason::NotAuthorized);
    assert_eq!(refusal.reason_string.as_deref(), Some("acl: replies/denied"));

    let requester = started.client.requester("replies/kept").await.expect("requester");
    let refused = requester.close().await.expect_err("refused");
    let mqtt_glide::ClientError::UnsubscribeRefused {
        reason, reason_string, ..
    } = &refused
    else {
        panic!("{refused:?}");
    };
    assert_eq!(*reason, UnsubscribeAckReason::NotAuthorized);
    assert_eq!(reason_string.as_deref(), Some("acl: keep replies/kept"));

    started.shutdown().await;
    peer.abort();
}

/// A connection lost while it restored subscriptions leaves the broker's new session without
/// the filters it had not answered yet. The next connection resumes that session (Session
/// Present = 1) and subscribes to exactly those again, and `Connected` waits for their answer.
///
/// No step waits on time: a QoS 1 PUBLISH behind each SUBACK is the barrier. The client reads
/// in order, so its PUBACK proves it has applied the SUBACK.
#[tokio::test]
async fn interrupted_restore_is_finished_on_a_resumed_session() {
    let (restored_tx, restored_rx) = tokio::sync::oneshot::channel();
    // Connection 3: the broker holds its SUBACK until the test saw the client not Connected.
    let (asked_tx, asked_rx) = tokio::sync::oneshot::channel::<()>();
    let (checked_tx, checked_rx) = tokio::sync::oneshot::channel::<()>();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        // Two SUBSCRIBEs, granted.
        let mut session = broker.accept_connected().await;
        for _ in 0..2 {
            let subscribe = session.next_subscribe().await.expect("SUBSCRIBE");
            session.grant_qos1(&subscribe).await;
        }
        session.send_disconnect(DisconnectReason::ServerShuttingDown).await;
        drop(session);

        // Session lost (Session Present = 0): the client restores both, the broker grants the
        // first and the link drops before it answers the second.
        let mut session = broker.accept_connected().await;
        let first = session.next_subscribe().await.expect("first restore SUBSCRIBE");
        let _second = session.next_subscribe().await.expect("second restore SUBSCRIBE");
        session.grant_qos1(&first).await;
        let granted: Vec<String> = first.topic_filters.iter().map(|(f, _)| f.to_string()).collect();
        session.publish_qos1_barrier(&granted[0], 9, |_| {}).await;
        drop(session);

        // The broker kept the session this restore created: Session Present = 1.
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session
            .send_connack(ConnectAck {
                session_present: true,
                ..ConnectAck::default()
            })
            .await;
        let mut restored = Vec::new();
        if let Ok(Some(subscribe)) = timeout(Duration::from_secs(5), session.next_subscribe()).await {
            restored.extend(subscribe.topic_filters.iter().map(|(f, _)| f.to_string()));
            let _ = asked_tx.send(());
            let _ = checked_rx.await;
            session.grant_qos1(&subscribe).await;
            let mut more = Vec::new();
            session
                .publish_qos1_barrier(&granted[0], 11, |subscribe| more.push(subscribe))
                .await;
            for subscribe in more {
                restored.extend(subscribe.topic_filters.iter().map(|(f, _)| f.to_string()));
                session.grant_qos1(&subscribe).await;
            }
        }
        let _ = restored_tx.send((granted, restored));
        session.hold().await;
    })
    .await;

    let options = local_options(port, "half-restored")
        .clean_start(false)
        .session_expiry_interval(60)
        .connect_timeout(Duration::from_secs(1));
    let (tx, _rx) = mpsc::channel(4);
    let started = TestClient::connected(options, static_credentials(), quick_retry(), tx).await;
    for filter in ["restore/a", "restore/b"] {
        started
            .client
            .subscribe([(filter, QoS::AtLeastOnce)])
            .await
            .expect("subscribe");
    }

    timeout(Duration::from_secs(10), asked_rx)
        .await
        .expect("third connection in time")
        .expect("peer alive");
    assert!(
        !started.client.is_connected(),
        "Connected waits for the answer to the resumed restore"
    );
    let _ = checked_tx.send(());
    let (granted, restored) = timeout(Duration::from_secs(10), restored_rx)
        .await
        .expect("third connection in time")
        .expect("peer alive");
    let missing: Vec<String> = ["restore/a", "restore/b"]
        .into_iter()
        .filter(|filter| !granted.iter().any(|g| g == filter))
        .map(String::from)
        .collect();
    assert_eq!(
        restored, missing,
        "only the filter the interrupted restore never got back is subscribed again"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !started.client.is_connected() {
        assert!(tokio::time::Instant::now() < deadline, "Connected after the answer");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    started.shutdown().await;
    peer.abort();
}

/// Reconnects after 10 ms, whatever ended the connection, until the driver is told to stop.
#[derive(Debug, Clone, Copy)]
struct RetryAll;

impl mqtt_glide::ReconnectPolicy for RetryAll {
    fn delay_after(&self, outcome: &ConnectionOutcome, _ctx: &mqtt_glide::ReconnectContext) -> Option<Duration> {
        match outcome {
            ConnectionOutcome::Shutdown(_) | ConnectionOutcome::Fatal(_) => None,
            _ => Some(Duration::from_millis(10)),
        }
    }
}

/// Fails the final step of its second exchange, as a server signature that does not verify.
struct FailSecondFinish(Arc<AtomicUsize>);

struct FinishCounter(Arc<AtomicUsize>);

impl mqtt_glide::Authenticator for FailSecondFinish {
    type Exchange = FinishCounter;
    fn method(&self) -> &str {
        "m"
    }
    async fn start(&self) -> Result<(FinishCounter, Option<bytes::Bytes>), AuthError> {
        Ok((FinishCounter(Arc::clone(&self.0)), None))
    }
}

impl mqtt_glide::AuthExchange for FinishCounter {
    async fn respond(&mut self, _challenge: Option<bytes::Bytes>) -> Result<Option<bytes::Bytes>, AuthError> {
        Ok(None)
    }
    async fn finish(&mut self, _data: Option<bytes::Bytes>) -> Result<(), AuthError> {
        if self.0.fetch_add(1, Ordering::SeqCst) == 1 {
            return Err(AuthError::Provider("server signature does not verify".into()));
        }
        Ok(())
    }
}

/// [MQTT-3.2.2-5] A CONNACK with Session Present 0 discards the client's session state even
/// when the connection then fails on the client's side: the next connection resumes the empty
/// session that CONNECT created, so the subscriptions are restored and the unacknowledged
/// publish is not resent into it.
#[tokio::test]
async fn a_session_the_broker_lost_is_discarded_even_if_that_connection_fails() {
    let ack = |present| ConnectAck {
        session_present: present,
        auth_method: Some("m".into()),
        ..ConnectAck::default()
    };
    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    let (port, peer) = spawn_peer_broker(move |broker| async move {
        // 1: a new session; grant the SUBSCRIBE, keep the QoS 1 PUBLISH unanswered, drop.
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session.send_connack(ack(false)).await;
        loop {
            match session.read.next().await {
                Some(Ok((DecodedFrame::Publish(_), _))) => break,
                Some(Ok((DecodedFrame::Control(Packet::Subscribe(subscribe)), _))) => {
                    session.send_suback_qos0(subscribe.packet_id, 1).await;
                }
                Some(Ok(_)) => {}
                other => panic!("first connection: {other:?}"),
            }
        }
        drop(session);
        // 2: the broker lost the session; the client's last authentication step fails.
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session.send_connack(ack(false)).await;
        while let Ok(Some(_)) = timeout(Duration::from_millis(300), session.read.next()).await {}
        drop(session);
        // 3: the session connection 2 created is present.
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session.send_connack(ack(true)).await;
        let mut seen = Vec::new();
        while let Ok(Some(Ok((frame, _)))) = timeout(Duration::from_millis(800), session.read.next()).await {
            match frame {
                DecodedFrame::Publish(publish) => seen.push(format!("PUBLISH dup={}", publish.meta.dup)),
                DecodedFrame::Control(Packet::Subscribe(subscribe)) => {
                    seen.push("SUBSCRIBE".to_owned());
                    session.send_suback_qos0(subscribe.packet_id, 1).await;
                }
                _ => {}
            }
        }
        let _ = seen_tx.send(seen);
        session.hold().await;
    })
    .await;

    let options = local_options(port, "lost-session")
        .clean_start(false)
        .session_expiry_interval(300)
        .connect_timeout(Duration::from_secs(1))
        .authenticator(FailSecondFinish(Arc::new(AtomicUsize::new(0))));
    let (tx, _rx) = mpsc::channel::<InboundMessage>(16);
    let (client, connection, mut phase) =
        connect(options, static_credentials(), RetryAll, tx, NoopLifecycle).expect("wiring");
    let run = tokio::spawn(connection.run());
    wait_for_phase(&mut phase, Duration::from_secs(5), |p| {
        matches!(p, SessionPhase::Connected { generation: 1, .. })
    })
    .await;
    client
        .subscribe([("lost/sub", QoS::AtMostOnce)])
        .await
        .expect("subscribe");
    let publisher = client.clone();
    let publish = tokio::spawn(async move {
        publisher
            .publish("lost/pub", "payload")
            .qos(QoS::AtLeastOnce)
            .ack_timeout(None)
            .await
    });
    let seen = timeout(Duration::from_secs(10), seen_rx)
        .await
        .expect("third connection")
        .expect("seen");
    assert_eq!(seen, ["SUBSCRIBE"], "restored, and nothing resent into the new session");
    let outcome = timeout(Duration::from_secs(1), publish)
        .await
        .expect("publish ends")
        .expect("join");
    assert!(
        matches!(&outcome, Err(error) if error.error == mqtt_glide::ClientError::ConnectionLost),
        "the broker lost it: {outcome:?}"
    );
    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
    peer.abort();
}

/// More PUBACKs come in than the client's Receive Maximum, while the write task waits for room in
/// the socket: the read task must keep taking them. A broker that reads on only once its own
/// output is written would wait for the client, and the client for the broker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pubacks_beyond_the_receive_maximum_do_not_block_a_full_socket() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Above the default Receive Maximum of 256.
    const PUBLISHES: usize = 1_000;
    /// More than the socket buffers hold, in each direction.
    const LARGE: usize = 32 * 1024 * 1024;

    let (all_received_tx, all_received) = tokio::sync::oneshot::channel();
    let (port, broker) = spawn_peer_broker(move |broker| async move {
        // No Receive Maximum: the client may have 65,535 publishes under way.
        let mut peer = broker.accept_connected().await;
        let mut answers = Vec::new();
        for _ in 0..PUBLISHES {
            let Some(Ok((DecodedFrame::Publish(publish), _))) = peer.read.next().await else {
                panic!("expected a PUBLISH");
            };
            let id = publish.meta.packet_id.expect("QoS 1").get().to_be_bytes();
            // An empty QoS 0 message before each PUBACK keeps them from going over as one burst.
            answers.extend([0x30, 4, 0, 1, b't', 0, 0x40, 2, id[0], id[1]]);
        }
        // Few and large, so that taking them costs the client no time that matters here.
        let mut filler = vec![0x30, 0x84, 0x80, 0x04, 0, 1, b't', 0]; // QoS 0, 64 KiB of payload
        filler.resize(filler.len() + 64 * 1024, 0);
        let filler = filler.repeat(LARGE / filler.len());
        let _ = all_received_tx.send(());

        let mut reader = peer.read.into_inner();
        let writer = peer.write.get_mut();
        // The large PUBLISH has begun; the rest is read only after everything is written.
        reader.read_u8().await.expect("large PUBLISH");
        writer.write_all(&answers).await.expect("PUBACKs");
        writer.write_all(&filler).await.expect("filler");
        let _ = tokio::io::copy(&mut reader, &mut tokio::io::sink()).await;
    })
    .await;

    let client = mqtt_glide::ClientBuilder::new(format!("mqtt://127.0.0.1:{port}"))
        .expect("url")
        .reconnect(NoReconnect)
        .discard_inbound()
        .connect()
        .await
        .expect("connect");
    let window = std::num::NonZeroUsize::new(PUBLISHES).expect("nonzero");
    let publishes = (0..PUBLISHES).map(|_| Publish::new("t", "x").qos(QoS::AtLeastOnce));
    let batch = client.publish_batch(publishes, window);
    let large = async {
        all_received.await.expect("broker read the batch");
        client.publish("t", vec![0; LARGE]).await.expect("large publish queued");
    };
    // Well under the 90 s after which the stalled connection counts as dead.
    let (acknowledged, ()) = timeout(Duration::from_secs(20), async { tokio::join!(batch, large) })
        .await
        .expect("the PUBACKs arrive while the socket is full");
    acknowledged.expect("every publish acknowledged");
    client.shutdown().await;
    join_peer(broker).await;
}
