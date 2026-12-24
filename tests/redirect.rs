//! Server redirection (§4.11) against scripted in-process brokers.

#[path = "common/mod.rs"]
mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::{PeerSession, join_peer, spawn_peer_broker, static_credentials, wait_for_phase};
use futures_util::{SinkExt, StreamExt};
use mqtt_glide::NoReconnect;
use mqtt_glide::codec::{ConnectAck, ConnectAckReason, Disconnect, Packet};
use mqtt_glide::{
    BrokerUrl, ClientBuilder, ClientId, ConnectOptions, ConnectionOutcome, DisconnectReason, InboundMessage,
    NoopLifecycle, QoS, ReconnectPolicy, SessionPhase, TransportError, connect,
};
use tokio::sync::mpsc;
use tokio::time::timeout;

/// Reconnects at once after anything but shutdown.
#[derive(Debug, Clone, Copy)]
struct Immediately;

impl ReconnectPolicy for Immediately {
    fn delay_after(&self, outcome: &ConnectionOutcome, _ctx: &mqtt_glide::ReconnectContext) -> Option<Duration> {
        match outcome {
            ConnectionOutcome::Shutdown(_) | ConnectionOutcome::Fatal(_) => None,
            _ => Some(Duration::ZERO),
        }
    }
}

fn options(port: u16, follow: bool) -> ConnectOptions {
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    ConnectOptions::new(url)
        .client_id(ClientId::from_prefix("redirect"))
        .connect_timeout(Duration::from_secs(1))
        .follow_server_redirects(follow)
}

async fn refuse_with_redirect(session: &mut PeerSession, reason: ConnectAckReason, reference: String) {
    session.expect_connect().await;
    session
        .send_connack(ConnectAck {
            reason_code: reason,
            server_reference: Some(reference.into()),
            ..ConnectAck::default()
        })
        .await;
}

async fn disconnect_with_redirect(session: &mut PeerSession, reason: DisconnectReason, reference: String) {
    session
        .write
        .send(Packet::Disconnect(Disconnect {
            reason_code: reason,
            server_reference: Some(reference.into()),
            ..Disconnect::default()
        }))
        .await
        .expect("send DISCONNECT");
}

/// A CONNACK 0x9C with a Server Reference sends the next CONNECT to that server at once, even
/// when the reconnect policy would not retry.
#[tokio::test]
async fn connack_redirect_is_followed_at_once() {
    let (target_port, target) = spawn_peer_broker(|broker| async move {
        let session = broker.accept_connected().await;
        session.hold().await;
    })
    .await;
    let (port, origin) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_session().await;
        refuse_with_redirect(
            &mut session,
            ConnectAckReason::UseAnotherServer,
            format!("127.0.0.1:{target_port}"),
        )
        .await;
    })
    .await;

    let (tx, _rx) = mpsc::channel::<InboundMessage>(4);
    let (client, connection, mut phase) = connect(
        options(port, true),
        static_credentials(),
        NoReconnect,
        tx,
        NoopLifecycle,
    )
    .expect("wiring");
    let run = tokio::spawn(connection.run());

    wait_for_phase(&mut phase, Duration::from_secs(5), |event| {
        matches!(event, SessionPhase::Connected { .. })
    })
    .await;
    assert!(client.is_connected());

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await.expect("run join");
    join_peer(origin).await;
    target.abort();
}

/// A Client Identifier one server assigned belongs to that server: after a redirect the client
/// asks the other server for its own instead of presenting a foreign one.
#[tokio::test]
async fn an_assigned_client_id_is_not_taken_to_the_redirect_target() {
    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    let (target_port, target) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_session().await;
        let connect = session.expect_connect().await;
        let _ = seen_tx.send(connect.client_id.to_string());
        session.send_connack_success().await;
        session.hold().await;
    })
    .await;
    let (port, origin) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session
            .send_connack(ConnectAck {
                assigned_client_id: Some("origin-assigned".into()),
                ..ConnectAck::default()
            })
            .await;
        disconnect_with_redirect(
            &mut session,
            DisconnectReason::UseAnotherServer,
            format!("127.0.0.1:{target_port}"),
        )
        .await;
    })
    .await;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url)
        .connect_timeout(Duration::from_secs(1))
        .follow_server_redirects(true);
    let (tx, _rx) = mpsc::channel::<InboundMessage>(4);
    let (client, connection, _phase) =
        connect(options, static_credentials(), NoReconnect, tx, NoopLifecycle).expect("wiring");
    let run = tokio::spawn(connection.run());

    let client_id = timeout(Duration::from_secs(5), seen_rx)
        .await
        .expect("CONNECT to the target in time")
        .expect("target alive");
    assert_eq!(client_id, "", "the origin's assigned id stays with the origin");

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await.expect("run join");
    join_peer(origin).await;
    target.abort();
}

/// A one-off redirect (0x9C) leaves the origin the client's server: the next connection to the
/// origin presents the id it assigned, so the session there is resumed rather than abandoned.
#[tokio::test]
async fn a_temporary_redirect_keeps_the_origins_assigned_id_for_the_way_back() {
    let (target_port, target) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session
            .send_connack(ConnectAck {
                reason_code: ConnectAckReason::ServerUnavailable,
                ..ConnectAck::default()
            })
            .await;
    })
    .await;
    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    let (port, origin) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_session().await;
        session.expect_connect().await;
        session
            .send_connack(ConnectAck {
                assigned_client_id: Some("origin-assigned".into()),
                ..ConnectAck::default()
            })
            .await;
        disconnect_with_redirect(
            &mut session,
            DisconnectReason::UseAnotherServer,
            format!("127.0.0.1:{target_port}"),
        )
        .await;
        let mut back = broker.accept_session().await;
        let connect = back.expect_connect().await;
        let _ = seen_tx.send(connect.client_id.to_string());
        back.send_connack_success().await;
        back.hold().await;
    })
    .await;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url)
        .connect_timeout(Duration::from_secs(1))
        .follow_server_redirects(true);
    let (tx, _rx) = mpsc::channel::<InboundMessage>(4);
    let (client, connection, _phase) =
        connect(options, static_credentials(), Immediately, tx, NoopLifecycle).expect("wiring");
    let run = tokio::spawn(connection.run());

    let client_id = timeout(Duration::from_secs(5), seen_rx)
        .await
        .expect("CONNECT back to the origin in time")
        .expect("origin alive");
    assert_eq!(client_id, "origin-assigned");

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await.expect("run join");
    origin.abort();
    join_peer(target).await;
}

/// `ClientBuilder::connect` waits for the redirect target: the redirecting CONNACK of the
/// first connection is no failed connect when it is followed.
#[tokio::test]
async fn builder_connect_follows_a_connack_redirect() {
    let (target_port, target) = spawn_peer_broker(|broker| async move {
        let session = broker.accept_connected().await;
        session.hold().await;
    })
    .await;
    let (port, origin) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_session().await;
        refuse_with_redirect(
            &mut session,
            ConnectAckReason::UseAnotherServer,
            format!("127.0.0.1:{target_port}"),
        )
        .await;
    })
    .await;

    let client = timeout(
        Duration::from_secs(5),
        ClientBuilder::from_options(options(port, true))
            .discard_inbound()
            .connect(),
    )
    .await
    .expect("in time")
    .expect("the redirect is followed");
    assert!(client.is_connected());

    client.shutdown().await;
    join_peer(origin).await;
    target.abort();
}

/// Without `follow_server_redirects` a redirecting CONNACK is a refusal like any other, and its
/// Server Reference is reported.
#[tokio::test]
async fn connack_redirect_is_reported_when_not_followed() {
    let (port, origin) = spawn_peer_broker(|broker| async move {
        let mut session = broker.accept_session().await;
        refuse_with_redirect(
            &mut session,
            ConnectAckReason::ServerMoved,
            "elsewhere.example.com".into(),
        )
        .await;
    })
    .await;

    let (tx, _rx) = mpsc::channel::<InboundMessage>(4);
    let (_client, connection, _phase) = connect(
        options(port, false),
        static_credentials(),
        NoReconnect,
        tx,
        NoopLifecycle,
    )
    .expect("wiring");
    let outcome = timeout(Duration::from_secs(5), connection.run()).await.expect("run");
    let Err(ConnectionOutcome::Transport(TransportError::ConnectRefused {
        reason,
        server_reference,
        ..
    })) = &outcome
    else {
        panic!("refusal expected, got {outcome:?}");
    };
    assert_eq!(*reason, ConnectAckReason::ServerMoved);
    assert_eq!(server_reference.as_deref(), Some("elsewhere.example.com"));
    join_peer(origin).await;
}

/// DISCONNECT 0x9D (Server moved) points every later connection at the new server; the
/// original broker never sees the client again.
#[tokio::test]
async fn server_moved_is_permanent() {
    let target_sessions = Arc::new(AtomicUsize::new(0));
    let (target_port, target) = spawn_peer_broker({
        let target_sessions = Arc::clone(&target_sessions);
        move |broker| async move {
            for _ in 0..2 {
                let session = broker.accept_connected().await;
                target_sessions.fetch_add(1, Ordering::SeqCst);
                // First session: drop the connection so the client reconnects.
                if target_sessions.load(Ordering::SeqCst) == 1 {
                    drop(session);
                } else {
                    session.hold().await;
                }
            }
        }
    })
    .await;
    let (port, origin) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_connected().await;
        disconnect_with_redirect(
            &mut session,
            DisconnectReason::ServerMoved,
            format!("127.0.0.1:{target_port}"),
        )
        .await;
        assert!(
            !broker.try_accept_within(Duration::from_millis(500)).await,
            "a moved client must not come back"
        );
    })
    .await;

    let (tx, _rx) = mpsc::channel::<InboundMessage>(4);
    let (client, connection, _phase) = connect(
        options(port, true),
        static_credentials(),
        Immediately,
        tx,
        NoopLifecycle,
    )
    .expect("wiring");
    let run = tokio::spawn(connection.run());

    common::wait_until(
        Duration::from_secs(5),
        || target_sessions.load(Ordering::SeqCst) == 2,
        "second session on the new server",
    )
    .await;
    join_peer(origin).await;
    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await.expect("run join");
    target.abort();
}

/// DISCONNECT 0x9C (Use another server) only redirects the next connection; after that the
/// client returns to its configured broker.
#[tokio::test]
async fn use_another_server_is_one_connection_only() {
    let (target_port, target) = spawn_peer_broker(|broker| async move {
        let session = broker.accept_connected().await;
        drop(session);
    })
    .await;
    let returned = Arc::new(AtomicUsize::new(0));
    let (port, origin) = spawn_peer_broker({
        let returned = Arc::clone(&returned);
        move |broker| async move {
            let mut session = broker.accept_connected().await;
            disconnect_with_redirect(
                &mut session,
                DisconnectReason::UseAnotherServer,
                format!("127.0.0.1:{target_port}"),
            )
            .await;
            let mut back = broker.accept_session().await;
            back.expect_connect().await;
            returned.fetch_add(1, Ordering::SeqCst);
            back.send_connack_success().await;
            back.hold().await;
        }
    })
    .await;

    let (tx, _rx) = mpsc::channel::<InboundMessage>(4);
    let (client, connection, _phase) = connect(
        options(port, true),
        static_credentials(),
        Immediately,
        tx,
        NoopLifecycle,
    )
    .expect("wiring");
    let run = tokio::spawn(connection.run());

    common::wait_until(
        Duration::from_secs(5),
        || returned.load(Ordering::SeqCst) == 1,
        "back on the configured broker",
    )
    .await;
    join_peer(target).await;
    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await.expect("run join");
    origin.abort();
}

/// A broker that keeps redirecting (here: to itself) is followed five times in a row, then the
/// reconnect policy decides again (here: stop).
#[tokio::test]
async fn redirects_in_a_row_are_capped() {
    let connects = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let origin = tokio::spawn({
        let connects = Arc::clone(&connects);
        async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept");
                let (read, write) = common::framed_halves(stream);
                let mut session = PeerSession { read, write };
                connects.fetch_add(1, Ordering::SeqCst);
                refuse_with_redirect(
                    &mut session,
                    ConnectAckReason::UseAnotherServer,
                    format!("127.0.0.1:{port}"),
                )
                .await;
            }
        }
    });

    let (tx, _rx) = mpsc::channel::<InboundMessage>(4);
    let (_client, connection, _phase) = connect(
        options(port, true),
        static_credentials(),
        NoReconnect,
        tx,
        NoopLifecycle,
    )
    .expect("wiring");
    let outcome = timeout(Duration::from_secs(5), connection.run()).await.expect("run");
    assert!(
        matches!(
            outcome,
            Err(ConnectionOutcome::Transport(TransportError::ConnectRefused {
                reason: ConnectAckReason::UseAnotherServer,
                ..
            }))
        ),
        "{outcome:?}"
    );
    assert_eq!(connects.load(Ordering::SeqCst), 6, "first attempt plus five redirects");
    origin.abort();
}

/// A subscription made on the server a temporary redirect led to is unknown to the session that
/// waits on the origin: coming back to that one, the client asks for it there.
#[tokio::test]
async fn a_subscription_made_on_the_redirect_target_is_restored_on_the_origin() {
    let (target_port, target) = spawn_peer_broker(|broker| async move {
        let mut session = broker.accept_connected().await;
        for expected in ["old", "new"] {
            let subscribe = session.next_subscribe().await.expect("SUBSCRIBE");
            assert_eq!(subscribe.topic_filters[0].0, expected);
            session.grant_qos1(&subscribe).await;
        }
        // The client has the answer once it asks to go on.
        session.read.next().await;
    })
    .await;
    let (asked_tx, asked) = tokio::sync::oneshot::channel();
    let (port, origin) = spawn_peer_broker(move |broker| async move {
        let mut session = broker.accept_connected().await;
        let subscribe = session.next_subscribe().await.expect("SUBSCRIBE old");
        session.grant_qos1(&subscribe).await;
        disconnect_with_redirect(
            &mut session,
            DisconnectReason::UseAnotherServer,
            format!("127.0.0.1:{target_port}"),
        )
        .await;
        let mut back = broker.accept_session().await;
        back.expect_connect().await;
        back.send_connack(ConnectAck {
            session_present: true,
            ..ConnectAck::default()
        })
        .await;
        let mut filters = Vec::new();
        while filters.len() < 2 {
            let subscribe = back.next_subscribe().await.expect("SUBSCRIBE on the way back");
            filters.extend(subscribe.topic_filters.iter().map(|(filter, _)| filter.to_string()));
            back.grant_qos1(&subscribe).await;
        }
        let _ = asked_tx.send(filters);
        back.hold().await;
    })
    .await;

    let (tx, _rx) = mpsc::channel::<InboundMessage>(4);
    let options = options(port, true).clean_start(false).session_expiry_interval(3600);
    let mut client = common::TestClient::connected(options, static_credentials(), Immediately, tx).await;
    client.client.subscribe([("old", QoS::AtLeastOnce)]).await.expect("old");
    wait_for_phase(&mut client.phase, Duration::from_secs(5), |phase| {
        matches!(phase, SessionPhase::Connected { generation: 2, .. })
    })
    .await;
    client.client.subscribe([("new", QoS::AtLeastOnce)]).await.expect("new");
    client.client.publish("t", "granted").await.expect("publish");

    let mut filters = timeout(Duration::from_secs(5), asked)
        .await
        .expect("asked for on the origin again")
        .expect("origin");
    filters.sort();
    assert_eq!(filters, ["new", "old"]);
    join_peer(target).await;
    client.shutdown().await;
    origin.abort();
}
