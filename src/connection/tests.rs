use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::time::timeout;

use super::test_support::*;
use super::*;
use crate::Publish;
use crate::client::connect;
use crate::codec::{DecodedFrame, InboundMessage, Packet};
use crate::error::{AuthError, ProtocolError};
use crate::options::ConnectOptions;
use crate::util::BrokerUrl;

/// [MQTT-4.13.2-1] DISCONNECT reason codes ≥0x80 classify as session/network termination.
#[test]
fn map_broker_disconnect_classifies_error_reason_codes() {
    use crate::codec::{Disconnect, DisconnectReason};

    let disconnect = |reason_code| Disconnect {
        reason_code,
        reason_string: Some("rolling update".into()),
        ..Disconnect::default()
    };
    assert!(matches!(
        map_broker_disconnect_outcome(&disconnect(DisconnectReason::NotAuthorized)),
        ConnectionOutcome::Auth(AuthError::NotAuthorized)
    ));
    assert!(matches!(
        map_broker_disconnect_outcome(&disconnect(DisconnectReason::ProtocolError)),
        ConnectionOutcome::Protocol(_)
    ));
    let taken_over = map_broker_disconnect_outcome(&disconnect(DisconnectReason::SessionTakenOver));
    assert_eq!(
        taken_over,
        ConnectionOutcome::Transport(TransportError::BrokerDisconnect {
            reason: DisconnectReason::SessionTakenOver,
            reason_string: Some("rolling update".into()),
            server_reference: None,
        })
    );
    assert_eq!(
        taken_over.to_string(),
        "broker DISCONNECT: SessionTakenOver (rolling update)"
    );
}

/// Broker text reaches error messages with its control characters escaped: a Reason String
/// cannot forge log lines or drive a terminal (§5.4.9).
#[test]
fn broker_text_in_errors_is_escaped() {
    use crate::codec::{Disconnect, DisconnectReason};

    let disconnect = Disconnect {
        reason_code: DisconnectReason::ServerShuttingDown,
        reason_string: Some("bye\nlevel=ERROR forged \u{1b}[2J".into()),
        ..Disconnect::default()
    };
    let shown = map_broker_disconnect_outcome(&disconnect).to_string();
    assert!(!shown.contains('\n') && !shown.contains('\u{1b}'), "{shown:?}");
    assert!(shown.contains("bye\\nlevel=ERROR"), "{shown:?}");
}

/// Every DISCONNECT Reason Code maps to the outcome of its kind; the authentication failures
/// (0x87, 0x8C) as in a CONNACK.
#[test]
fn every_disconnect_reason_maps_by_kind() {
    use crate::codec::{Disconnect, DisconnectReason};

    for code in 0x80..=u8::MAX {
        let Ok(reason) = DisconnectReason::try_from(code) else {
            continue;
        };
        let outcome = map_broker_disconnect_outcome(&Disconnect::new(reason));
        match code {
            0x87 => assert_eq!(outcome, ConnectionOutcome::Auth(AuthError::NotAuthorized)),
            0x8C => assert_eq!(outcome, ConnectionOutcome::Auth(AuthError::BadAuthenticationMethod)),
            0x81 | 0x82 | 0x94 | 0x95 => assert!(matches!(outcome, ConnectionOutcome::Protocol(_)), "{code:#x}"),
            _ => assert_eq!(
                outcome,
                ConnectionOutcome::Transport(TransportError::BrokerDisconnect {
                    reason,
                    reason_string: None,
                    server_reference: None,
                }),
                "{code:#x}"
            ),
        }
    }
}

#[tokio::test]
async fn run_returns_observable_result_on_shutdown() {
    let (client, connection, mut phase) = test_connect().await;
    let run = tokio::spawn(connection.run());
    // Wait until the session is active so Shutdown reaches the write task (DISCONNECT path).
    await_connected(&mut phase).await;
    client.shutdown().await;
    let result = run.await.expect("join run task");
    assert!(result.is_ok(), "shutdown of an active session: {result:?}");
}

/// Waits a minute before every reconnect, so a test can shut down during the backoff.
struct SlowReconnect;

impl ReconnectPolicy for SlowReconnect {
    fn delay_after(&self, _outcome: &ConnectionOutcome, _ctx: &crate::ReconnectContext) -> Option<Duration> {
        Some(Duration::from_secs(60))
    }
}

/// Commands queued while the client waits to reconnect are answered when the driver stops,
/// not dropped: a publish with `ConnectionLost`, a subscribe with `ShuttingDown`. Dropping them
/// would read as `ClientError::Stopped`, a driver that is gone.
#[tokio::test]
async fn commands_queued_in_the_backoff_fail_when_shutdown_stops_the_driver() {
    let refused = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = refused.local_addr().expect("addr").port();
    drop(refused);
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, mut phase) = connect(
        ConnectOptions::new(url),
        static_test_credentials(),
        SlowReconnect,
        tx,
        NoopLifecycle,
    )
    .expect("connect wiring");
    let run = tokio::spawn(connection.run());
    // The dial was refused: the driver waits out its backoff.
    timeout(
        Duration::from_secs(5),
        phase.wait_for(|p| matches!(p, SessionPhase::Disconnected(_))),
    )
    .await
    .expect("dial refused")
    .expect("watch");

    let publish = client
        .try_start_publish(Publish::new("t/queued", "x").qos(crate::QoS::AtLeastOnce))
        .expect("queued");
    // Polled once, the subscribe is in the command channel and waits for an answer.
    let mut subscribe = std::pin::pin!(client.subscribe([("t/queued", crate::QoS::AtLeastOnce)]));
    assert!(futures_util::poll!(subscribe.as_mut()).is_pending());
    client.shutdown().await;

    let result = timeout(Duration::from_secs(5), run)
        .await
        .expect("stops")
        .expect("join");
    assert!(result.is_ok(), "{result:?}");
    let publish = timeout(Duration::from_secs(1), publish.wait()).await.expect("answered");
    assert!(
        matches!(
            publish,
            Err(crate::PublishError {
                error: ClientError::ConnectionLost,
                ..
            })
        ),
        "{publish:?}"
    );
    let subscribe = timeout(Duration::from_secs(1), subscribe).await.expect("answered");
    assert!(matches!(subscribe, Err(ClientError::ShuttingDown)), "{subscribe:?}");
}

/// `shutdown()`, or dropping the last client handle, ends `run()` with `Ok(())` in every phase,
/// not only with a session up: before the first dial, while the broker has not answered
/// CONNECT, and while waiting to reconnect.
#[rstest::rstest]
#[case::shutdown(false)]
#[case::last_handle_dropped(true)]
#[tokio::test]
async fn run_returns_ok_after_shutdown_in_every_phase(#[case] drop_client: bool) {
    async fn run_until_shutdown(
        port: u16,
        before_shutdown: impl AsyncFnOnce(&mut watch::Receiver<SessionPhase>),
        early: bool,
        drop_client: bool,
    ) -> SessionPhase {
        let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
        let (tx, _rx) = flume::bounded::<InboundMessage>(4);
        let (client, connection, mut phase) = connect(
            ConnectOptions::new(url),
            static_test_credentials(),
            SlowReconnect,
            tx,
            NoopLifecycle,
        )
        .expect("connect wiring");
        let stop = |client: crate::MqttClient| async move {
            if drop_client {
                drop(client);
            } else {
                client.shutdown().await;
            }
        };
        let mut client = Some(client);
        if early {
            stop(client.take().expect("client")).await;
        }
        let run = tokio::spawn(connection.run());
        timeout(Duration::from_secs(5), before_shutdown(&mut phase))
            .await
            .expect("phase reached");
        if let Some(client) = client {
            stop(client).await;
        }
        let result = timeout(Duration::from_secs(5), run)
            .await
            .expect("driver stops")
            .expect("join");
        assert!(result.is_ok(), "{result:?}");
        phase.borrow().clone()
    }

    // Before the first dial.
    run_until_shutdown(1, async |_| {}, true, drop_client).await;

    // CONNECT sent, CONNACK never comes.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = silent.local_addr().expect("addr").port();
    let (connect_seen_tx, connect_seen) = tokio::sync::oneshot::channel();
    let held = tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        let (mut stream, _) = silent.accept().await.expect("accept");
        let _ = stream.read(&mut [0; 64]).await;
        let _ = connect_seen_tx.send(());
        std::future::pending::<()>().await;
    });
    let phase = run_until_shutdown(
        port,
        async move |_| {
            let _ = connect_seen.await;
        },
        false,
        drop_client,
    )
    .await;
    let expected = if drop_client {
        ShutdownError::ClientDropped
    } else {
        ShutdownError::Cancelled
    };
    assert_eq!(phase, SessionPhase::Disconnected(ConnectionOutcome::Shutdown(expected)));
    held.abort();

    // Refused dial, then the one-minute backoff.
    let refused = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = refused.local_addr().expect("addr").port();
    drop(refused);
    run_until_shutdown(
        port,
        async |phase| {
            let _ = phase.wait_for(|p| matches!(p, SessionPhase::Disconnected(_))).await;
        },
        false,
        drop_client,
    )
    .await;
}

/// Only a redirect that ends a long session starts a new streak: a redirecting CONNACK still
/// counts towards the cap, however long the session before it ran.
#[tokio::test]
async fn a_redirect_while_connecting_does_not_end_the_streak() {
    let url = BrokerUrl::parse("mqtt://127.0.0.1:1883").expect("valid url");
    let options = ConnectOptions::new(url).follow_server_redirects(true);
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (_client, mut connection, _phase) =
        connect(options, static_test_credentials(), NoReconnect, tx, NoopLifecycle).expect("connect wiring");
    connection.redirects_in_row = redirect::MAX_REDIRECTS_IN_ROW;
    connection.session_up_since = Instant::now().checked_sub(redirect::STREAK_RESET_AFTER * 2);

    let refused = ConnectionOutcome::Protocol(ProtocolError::Violation("CONNACK rejected: UseAnotherServer".into()));
    let redirect = redirect::ServerRedirect {
        reference: "other.example".into(),
        permanent: false,
    };
    let disposition = connection
        .finish_session_or_redirect(refused, false, Some(redirect))
        .await;
    assert!(
        matches!(disposition, SessionDisposition::Stop(Err(_))),
        "the sixth redirect in a row is not followed"
    );
    assert!(connection.redirect_once.is_none());
}

/// Records what the driver hands the policy and asks for an immediate retry.
struct RecordingPolicy {
    calls: std::sync::Mutex<Vec<crate::ReconnectContext>>,
}

/// How long a session must last to end the streak in the [`RecordingPolicy`] tests.
const STABLE: Duration = Duration::from_secs(60);

impl ReconnectPolicy for RecordingPolicy {
    fn delay_after(&self, _outcome: &ConnectionOutcome, ctx: &crate::ReconnectContext) -> Option<Duration> {
        self.calls.lock().expect("calls").push(*ctx);
        Some(Duration::ZERO)
    }

    fn stable_after(&self) -> Duration {
        STABLE
    }
}

impl RecordingPolicy {
    /// The attempt numbers so far, and whether each ended a session that got ready.
    fn attempts(&self) -> Vec<(u32, bool)> {
        let calls = self.calls.lock().expect("calls");
        calls
            .iter()
            .map(|ctx| (ctx.attempt, ctx.session_lasted.is_some()))
            .collect()
    }
}

/// A driver that never dials: the tests below end sessions by hand.
fn recording_driver(
    options: ConnectOptions,
) -> (
    Arc<RecordingPolicy>,
    crate::MqttClient,
    Connection<flume::Sender<InboundMessage>>,
) {
    let policy = Arc::new(RecordingPolicy {
        calls: std::sync::Mutex::new(Vec::new()),
    });
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, _phase) = connect(
        options,
        static_test_credentials(),
        Arc::clone(&policy),
        tx,
        NoopLifecycle,
    )
    .expect("connect wiring");
    (policy, client, connection)
}

fn local_options() -> ConnectOptions {
    ConnectOptions::new(BrokerUrl::parse("mqtt://127.0.0.1:1883").expect("valid url"))
}

fn transport_loss() -> ConnectionOutcome {
    ConnectionOutcome::Transport(TransportError::Connection("reset".into()))
}

impl Connection<flume::Sender<InboundMessage>> {
    /// Ends a session that came up `lasted` ago.
    async fn end_session_after(&mut self, lasted: Duration, outcome: ConnectionOutcome) -> SessionDisposition {
        self.session_up_since = Instant::now().checked_sub(lasted);
        self.finish_session_or_redirect(outcome, true, None).await
    }
}

/// The driver counts attempts in a row: failed dials, a session the broker drops at once and
/// one whose subscription restore failed all add one; a session that lasted `stable_after`
/// starts the count again.
#[tokio::test]
async fn reconnect_attempts_count_until_a_session_lasts() {
    let (policy, _client, mut connection) = recording_driver(local_options());
    for _ in 0..2 {
        connection.finish_session(transport_loss()).await;
    }
    connection
        .end_session_after(Duration::from_secs(1), transport_loss())
        .await;
    // CONNACK came, the restore failed: not a ready session (the driver's own path for it).
    connection.session_up_since = Some(Instant::now());
    connection
        .finish_session_or_redirect(transport_loss(), false, None)
        .await;
    connection.end_session_after(STABLE, transport_loss()).await;
    connection.finish_session(transport_loss()).await;
    assert_eq!(
        policy.attempts(),
        [(1, false), (2, false), (3, true), (4, false), (1, true), (2, false)]
    );
}

/// A broker that ends every long session with 0x87 (an expired token) leaves each reconnect
/// the first of its streak, however often it happens: the auth outcome does not pile up.
#[tokio::test]
async fn a_token_expiring_after_every_long_session_never_escalates() {
    let (policy, _client, mut connection) = recording_driver(local_options());
    for _ in 0..12 {
        let expired = map_broker_disconnect_outcome(&Disconnect {
            reason_code: DisconnectReason::NotAuthorized,
            ..Disconnect::default()
        });
        assert!(matches!(expired, ConnectionOutcome::Auth(_)));
        connection.end_session_after(STABLE * 2, expired).await;
    }
    assert_eq!(policy.attempts(), vec![(1, true); 12]);
}

/// A long session ended by a redirect the client follows ends the streak too, though the
/// policy is not asked about the redirect itself.
#[tokio::test]
async fn a_long_session_ended_by_a_followed_redirect_ends_the_streak() {
    let (policy, _client, mut connection) = recording_driver(local_options().follow_server_redirects(true));
    for _ in 0..3 {
        connection.finish_session(transport_loss()).await;
    }
    connection.session_up_since = Instant::now().checked_sub(STABLE);
    let moved = redirect::ServerRedirect {
        reference: "other.example".into(),
        permanent: false,
    };
    let disposition = connection
        .finish_session_or_redirect(transport_loss(), true, Some(moved))
        .await;
    assert!(matches!(disposition, SessionDisposition::Retry));
    connection.finish_session(transport_loss()).await;
    assert_eq!(policy.attempts(), [(1, false), (2, false), (3, false), (1, false)]);
}

#[tokio::test]
async fn read_task_exit_cancels_write_and_joins() {
    let (_client, connection, mut phase) = test_connect().await;
    let read_exit = connection.read_stub_exit_sender();
    let run = tokio::spawn(connection.run());
    // Wait until CONNACK session is active so the read task is running.
    await_connected(&mut phase).await;
    read_exit.send(()).await.expect("signal read exit");
    let result = run.await.expect("join run task");
    assert!(matches!(result, Err(ConnectionOutcome::Fatal(FatalError::Internal(_)))));
}

#[tokio::test]
async fn write_task_exit_cancels_read_and_joins() {
    let (_client, connection, mut phase) = test_connect().await;
    let write_exit = connection.write_stub_exit_sender();
    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    write_exit.send(()).await.expect("signal write exit");
    let result = run.await.expect("join run task");
    assert!(matches!(result, Err(ConnectionOutcome::Fatal(FatalError::Internal(_)))));
}

/// Read and Write are separate tasks; Write can progress on the control path while Read
/// blocks on a full handoff. Uses the same bounded flume sender injected into [`connect`]
/// (Connection's real handoff) and Connection's control channel — not a standalone demo
/// queue. While Read is parked on `send_async` to a full handoff, Write/control must still
/// accept work (`PingReq`).
#[tokio::test]
async fn write_can_progress_while_handoff_stalls() {
    use crate::codec::{InboundMessage, QoS};
    use crate::connection::ControlMessage;
    use bytes::Bytes;
    use bytestring::ByteString;

    fn sample_publish(topic: &'static str, payload: &'static [u8]) -> InboundMessage {
        InboundMessage {
            topic: ByteString::from_static(topic),
            payload: Bytes::from_static(payload),
            properties: Default::default(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            subscription_ids: Vec::new(),
        }
    }

    // Connection-bound handoff: capacity 1 so one fill saturates it.
    let port = spawn_mock_broker().await;
    let (handoff_tx, _handoff_rx) = flume::bounded::<InboundMessage>(1);
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).receive_maximum(NonZeroU16::new(8).expect("nz"));
    let (client, connection, _phase) = connect(
        options,
        static_test_credentials(),
        NoReconnect,
        handoff_tx.clone(),
        NoopLifecycle,
    )
    .expect("connect wiring");

    handoff_tx
        .send_async(sample_publish("fill", b"1"))
        .await
        .expect("fill Connection handoff to capacity");

    // Simulated Read stall: blocked push on the **same** injectable handoff.
    let stall_tx = handoff_tx.clone();
    let stall = tokio::spawn(async move { stall_tx.send_async(sample_publish("stall", b"2")).await });

    tokio::task::yield_now().await;
    assert!(
        !stall.is_finished(),
        "handoff push must still be waiting (simulates Read blocked on Connection handoff, §3.2)"
    );

    // Observable Write/control path on **this** Connection — must accept while handoff is full.
    let control_tx = connection.control_sender();
    control_tx
        .try_send(ControlMessage::PingReq)
        .expect("Connection control path must accept PingReq while its handoff is stalled (§3.2)");

    let run = tokio::spawn(connection.run());
    client.shutdown().await;
    let _ = run.await.expect("join run");

    assert!(
        !stall.is_finished(),
        "handoff stall must still be blocked (consumer never drained)"
    );
    stall.abort();
}

/// MQTT §3.2: keep-alive must send PINGREQ during a full-handoff stall; stall must not
/// cause keepalive-death or a spurious reconnect (self-induced Read stall ≠ PINGRESP timeout).
/// The mock broker drops a connection that is idle past the Keep Alive window, so surviving it
/// proves the idle client sends PINGREQ ([MQTT-3.1.2-20]).
#[tokio::test]
async fn keep_alive_survives_handoff_stall_without_spurious_reconnect() {
    use crate::codec::{InboundMessage, QoS};
    use bytes::Bytes;
    use bytestring::ByteString;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let keep_alive = Duration::from_secs(1);
    // Broker closes if no PINGREQ within this idle window (stricter than Mosquitto for TDD).
    let idle = Duration::from_millis(1500);
    let ping_count = Arc::new(AtomicUsize::new(0));
    let port = spawn_mock_broker_keepalive_enforcer(idle, true, true, false, Arc::clone(&ping_count)).await;

    let (handoff_tx, handoff_rx) = flume::bounded::<InboundMessage>(1);
    // Pre-fill so the inbound stall PUBLISH parks Read on handoff push.
    handoff_tx
        .send_async(InboundMessage {
            topic: ByteString::from_static("fill"),
            payload: Bytes::from_static(b"1"),
            properties: Default::default(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            subscription_ids: Vec::new(),
        })
        .await
        .expect("pre-fill handoff");

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url)
        .keep_alive(u16::try_from(keep_alive.as_secs()).expect("fits"))
        .receive_maximum(NonZeroU16::new(8).expect("nz"));
    // NoReconnect: a keepalive-death must surface as Disconnected, not be masked by retry.
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        NoReconnect,
        handoff_tx,
        NoopLifecycle,
    )
    .expect("connect wiring");

    let run = tokio::spawn(connection.run());

    await_connected(&mut phase).await;
    let gen_before = match &*phase.borrow() {
        SessionPhase::Connected { generation, .. } => *generation,
        other => panic!("expected Connected, got {other:?}"),
    };

    // Allow the stall PUBLISH to park Read, then wait past one keep-alive interval.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let liveness_window = keep_alive + Duration::from_millis(500);
    match timeout(
        liveness_window,
        phase.wait_for(|p| match p {
            SessionPhase::Disconnected(_) => true,
            SessionPhase::Connected { generation, .. } => *generation != gen_before,
            SessionPhase::NeverConnected => false,
        }),
    )
    .await
    {
        Err(_) => {
            // No lifecycle transition during the window — good if PINGs were also observed.
        }
        Ok(Ok(guard)) => match &*guard {
            SessionPhase::Disconnected(outcome) => {
                panic!(
                    "handoff stall must not cause keepalive-death; got Disconnected({outcome:?}) — \
                     driver must schedule PINGREQ while Read is stalled (§3.2)"
                );
            }
            SessionPhase::Connected { generation, .. } => {
                panic!(
                    "handoff stall must not cause spurious reconnect (Connected gen={generation}, was {gen_before})"
                );
            }
            other => panic!("unexpected phase change under stall: {other:?}"),
        },
        Ok(Err(_)) => panic!("phase watch closed while connection should stay alive under stall"),
    }

    assert!(
        ping_count.load(Ordering::SeqCst) >= 1,
        "driver must auto-send PINGREQ during a full-handoff stall (got {} PINGREQs); \
         manual PingReq injection does not satisfy this invariant",
        ping_count.load(Ordering::SeqCst)
    );

    // Handoff still held the pre-fill (consumer never drained during the window).
    assert!(
        handoff_rx.is_full(),
        "handoff must remain full for the duration of the stall window"
    );

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// MQTT §3.1.2.10 SHOULD: no PINGRESP within ~keep_alive after PINGREQ → transport disconnect.
#[tokio::test]
async fn missing_pingresp_disconnects_after_keep_alive() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let keep_alive = Duration::from_secs(1);
    // Broker stays up (long idle) but never answers PINGREQ.
    let idle = Duration::from_secs(30);
    let ping_count = Arc::new(AtomicUsize::new(0));
    let port = spawn_mock_broker_keepalive_enforcer(idle, false, false, false, Arc::clone(&ping_count)).await;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url)
        .keep_alive(u16::try_from(keep_alive.as_secs()).expect("fits"))
        .receive_maximum(NonZeroU16::new(8).expect("nz"));
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        NoReconnect,
        flume::bounded(4).0,
        NoopLifecycle,
    )
    .expect("connect wiring");

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;

    // First ping at ~KA; watchdog fires on the next tick (~2× KA from connect).
    let disconnected = timeout(
        keep_alive.mul_f32(3.5),
        phase.wait_for(|p| matches!(p, SessionPhase::Disconnected(_))),
    )
    .await
    .expect("PINGRESP watchdog must disconnect")
    .expect("phase watch");

    match &*disconnected {
        SessionPhase::Disconnected(ConnectionOutcome::Transport(TransportError::Unresponsive {
            awaited: crate::Awaited::PingResp,
            ..
        })) => {}
        other => panic!("expected Transport PINGRESP timeout, got {other:?}"),
    }
    assert!(
        ping_count.load(Ordering::SeqCst) >= 1,
        "client must have sent at least one PINGREQ before timing out"
    );

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// Inbound PUBLISH without PINGRESP must clear the keepalive watchdog.
#[tokio::test]
async fn inbound_publish_clears_keepalive_watchdog_without_pingresp() {
    use crate::codec::InboundMessage;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let keep_alive = Duration::from_secs(1);
    let idle = Duration::from_secs(30);
    let ping_count = Arc::new(AtomicUsize::new(0));
    let port = spawn_mock_broker_keepalive_enforcer(idle, false, false, true, Arc::clone(&ping_count)).await;

    let (handoff_tx, handoff_rx) = flume::bounded::<InboundMessage>(8);
    let drain = tokio::spawn(async move { while handoff_rx.recv_async().await.is_ok() {} });

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url)
        .keep_alive(u16::try_from(keep_alive.as_secs()).expect("fits"))
        .receive_maximum(NonZeroU16::new(8).expect("nz"));
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        NoReconnect,
        handoff_tx,
        NoopLifecycle,
    )
    .expect("connect wiring");

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    let gen_before = match &*phase.borrow() {
        SessionPhase::Connected { generation, .. } => *generation,
        other => panic!("expected Connected, got {other:?}"),
    };

    // Past first PINGREQ + watchdog tick (~2× KA). Must stay up thanks to PUBLISH liveness.
    match timeout(
        keep_alive.mul_f32(3.5),
        phase.wait_for(|p| match p {
            SessionPhase::Disconnected(_) => true,
            SessionPhase::Connected { generation, .. } => *generation != gen_before,
            SessionPhase::NeverConnected => false,
        }),
    )
    .await
    {
        Err(_) => {}
        Ok(Ok(guard)) => panic!("expected session to stay Connected; got {:?}", *guard),
        Ok(Err(_)) => panic!("phase watch closed while connection should stay alive"),
    }

    assert!(
        ping_count.load(Ordering::SeqCst) >= 1,
        "client must have sent PINGREQ (got {})",
        ping_count.load(Ordering::SeqCst)
    );
    assert!(
        matches!(
            &*phase.borrow(),
            SessionPhase::Connected { generation, .. } if *generation == gen_before
        ),
        "must still be Connected gen={gen_before}"
    );

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
    drain.abort();
}

/// [MQTT-3.1.2-21] / [MQTT-3.2.2-21] Server Keep Alive from CONNACK drives PINGREQ cadence;
/// an otherwise idle client sends PINGREQ within the Keep Alive interval ([MQTT-3.1.2-20]).
#[tokio::test]
async fn server_keep_alive_from_connack_drives_pingreq_interval() {
    use crate::codec::ConnectAck;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Client keep_alive is 60s — without Server KA override, no PINGREQ within a few seconds.
    let client_keep_alive = Duration::from_secs(60);
    let idle = Duration::from_millis(1500);
    let ping_count = Arc::new(AtomicUsize::new(0));
    let pings = Arc::clone(&ping_count);

    let port = spawn_broker_once(move |mut framed_read, mut framed_write| async move {
        let ack = ConnectAck {
            server_keep_alive: Some(1),
            ..ConnectAck::default()
        };
        if !accept_connect_send_connack_with(&mut framed_read, &mut framed_write, ack).await {
            return;
        }
        loop {
            match timeout(idle, framed_read.next()).await {
                Ok(Some(Ok((DecodedFrame::Control(Packet::PingRequest), _)))) => {
                    pings.fetch_add(1, Ordering::SeqCst);
                    if framed_write.send(Packet::PingResponse).await.is_err() {
                        return;
                    }
                }
                Ok(Some(Ok(_))) => {}
                Ok(Some(Err(_))) | Ok(None) | Err(_) => return,
            }
        }
    })
    .await;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url)
        .keep_alive(u16::try_from(client_keep_alive.as_secs()).expect("fits"))
        .receive_maximum(NonZeroU16::new(8).expect("nz"));
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        NoReconnect,
        flume::bounded(4).0,
        NoopLifecycle,
    )
    .expect("connect wiring");

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    let gen_before = match &*phase.borrow() {
        SessionPhase::Connected { generation, .. } => *generation,
        other => panic!("expected Connected, got {other:?}"),
    };

    // Server KA=1s → expect ≥1 PINGREQ within ~2–3s; connection must stay up.
    match timeout(
        Duration::from_secs(3),
        phase.wait_for(|p| match p {
            SessionPhase::Disconnected(_) => true,
            SessionPhase::Connected { generation, .. } => *generation != gen_before,
            SessionPhase::NeverConnected => false,
        }),
    )
    .await
    {
        Err(_) => {}
        Ok(Ok(guard)) => panic!("expected session to stay Connected; got {:?}", *guard),
        Ok(Err(_)) => panic!("phase watch closed while connection should stay alive"),
    }

    assert!(
        ping_count.load(Ordering::SeqCst) >= 1,
        "Server Keep Alive=1s must drive PINGREQ despite client keep_alive=60s (got {})",
        ping_count.load(Ordering::SeqCst)
    );
    assert!(
        matches!(
            &*phase.borrow(),
            SessionPhase::Connected { generation, .. } if *generation == gen_before
        ),
        "must still be Connected gen={gen_before}"
    );

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// An inbound Topic Alias when we advertised a Topic Alias Maximum of 0 (§3.3.2.3.4) ends the
/// session with a Protocol Error locally, and the broker is told with DISCONNECT 0x94.
#[tokio::test]
async fn inbound_topic_alias_on_read_path_disconnects() {
    let (port, wire_reason) = spawn_mock_broker_with_inbound_topic_alias().await;
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).receive_maximum(NonZeroU16::new(8).expect("nz"));
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (_client, connection, mut phase) =
        connect(options, static_test_credentials(), NoReconnect, tx, NoopLifecycle).expect("connect wiring");

    let run = tokio::spawn(connection.run());

    // Session can disconnect immediately after CONNACK+bad PUBLISH; watch may skip Connected.
    let disconnected = await_disconnected(&mut phase).await;
    match disconnected {
        SessionPhase::Disconnected(ConnectionOutcome::Protocol(ProtocolError::TopicAliasNotSupported)) => {}
        other => panic!("expected Protocol(TopicAliasNotSupported), got {other:?}"),
    }

    let result = run.await.expect("join run task");
    assert!(matches!(
        result,
        Err(ConnectionOutcome::Protocol(ProtocolError::TopicAliasNotSupported))
    ));
    let reason = timeout(Duration::from_secs(5), wire_reason.recv_async())
        .await
        .expect("broker result timeout")
        .expect("broker result");
    assert_eq!(reason, Some(DisconnectReason::TopicAliasInvalid));
}

// --- inbound enqueue-before-ack / flow-control contracts ---

/// Inbound QoS 1 must not PUBACK before flume handoff accepts the message. The PUBACK carries
/// the Packet Identifier of the incoming PUBLISH ([MQTT-2.2.1-5], [MQTT-4.3.2-4]); a QoS 1
/// PUBLISH is answered with a PUBACK ([MQTT-3.3.4-1]).
#[tokio::test]
async fn inbound_qos1_does_not_puback_before_handoff_accept() {
    use std::sync::Arc;
    use tokio::time::timeout;

    let puback_ids = Arc::new(tokio::sync::Mutex::new(Vec::<NonZeroU16>::new()));
    let pubacks = Arc::clone(&puback_ids);
    let port = spawn_broker_once(move |mut framed_read, mut framed_write| async move {
        if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
            return;
        }
        send_inbound_qos1_publish(
            &mut framed_write,
            "in/handoff",
            b"blocked",
            NonZeroU16::new(7).expect("nz"),
            crate::codec::PublishProperties::default(),
        )
        .await;
        loop {
            match framed_read.next().await {
                Some(Ok((DecodedFrame::Control(Packet::PublishAck(ack)), _))) => {
                    pubacks.lock().await.push(ack.packet_id);
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            }
        }
    })
    .await;

    // Capacity 0: rendezvous — no message is accepted until a receiver appears.
    let (handoff_tx, handoff_rx) = flume::bounded::<InboundMessage>(0);
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).receive_maximum(NonZeroU16::new(2).expect("nz"));
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        NoReconnect,
        handoff_tx,
        NoopLifecycle,
    )
    .expect("connect");

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;

    // Accepted/unacked invariant before handoff accept: nothing in handoff, no PUBACK on wire.
    // Do not call try_recv here — with capacity 0 that would complete the rendezvous.
    tokio::time::sleep(QUIET).await;
    assert!(
        handoff_rx.is_empty(),
        "handoff must not show an accepted message while send_async is still blocked (capacity 0)"
    );
    assert!(
        puback_ids.lock().await.is_empty(),
        "must not PUBACK before flume accept (regression against auto-ack-on-read); unacked until accept"
    );

    // After the consumer accepts, PUBACK must carry the inbound packet id (enqueue-before-ack).
    let received = timeout(Duration::from_secs(2), handoff_rx.recv_async())
        .await
        .expect("handoff receive timed out")
        .expect("handoff closed");
    assert_eq!(&*received.payload, b"blocked");

    let acked_id = timeout(Duration::from_secs(2), async {
        loop {
            if let Some(id) = puback_ids.lock().await.first().copied() {
                break id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("PUBACK must be sent only after successful handoff accept");

    assert_eq!(
        acked_id,
        NonZeroU16::new(7).expect("nz"),
        "PUBACK packet id must match the accepted inbound QoS1 publish"
    );
    assert_eq!(
        puback_ids.lock().await.len(),
        1,
        "exactly one PUBACK after handoff accept"
    );

    client.shutdown().await;
    let _ = run.await;
}

/// [MQTT-4.3.2-5] After PUBACK, the same Packet Identifier may identify a new Application Message.
/// Each PUBACK repeats the Packet Identifier of its PUBLISH ([MQTT-2.2.1-5], [MQTT-4.3.2-4]).
#[tokio::test]
async fn inbound_qos1_same_packet_id_after_puback_is_new_message() {
    use crate::codec::InboundMessage;
    use std::sync::Arc;
    use tokio::time::timeout;

    let puback_ids = Arc::new(tokio::sync::Mutex::new(Vec::<NonZeroU16>::new()));
    let pubacks = Arc::clone(&puback_ids);
    let (second_tx, mut second_rx) = mpsc::channel::<()>(1);
    let port = spawn_broker_once(move |mut framed_read, mut framed_write| async move {
        if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
            return;
        }
        send_inbound_qos1_publish(
            &mut framed_write,
            "in/reuse",
            b"first",
            NonZeroU16::new(7).expect("nz"),
            crate::codec::PublishProperties::default(),
        )
        .await;
        // Wait for first PUBACK before reusing packet id 7.
        loop {
            match framed_read.next().await {
                Some(Ok((DecodedFrame::Control(Packet::PublishAck(ack)), _))) => {
                    pubacks.lock().await.push(ack.packet_id);
                    if ack.packet_id == NonZeroU16::new(7).expect("nz") {
                        break;
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return,
            }
        }
        send_inbound_qos1_publish(
            &mut framed_write,
            "in/reuse",
            b"second",
            NonZeroU16::new(7).expect("nz"),
            crate::codec::PublishProperties::default(),
        )
        .await;
        let _ = second_tx.send(()).await;
        loop {
            match framed_read.next().await {
                Some(Ok((DecodedFrame::Control(Packet::PublishAck(ack)), _))) => {
                    pubacks.lock().await.push(ack.packet_id);
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            }
        }
    })
    .await;

    let (handoff_tx, handoff_rx) = flume::bounded::<InboundMessage>(4);
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).receive_maximum(NonZeroU16::new(2).expect("nz"));
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        NoReconnect,
        handoff_tx,
        NoopLifecycle,
    )
    .expect("connect");

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;

    let first = timeout(Duration::from_secs(2), handoff_rx.recv_async())
        .await
        .expect("first handoff timed out")
        .expect("handoff closed");
    assert_eq!(&*first.payload, b"first");

    timeout(Duration::from_secs(2), async {
        loop {
            if !puback_ids.lock().await.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first PUBACK id=7");

    second_rx.recv().await.expect("second publish sent");

    let second = timeout(Duration::from_secs(2), handoff_rx.recv_async())
        .await
        .expect("second handoff timed out")
        .expect("handoff closed");
    assert_eq!(&*second.payload, b"second");

    timeout(Duration::from_secs(2), async {
        loop {
            if puback_ids.lock().await.len() >= 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("second PUBACK id=7");

    let ids = puback_ids.lock().await.clone();
    assert_eq!(ids.len(), 2, "exactly two PUBACKs for two Application Messages");
    assert_eq!(ids[0], NonZeroU16::new(7).expect("nz"));
    assert_eq!(ids[1], NonZeroU16::new(7).expect("nz"));

    client.shutdown().await;
    let _ = run.await;
}

/// Full handoff: no further inbound PUBACKs until push succeeds; inflight ≤ client Receive Maximum.
#[tokio::test]
async fn full_handoff_defers_pubacks_within_client_receive_maximum() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::mpsc as tokio_mpsc;
    use tokio::time::timeout;

    let puback_ids = Arc::new(tokio::sync::Mutex::new(Vec::<NonZeroU16>::new()));
    let accepted = Arc::new(AtomicUsize::new(0));
    let (ready_tx, mut ready_rx) = tokio_mpsc::channel::<()>(1);
    let pubacks = Arc::clone(&puback_ids);
    let port = spawn_broker_once(move |mut framed_read, mut framed_write| async move {
        if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
            return;
        }
        let _ = ready_tx.send(()).await;
        for id in 1u16..=3 {
            send_inbound_qos1_publish(
                &mut framed_write,
                "in/rm",
                b"x",
                NonZeroU16::new(id).expect("nz"),
                crate::codec::PublishProperties::default(),
            )
            .await;
        }
        loop {
            match framed_read.next().await {
                Some(Ok((DecodedFrame::Control(Packet::PublishAck(ack)), _))) => {
                    pubacks.lock().await.push(ack.packet_id);
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            }
        }
    })
    .await;

    // Handoff capacity 1 + blocking consumer: after one accept, further pushes stall.
    let (handoff_tx, handoff_rx) = flume::bounded::<InboundMessage>(1);
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).receive_maximum(NonZeroU16::new(2).expect("nz"));
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        NoReconnect,
        handoff_tx,
        NoopLifecycle,
    )
    .expect("connect");

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    ready_rx.recv().await.expect("broker ready");

    // Wait until the first message is accepted into the handoff (capacity 1 fills).
    timeout(Duration::from_secs(2), async {
        loop {
            if !handoff_rx.is_empty() {
                accepted.store(1, Ordering::SeqCst);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first inbound publish must be accepted into the handoff");

    tokio::time::sleep(QUIET).await;
    let acked_while_stalled = puback_ids.lock().await.len();
    let accepted_count = accepted.load(Ordering::SeqCst);
    assert_eq!(accepted_count, 1, "exactly one message accepted while consumer blocked");
    assert!(
        acked_while_stalled <= accepted_count,
        "PUBACKs ({acked_while_stalled}) must not exceed accepted handoff messages ({accepted_count}) — enqueue-before-ack"
    );
    assert!(
        acked_while_stalled <= 2,
        "inbound unacked/inflight must respect client_receive_maximum=2; saw {acked_while_stalled} PUBACKs"
    );
    // While stalled on the second push, at most the one accepted message may be acked.
    assert!(
        acked_while_stalled <= 1,
        "while handoff is full/stalled, PUBACKs must not advance beyond accepted messages; saw {acked_while_stalled}"
    );

    // Drain one → another accept can complete → PUBACK count may advance by one, still ≤ RM.
    let _ = handoff_rx.recv_async().await;
    accepted.fetch_add(1, Ordering::SeqCst);
    timeout(Duration::from_secs(2), async {
        loop {
            let acked = puback_ids.lock().await.len();
            if acked > acked_while_stalled {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("draining handoff must allow further PUBACKs (enqueue-before-ack); before={acked_while_stalled}")
    });
    // An acknowledgement ahead of its accept would follow within this window.
    tokio::time::sleep(QUIET).await;
    let after_drain = puback_ids.lock().await.len();
    assert!(
        after_drain <= 2,
        "still capped by client_receive_maximum; saw {after_drain}"
    );
    assert!(
        after_drain <= accepted.load(Ordering::SeqCst),
        "PUBACKs must remain ≤ accepted messages after drain"
    );

    client.shutdown().await;
    let _ = run.await;
}

/// [MQTT-4.6.0-2] inbound PUBACKs must follow PUBLISH receipt order.
#[tokio::test]
async fn inbound_pubacks_sent_in_publish_receipt_order() {
    use std::sync::Arc;
    use tokio::time::timeout;

    let puback_order = Arc::new(tokio::sync::Mutex::new(Vec::<u16>::new()));
    let order = Arc::clone(&puback_order);
    let port = spawn_broker_once(move |mut framed_read, mut framed_write| async move {
        if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
            return;
        }
        for id in [5u16, 9] {
            send_inbound_qos1_publish(
                &mut framed_write,
                "in/order",
                b"x",
                NonZeroU16::new(id).expect("nz"),
                crate::codec::PublishProperties::default(),
            )
            .await;
        }
        loop {
            match framed_read.next().await {
                Some(Ok((DecodedFrame::Control(Packet::PublishAck(ack)), _))) => {
                    order.lock().await.push(ack.packet_id.get());
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            }
        }
    })
    .await;

    let (handoff_tx, handoff_rx) = flume::bounded::<InboundMessage>(4);
    let drain = tokio::spawn(async move { while handoff_rx.recv_async().await.is_ok() {} });
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).receive_maximum(NonZeroU16::new(4).expect("nz"));
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        NoReconnect,
        handoff_tx,
        NoopLifecycle,
    )
    .expect("connect");

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;

    let observed = timeout(Duration::from_secs(2), async {
        loop {
            let guard = puback_order.lock().await;
            if guard.len() >= 2 {
                return guard.clone();
            }
            drop(guard);
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("two inbound PUBACKs must be observed");

    assert_eq!(
        observed,
        vec![5, 9],
        "PUBACK packet identifiers must follow inbound QoS1 PUBLISH receipt order"
    );

    client.shutdown().await;
    let _ = run.await;
    drain.abort();
}

// --- (critical-review hardening) ---

/// app commands must keep a live `command_tx` across the reconnect/backoff gap.
#[tokio::test]
async fn command_sender_remains_usable_during_reconnect_backoff() {
    let port = spawn_mock_broker_close_after_connack().await;
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).receive_maximum(NonZeroU16::new(8).expect("nz"));
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        DelayedReconnect {
            delay: Duration::from_secs(5),
        },
        tx,
        NoopLifecycle,
    )
    .expect("connect wiring");

    let run = tokio::spawn(connection.run());

    // Close-after-CONNACK is fast: watch may only observe Disconnected (Connected overwritten).
    let _ = await_disconnected(&mut phase).await;

    // During Backoff the shared sender must still accept work (not `ClientError::Stopped`).
    let send_result = client.try_send_noop();
    assert!(
        !matches!(send_result, Err(ClientError::Stopped)),
        "command_tx must stay usable during reconnect backoff; got {send_result:?}"
    );
    assert!(
        send_result.is_ok(),
        "expected Ok (or Backpressure), not a dead channel; got {send_result:?}"
    );

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// Commands queued between sessions survive the per-session channel refresh: the command
/// channel lives as long as the client.
#[test]
fn replenish_session_channels_keeps_the_command_channel() {
    let (mut channels, shared) = test_channels();
    shared
        .load()
        .try_send(ClientCommand::Noop)
        .expect("queued while disconnected");

    channels.replenish_session_channels(COMMAND_CHANNEL_CAPACITY, CONTROL_CHANNEL_CAPACITY);
    channels.replenish_session_channels(COMMAND_CHANNEL_CAPACITY, CONTROL_CHANNEL_CAPACITY);

    let receiver = channels.command_rx.as_mut().expect("receiver kept");
    assert!(matches!(receiver.try_recv(), Ok(ClientCommand::Noop)));
}

/// A receiver lost with a panicked write task is replaced, and the shared sender swapped so
/// [`crate::MqttClient`] sends into the new channel.
#[test]
fn replenish_session_channels_replaces_a_lost_command_receiver() {
    let (mut channels, shared) = test_channels();
    let old_receiver = channels.command_rx.take().expect("receiver");
    drop(old_receiver);

    channels.replenish_session_channels(COMMAND_CHANNEL_CAPACITY, CONTROL_CHANNEL_CAPACITY);

    shared.load().try_send(ClientCommand::Noop).expect("post-swap send");
    let receiver = channels.command_rx.as_mut().expect("new receiver");
    assert!(matches!(receiver.try_recv(), Ok(ClientCommand::Noop)));
}

fn test_channels() -> (
    ConnectionChannels<flume::Sender<InboundMessage>>,
    Arc<ArcSwap<CommandSender>>,
) {
    let (control_tx, control_rx) = mpsc::channel(CONTROL_CHANNEL_CAPACITY);
    let (command_tx, command_rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
    let shared = Arc::new(ArcSwap::from_pointee(command_tx));
    let (handoff, _handoff_rx) = flume::bounded::<InboundMessage>(4);
    let (read_stub_exit_tx, read_stub_exit_rx) = mpsc::channel(1);
    let (write_stub_exit_tx, write_stub_exit_rx) = mpsc::channel(1);
    let channels = ConnectionChannels {
        control_tx,
        control_rx,
        command_tx: Arc::clone(&shared),
        command_rx: Some(command_rx),
        handoff,
        phase_tx: watch::channel(SessionPhase::initial()).0,
        lifecycle: Arc::new(NoopLifecycle),
        connected: Arc::default(),
        link_up: Arc::default(),
        response_router: Arc::default(),
        reauth: None,
        handles_dropped: Arc::default(),
        stats: Default::default(),
        refused_subscriptions: watch::channel(Vec::new()).0,
        read_stub_exit_tx,
        read_stub_exit_rx,
        write_stub_exit_tx,
        write_stub_exit_rx,
    };
    (channels, shared)
}

/// cancel during auto-resubscribe wait must abort promptly.
#[tokio::test]
async fn resubscribe_aborts_on_cancel() {
    use crate::client::Subscription;
    use crate::codec::{QoS, SubscribeAckReason};
    use std::sync::atomic::{AtomicBool, Ordering};

    let holding_suback = Arc::new(AtomicBool::new(false));
    let holding_flag = Arc::clone(&holding_suback);
    let sessions = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let port = spawn_broker_loop({
        let sessions = Arc::clone(&sessions);
        let holding_flag = Arc::clone(&holding_flag);
        move |mut framed_read, mut framed_write| {
            let n = sessions.fetch_add(1, Ordering::SeqCst) + 1;
            let holding_flag = Arc::clone(&holding_flag);
            async move {
                if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
                    return;
                }
                loop {
                    match framed_read.next().await {
                        Some(Ok((DecodedFrame::Control(Packet::Subscribe(sub)), _))) => {
                            if n == 1 {
                                let _ = framed_write
                                    .send(Packet::SubscribeAck(crate::codec::SubscribeAck {
                                        packet_id: sub.packet_id,
                                        properties: Vec::new(),
                                        reason_string: None,
                                        status: vec![SubscribeAckReason::GrantedQos1],
                                    }))
                                    .await;
                                return; // drop → reconnect
                            }
                            holding_flag.store(true, Ordering::SeqCst);
                            // Never SUBACK — resubscribe must be aborted by cancel.
                            std::future::pending::<()>().await;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => return,
                    }
                }
            }
        }
    })
    .await;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url)
        .receive_maximum(NonZeroU16::new(8).expect("nz"))
        .ack_timeout(Duration::from_secs(30));
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        DelayedReconnect { delay: Duration::ZERO },
        tx,
        NoopLifecycle,
    )
    .expect("connect");

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;

    let reasons = client
        .subscribe(vec![Subscription::new("resub/cancel", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    assert!(matches!(
        reasons.as_slice(),
        [SubscribeAckReason::GrantedQos0 | SubscribeAckReason::GrantedQos1]
    ));

    let _ = await_disconnected(&mut phase).await;

    timeout(Duration::from_secs(5), async {
        while !holding_suback.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("broker must observe resubscribe SUBSCRIBE");

    client.shutdown().await;
    let finished = timeout(Duration::from_secs(1), run).await;
    assert!(
        finished.is_ok(),
        "shutdown during the restore must not wait for its SUBACK"
    );
}

/// PUBLISH arriving during resubscribe wait must reach the handoff (not discarded).
#[tokio::test]
async fn resubscribe_does_not_silently_drop_inbound_publish() {
    use crate::client::Subscription;
    use crate::codec::{QoS, SubscribeAckReason};
    use std::sync::atomic::{AtomicU32, Ordering};

    let sessions = Arc::new(AtomicU32::new(0));
    let port = spawn_broker_loop({
        let sessions = Arc::clone(&sessions);
        move |mut framed_read, mut framed_write| {
            let n = sessions.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
                    return;
                }
                loop {
                    match framed_read.next().await {
                        Some(Ok((DecodedFrame::Control(Packet::Subscribe(sub)), _))) => {
                            if n == 1 {
                                let _ = framed_write
                                    .send(Packet::SubscribeAck(crate::codec::SubscribeAck {
                                        packet_id: sub.packet_id,
                                        properties: Vec::new(),
                                        reason_string: None,
                                        status: vec![SubscribeAckReason::GrantedQos1],
                                    }))
                                    .await;
                                return;
                            }
                            // PUBLISH first, then matching SUBACK — today PUBLISH is dropped.
                            send_inbound_qos1_publish(
                                &mut framed_write,
                                "resub/during",
                                b"keep-me",
                                NonZeroU16::new(9).expect("nz"),
                                crate::codec::PublishProperties::default(),
                            )
                            .await;
                            let _ = framed_write
                                .send(Packet::SubscribeAck(crate::codec::SubscribeAck {
                                    packet_id: sub.packet_id,
                                    properties: Vec::new(),
                                    reason_string: None,
                                    status: vec![SubscribeAckReason::GrantedQos1],
                                }))
                                .await;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => return,
                    }
                }
            }
        }
    })
    .await;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).receive_maximum(NonZeroU16::new(8).expect("nz"));
    let (tx, rx) = flume::bounded::<InboundMessage>(8);
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        DelayedReconnect { delay: Duration::ZERO },
        tx,
        NoopLifecycle,
    )
    .expect("connect");

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    client
        .subscribe(vec![Subscription::new("resub/during", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    let _ = await_disconnected(&mut phase).await;

    // After reconnect + resubscribe, the mid-wait PUBLISH must not be lost.
    let msg = timeout(Duration::from_secs(5), rx.recv_async())
        .await
        .expect("inbound PUBLISH during resubscribe must reach handoff (not silently discarded)")
        .expect("handoff closed");
    assert_eq!(&*msg.payload, b"keep-me");

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// What the mock broker of the restore tests answers to the n-th SUBSCRIBE of a session.
#[derive(Clone, Copy)]
enum SubackPlan {
    Grant,
    Refuse,
    Silent,
}

/// (session, filters) of every SUBSCRIBE a mock broker received.
type SubscribeLog = Arc<std::sync::Mutex<Vec<(u32, Vec<String>)>>>;

/// Mock broker: session 1 grants and then drops the client; every later session answers its
/// SUBSCRIBEs as `plan(session, nth_subscribe)` says. Returns the port and a log of
/// (session, filters) per SUBSCRIBE.
async fn spawn_restore_broker(plan: fn(u32, usize) -> SubackPlan) -> (u16, SubscribeLog) {
    use crate::codec::SubscribeAckReason;
    use std::sync::atomic::{AtomicU32, Ordering};

    let sessions = Arc::new(AtomicU32::new(0));
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let port = spawn_broker_loop({
        let log = Arc::clone(&log);
        move |mut framed_read, mut framed_write| {
            let session = sessions.fetch_add(1, Ordering::SeqCst) + 1;
            let log = Arc::clone(&log);
            async move {
                if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
                    return;
                }
                let mut nth = 0;
                loop {
                    match framed_read.next().await {
                        Some(Ok((DecodedFrame::Control(Packet::Subscribe(sub)), _))) => {
                            log.lock().unwrap().push((
                                session,
                                sub.topic_filters.iter().map(|(filter, _)| filter.to_string()).collect(),
                            ));
                            let answer = if session == 1 {
                                SubackPlan::Grant
                            } else {
                                plan(session, nth)
                            };
                            nth += 1;
                            let (status, reason_string) = match answer {
                                SubackPlan::Grant => (SubscribeAckReason::GrantedQos1, None),
                                SubackPlan::Refuse => (SubscribeAckReason::NotAuthorized, Some("ACL".into())),
                                SubackPlan::Silent => continue,
                            };
                            let _ = framed_write
                                .send(Packet::SubscribeAck(crate::codec::SubscribeAck {
                                    packet_id: sub.packet_id,
                                    properties: Vec::new(),
                                    reason_string,
                                    status: vec![status; sub.topic_filters.len()],
                                }))
                                .await;
                            if session == 1 {
                                return; // drop → reconnect → resubscribe
                            }
                        }
                        Some(Ok((DecodedFrame::Control(Packet::Unsubscribe(unsub)), _))) => {
                            let _ = framed_write
                                .send(Packet::UnsubscribeAck(crate::codec::UnsubscribeAck {
                                    packet_id: unsub.packet_id,
                                    properties: Vec::new(),
                                    reason_string: None,
                                    status: vec![
                                        crate::codec::UnsubscribeAckReason::Success;
                                        unsub.topic_filters.len()
                                    ],
                                }))
                                .await;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => return,
                    }
                }
            }
        }
    })
    .await;
    (port, log)
}

/// Connects, subscribes `filter` (granted by session 1, which then drops the client) and
/// waits for the reconnect.
async fn connect_and_lose_session(
    port: u16,
    filter: &str,
) -> (
    crate::MqttClient,
    JoinHandle<Result<(), ConnectionOutcome>>,
    watch::Receiver<SessionPhase>,
) {
    use crate::client::Subscription;
    use crate::codec::QoS;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url)
        .receive_maximum(NonZeroU16::new(8).expect("nz"))
        .ack_timeout(Duration::from_millis(500));
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        DelayedReconnect { delay: Duration::ZERO },
        tx,
        NoopLifecycle,
    )
    .expect("connect");
    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    client
        .subscribe(vec![Subscription::new(filter, QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    let _ = await_disconnected(&mut phase).await;
    await_connected(&mut phase).await;
    (client, run, phase)
}

/// A refused auto-resubscribe keeps the connection, lists the filter, and the client asks again
/// on the same connection until the broker grants it.
#[tokio::test]
async fn refused_resubscribe_keeps_the_session_and_is_retried() {
    use crate::codec::SubscribeAckReason;

    // Session 2: refuse the resubscribe and the first retry, grant the second retry.
    let (port, log) = spawn_restore_broker(|_, nth| if nth < 2 { SubackPlan::Refuse } else { SubackPlan::Grant }).await;
    let (client, run, mut phase) = connect_and_lose_session(port, "restore/acl").await;

    let mut refused = client.refused_subscriptions();
    let listed = timeout(Duration::from_secs(5), refused.wait_for(|list| !list.is_empty()))
        .await
        .expect("refusal listed")
        .expect("watch open")
        .clone();
    assert_eq!(listed.len(), 1);
    assert_eq!(&*listed[0].filter, "restore/acl");
    assert_eq!(listed[0].reason, SubscribeAckReason::NotAuthorized);
    assert_eq!(listed[0].reason_string.as_deref(), Some("ACL"));

    timeout(Duration::from_secs(5), refused.wait_for(|list| list.is_empty()))
        .await
        .expect("granted on a retry")
        .expect("watch open");
    let _ = phase.borrow_and_update();
    assert!(
        matches!(*phase.borrow(), SessionPhase::Connected { generation: 2, .. }),
        "the refusal must not end the session; got {:?}",
        *phase.borrow()
    );
    let subscribes: Vec<_> = log
        .lock()
        .unwrap()
        .iter()
        .filter(|(session, _)| *session == 2)
        .cloned()
        .collect();
    assert_eq!(
        subscribes.len(),
        3,
        "resubscribe + two retries on session 2: {subscribes:?}"
    );
    assert!(subscribes.iter().all(|(_, filters)| filters == &["restore/acl"]));

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// A retry the broker does not answer at all ends the connection (ack timeout), and the next
/// connection subscribes again.
#[tokio::test]
async fn unanswered_restore_retry_reconnects() {
    // Session 2: refuse the resubscribe, never answer the retry. Session 3 grants.
    let (port, log) = spawn_restore_broker(|session, nth| match (session, nth) {
        (2, 0) => SubackPlan::Refuse,
        (2, _) => SubackPlan::Silent,
        _ => SubackPlan::Grant,
    })
    .await;
    let (client, run, mut phase) = connect_and_lose_session(port, "restore/silent").await;

    let lost = timeout(Duration::from_secs(5), await_disconnected(&mut phase))
        .await
        .expect("missing SUBACK must end the session");
    assert!(
        matches!(&lost, SessionPhase::Disconnected(ConnectionOutcome::Protocol(_))),
        "got {lost:?}"
    );
    await_connected(&mut phase).await;
    let mut refused = client.refused_subscriptions();
    timeout(Duration::from_secs(5), refused.wait_for(|list| list.is_empty()))
        .await
        .expect("session 3 grants the resubscribe")
        .expect("watch open");
    assert!(log.lock().unwrap().iter().any(|(session, _)| *session == 3));

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// Restoring subscriptions repeats the application's SUBSCRIBEs one by one: a broker that
/// caps the filters per SUBSCRIBE (AWS IoT Core at 8) took each of them once already. They
/// are pipelined: the broker here answers only once ten are waiting.
#[tokio::test]
async fn resubscribe_repeats_each_subscribe_and_pipelines_them() {
    use crate::client::Subscription;
    use crate::codec::{QoS, SubscribeAckReason};
    use std::sync::atomic::{AtomicU32, Ordering};

    const CALLS: usize = 12;
    let sessions = Arc::new(AtomicU32::new(0));
    let log: SubscribeLog = Arc::default();
    let port = spawn_broker_loop({
        let log = Arc::clone(&log);
        move |mut framed_read, mut framed_write| {
            let session = sessions.fetch_add(1, Ordering::SeqCst) + 1;
            let log = Arc::clone(&log);
            async move {
                if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
                    return;
                }
                let mut held = Vec::new();
                while let Some(Ok((frame, _))) = framed_read.next().await {
                    let DecodedFrame::Control(Packet::Subscribe(sub)) = frame else {
                        continue;
                    };
                    let filters = sub.topic_filters.iter().map(|(filter, _)| filter.to_string()).collect();
                    log.lock().unwrap().push((session, filters));
                    held.push(sub);
                    if session > 1 && held.len() < 10 && log.lock().unwrap().len() < 2 * CALLS {
                        continue;
                    }
                    for sub in held.drain(..) {
                        let _ = framed_write
                            .send(Packet::SubscribeAck(crate::codec::SubscribeAck {
                                packet_id: sub.packet_id,
                                properties: Vec::new(),
                                reason_string: None,
                                status: vec![SubscribeAckReason::GrantedQos1; sub.topic_filters.len()],
                            }))
                            .await;
                    }
                    if session == 1 && log.lock().unwrap().len() == CALLS {
                        return; // drop → reconnect → resubscribe
                    }
                }
            }
        }
    })
    .await;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).ack_timeout(Duration::from_millis(500));
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        DelayedReconnect { delay: Duration::ZERO },
        tx,
        NoopLifecycle,
    )
    .expect("connect");
    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    for call in 0..CALLS {
        let mut filters = vec![Subscription::new(format!("calls/{call}/a"), QoS::AtLeastOnce)];
        if call == 0 {
            filters.push(Subscription::new("calls/0/b", QoS::AtLeastOnce));
        }
        client.subscribe(filters).await.expect("subscribe");
    }
    let _ = await_disconnected(&mut phase).await;
    timeout(Duration::from_secs(5), async {
        while log.lock().unwrap().len() < 2 * CALLS {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("every SUBSCRIBE repeated, without waiting for each SUBACK");
    await_connected(&mut phase).await;

    let log = log.lock().unwrap().clone();
    let per_session = |session| {
        log.iter()
            .filter(|(s, _)| *s == session)
            .map(|(_, f)| f.clone())
            .collect::<Vec<_>>()
    };
    let mut restored = per_session(2);
    for filters in &mut restored {
        filters.sort();
    }
    assert_eq!(restored, per_session(1), "the same SUBSCRIBEs, in the same order");

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// §4.13: a packet broken or out of place before the session runs (instead of the CONNACK,
/// or while subscriptions are restored) gets a DISCONNECT with its reason, as it does later.
#[rstest::rstest]
#[case::reserved_type_before_connack(false, &[0x00, 0x00], 0x81)]
#[case::pubrec_before_connack(false, &[0x50, 0x02, 0x00, 0x01], 0x82)]
#[case::reserved_type_while_restoring(true, &[0x00, 0x00], 0x81)]
#[case::pubrec_while_restoring(true, &[0x50, 0x02, 0x00, 0x01], 0x82)]
// QoS 0 PUBLISH "t" with Topic Alias 1; the client allows no inbound aliases.
#[case::topic_alias_while_restoring(true, &[0x30, 0x08, 0x00, 0x01, b't', 0x03, 0x23, 0x00, 0x01, b'x'], 0x94)]
#[tokio::test]
async fn a_bad_packet_before_the_session_runs_gets_its_disconnect_reason(
    #[case] while_restoring: bool,
    #[case] attack: &'static [u8],
    #[case] reason: u8,
) {
    use crate::client::Subscription;
    use crate::codec::{QoS, SubscribeAckReason};
    use std::sync::atomic::{AtomicU32, Ordering};
    use tokio::io::AsyncWriteExt;

    let sessions = Arc::new(AtomicU32::new(0));
    let (seen_tx, seen_rx) = mpsc::unbounded_channel();
    let port = spawn_broker_loop(move |mut framed_read, mut framed_write| {
        let session = sessions.fetch_add(1, Ordering::SeqCst) + 1;
        let seen_tx = seen_tx.clone();
        async move {
            let attack_now = !while_restoring || session > 1;
            if !while_restoring {
                let _ = framed_read.next().await; // CONNECT
                let _ = framed_write.get_mut().write_all(attack).await;
            } else if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
                return;
            }
            while let Some(Ok((frame, _))) = framed_read.next().await {
                match frame {
                    DecodedFrame::Control(Packet::Subscribe(_)) if attack_now => {
                        let _ = framed_write.get_mut().write_all(attack).await;
                    }
                    DecodedFrame::Control(Packet::Subscribe(sub)) => {
                        let _ = framed_write
                            .send(Packet::SubscribeAck(crate::codec::SubscribeAck {
                                packet_id: sub.packet_id,
                                properties: Vec::new(),
                                reason_string: None,
                                status: vec![SubscribeAckReason::GrantedQos1],
                            }))
                            .await;
                        return; // drop → reconnect → resubscribe
                    }
                    DecodedFrame::Control(Packet::Disconnect(disconnect)) => {
                        let _ = seen_tx.send(disconnect.reason_code as u8);
                        return;
                    }
                    _ => {}
                }
            }
        }
    })
    .await;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, mut phase) = connect(
        ConnectOptions::new(url),
        static_test_credentials(),
        DelayedReconnect {
            delay: Duration::from_millis(50),
        },
        tx,
        NoopLifecycle,
    )
    .expect("connect");
    let run = tokio::spawn(connection.run());
    if while_restoring {
        await_connected(&mut phase).await;
        client
            .subscribe(vec![Subscription::new("restore/me", QoS::AtLeastOnce)])
            .await
            .expect("subscribe");
    }
    let mut seen_rx = seen_rx;
    let seen = timeout(Duration::from_secs(5), seen_rx.recv())
        .await
        .expect("DISCONNECT in time")
        .expect("broker running");
    assert_eq!(seen, reason, "DISCONNECT reason");

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// after connect+run, watch shows Connected and QoS0 publish works
/// (session start is not blocked by lifecycle consumers).
#[tokio::test]
async fn session_start_sets_watch_connected_and_allows_qos0() {
    use bytes::Bytes;

    let (client, connection, mut phase) = test_connect().await;
    let run = tokio::spawn(connection.run());

    await_connected(&mut phase).await;
    assert!(matches!(*phase.borrow(), SessionPhase::Connected { .. }));

    let published = timeout(
        Duration::from_secs(3),
        client.send(Publish::new("f10/go", Bytes::from_static(b"go"))),
    )
    .await
    .expect("session start must not block QoS 0 publish (watch Connected is non-blocking)");
    assert!(
        published.is_ok(),
        "QoS 0 publish confirms write task is running; got {published:?}"
    );

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// Recording [`LifecycleHook`] sees Connected then Disconnected (order + delivery).
#[tokio::test]
async fn lifecycle_hook_records_connected_then_disconnected() {
    use std::sync::Mutex;

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Recorded {
        Connected { generation: u64 },
        Disconnected,
    }

    struct RecordingHook {
        events: Mutex<Vec<Recorded>>,
    }

    impl LifecycleHook for RecordingHook {
        fn on_lifecycle(&self, phase: &SessionPhase) {
            let recorded = match phase {
                SessionPhase::Connected { generation, .. } => Recorded::Connected {
                    generation: *generation,
                },
                SessionPhase::Disconnected(_) => Recorded::Disconnected,
                SessionPhase::NeverConnected => {
                    panic!("hook must not receive SessionPhase::NeverConnected")
                }
            };
            self.events.lock().expect("recording hook lock").push(recorded);
        }
    }

    let hook = Arc::new(RecordingHook {
        events: Mutex::new(Vec::new()),
    });
    let port = spawn_mock_broker().await;
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).receive_maximum(NonZeroU16::new(8).expect("nz"));
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, mut phase) =
        connect(options, static_test_credentials(), NoReconnect, tx, Arc::clone(&hook)).expect("connect wiring");

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;

    let events = hook.events.lock().expect("recording hook lock").clone();
    assert!(
        matches!(
            events.as_slice(),
            [Recorded::Connected { generation }, Recorded::Disconnected] if *generation >= 1
        ),
        "hook must see Connected then Disconnected in order, got {events:?}"
    );
}

/// With fail-fast on, a publish from the hook that sees Connected is taken: the link is
/// up before the phase says so.
#[tokio::test]
async fn a_publish_on_connected_is_taken_with_fail_fast() {
    use std::sync::{Mutex, OnceLock};

    struct PublishingHook {
        client: OnceLock<crate::MqttClient>,
        results: Mutex<Vec<bool>>,
    }

    impl LifecycleHook for PublishingHook {
        fn on_lifecycle(&self, phase: &SessionPhase) {
            if let (SessionPhase::Connected { .. }, Some(client)) = (phase, self.client.get()) {
                let taken = client.try_start_publish(Publish::new("t/hook", "x")).is_ok();
                self.results.lock().expect("hook lock").push(taken);
            }
        }
    }

    let hook = Arc::new(PublishingHook {
        client: OnceLock::new(),
        results: Mutex::new(Vec::new()),
    });
    let port = spawn_mock_broker().await;
    let options = crate::test_util::options_for(port).fail_fast_when_disconnected(true);
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, mut phase) =
        connect(options, static_test_credentials(), NoReconnect, tx, Arc::clone(&hook)).expect("connect wiring");
    let _ = hook.client.set(client.clone());

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;

    assert_eq!(*hook.results.lock().expect("hook lock"), vec![true]);
}

/// handoff-accepted publishes remain available to the consumer after shutdown.
///
/// Also asserts wire order PUBACK before DISCONNECT (requires the mock broker below).
#[tokio::test]
async fn handoff_survives_shutdown() {
    use tokio::sync::mpsc as tokio_mpsc;
    use tokio::sync::oneshot;

    let (ready_tx, mut ready_rx) = tokio_mpsc::channel::<()>(1);
    let (order_tx, order_rx) = oneshot::channel::<Vec<(&'static str, u16)>>();
    let port = spawn_broker_once(move |mut framed_read, mut framed_write| async move {
        if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
            return;
        }
        let _ = ready_tx.send(()).await;
        send_inbound_qos1_publish(
            &mut framed_write,
            "in/handoff",
            b"keep-me",
            NonZeroU16::new(9).expect("nz"),
            crate::codec::PublishProperties::default(),
        )
        .await;
        let mut order = Vec::new();
        while let Some(frame) = framed_read.next().await {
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
        let _ = order_tx.send(order);
    })
    .await;

    let (handoff_tx, handoff_rx) = flume::bounded::<InboundMessage>(4);
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).receive_maximum(NonZeroU16::new(2).expect("nz"));
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        NoReconnect,
        handoff_tx,
        NoopLifecycle,
    )
    .expect("connect");

    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    ready_rx.recv().await.expect("broker ready");

    timeout(Duration::from_secs(2), async {
        while handoff_rx.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("message must land in handoff before shutdown");

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;

    let got = timeout(Duration::from_secs(2), handoff_rx.recv_async())
        .await
        .expect("handoff recv after shutdown must not hang")
        .expect("handoff must still deliver the accepted publish after shutdown");
    assert_eq!(&*got.payload, b"keep-me");

    let order = timeout(Duration::from_secs(2), order_rx)
        .await
        .expect("peer order timeout")
        .expect("peer order");
    let puback_pos = order.iter().position(|(k, _)| *k == "puback");
    let disconnect_pos = order.iter().position(|(k, _)| *k == "disconnect");
    assert!(
        matches!((puback_pos, disconnect_pos), (Some(p), Some(d)) if p < d),
        "PUBACK must precede DISCONNECT after handoff-accepted QoS1 (got {order:?})"
    );
    assert_eq!(order[puback_pos.expect("puback")].1, 9);
}

/// Inbound PUBACKs leave in the order of the PUBLISHes while the client publishes too
/// ([MQTT-4.6.0-2]). The read task writes PUBACKs itself when the writer is free and queues
/// them for the write task when it is not; a later burst written directly overtook queued
/// PUBACKs within a few hundred messages before they shared one queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_pubacks_keep_publish_order_while_publishing() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    const TOTAL: usize = 20_000;
    const WINDOW: usize = 64;
    let (result_tx, result_rx) = tokio::sync::oneshot::channel::<(usize, Option<(u16, u16)>)>();
    let port = spawn_broker_once(move |mut framed_read, mut framed_write| async move {
        if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
            return;
        }
        let window = Arc::new(tokio::sync::Semaphore::new(WINDOW));
        let (order_tx, mut order_rx) = mpsc::unbounded_channel::<u16>();
        let writer_window = Arc::clone(&window);
        let writer = tokio::spawn(async move {
            for id in (1..=u16::MAX).cycle().take(TOTAL) {
                writer_window.acquire().await.expect("open").forget();
                order_tx.send(id).expect("reader alive");
                send_inbound_qos1_publish(
                    &mut framed_write,
                    "in/order",
                    b"x",
                    NonZeroU16::new(id).expect("nz"),
                    crate::codec::PublishProperties::default(),
                )
                .await;
            }
            std::future::pending::<()>().await;
        });
        let mut seen = 0;
        let mut mismatch = None;
        while seen < TOTAL {
            match framed_read.next().await {
                Some(Ok((DecodedFrame::Control(Packet::PublishAck(ack)), _))) => {
                    let expected = order_rx.recv().await.expect("sent before acknowledged");
                    if ack.packet_id.get() != expected {
                        mismatch = Some((expected, ack.packet_id.get()));
                        break;
                    }
                    seen += 1;
                    window.add_permits(1);
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            }
        }
        let _ = result_tx.send((seen, mismatch));
        writer.abort();
    })
    .await;

    let (handoff_tx, handoff_rx) = flume::bounded::<InboundMessage>(1024);
    let drain = tokio::spawn(async move { while handoff_rx.recv_async().await.is_ok() {} });
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let (client, connection, mut phase) = connect(
        ConnectOptions::new(url),
        static_test_credentials(),
        NoReconnect,
        handoff_tx,
        NoopLifecycle,
    )
    .expect("connect");
    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;

    // QoS 0 publishers keep the write task holding the writer most of the time.
    let stop = Arc::new(AtomicBool::new(false));
    let publishers: Vec<_> = (0..4)
        .map(|_| {
            let client = client.clone();
            let stop = Arc::clone(&stop);
            tokio::spawn(async move {
                let payload = bytes::Bytes::from(vec![7u8; 64]);
                while !stop.load(Ordering::Relaxed) {
                    if client.publish("out/load", payload.clone()).await.is_err() {
                        break;
                    }
                }
            })
        })
        .collect();

    let (seen, mismatch) = timeout(Duration::from_secs(60), result_rx)
        .await
        .expect("broker verdict in time")
        .expect("broker task alive");
    stop.store(true, Ordering::Relaxed);
    for publisher in publishers {
        let _ = publisher.await;
    }
    client.shutdown().await;
    let _ = run.await;
    drain.abort();
    assert_eq!(
        mismatch, None,
        "PUBACK out of order after {seen} in-order ones: (expected, got)"
    );
    assert_eq!(seen, TOTAL);
}

/// The broker ends the connection with a DISCONNECT the read task decoded, and the write task
/// fails on the closing socket first: the broker's reason decides the outcome (here a session
/// takeover, which backs off longer), not the write error it caused.
// On the paused clock the read task's 20 ms always land inside the 100 ms read grace.
#[tokio::test(start_paused = true)]
async fn a_broker_disconnect_wins_over_the_write_error_it_caused() {
    use crate::codec::{Disconnect, DisconnectReason};

    let (_command_tx, command_rx) = mpsc::channel(1);
    let write_handle = tokio::spawn(async move {
        (
            WriteOutcome::Transport(TransportError::Connection("broken pipe".into())),
            command_rx,
        )
    });
    // Stops at once when cancelled, as the read task does, and decodes the broker's
    // DISCONNECT a moment after the write failed.
    let read_cancel = StopSignal::new();
    let read_handle = tokio::spawn({
        let cancel = read_cancel.clone();
        async move {
            tokio::select! {
                () = cancel.cancelled() => ReadOutcome::Cancelled,
                () = tokio::time::sleep(Duration::from_millis(20)) => ReadOutcome::BrokerDisconnect(
                    Box::new(Disconnect::new(DisconnectReason::SessionTakenOver)),
                ),
            }
        }
    });
    let mut command_rx = None;
    let (outcome, _redirect, broker_reason) = <Connection>::supervise_tasks(
        read_handle,
        write_handle,
        read_cancel,
        StopSignal::new(),
        &mut command_rx,
    )
    .await;
    assert_eq!(broker_reason, Some(DisconnectReason::SessionTakenOver));
    assert!(
        matches!(
            outcome,
            ConnectionOutcome::Transport(TransportError::BrokerDisconnect {
                reason: DisconnectReason::SessionTakenOver,
                ..
            })
        ),
        "{outcome:?}"
    );
    assert!(command_rx.is_some(), "the command receiver goes back to the driver");
}

/// Once the driver is gone, `shutdown()` returns at once and needs no Tokio timer: it can be
/// called from a runtime without one, as before it waited for the driver.
#[test]
fn shutdown_of_a_finished_driver_needs_no_timer() {
    let (tx, _rx) = mpsc::channel::<InboundMessage>(1);
    let (client, connection, _phase) = connect(
        crate::test_util::options_for(1),
        static_test_credentials(),
        NoReconnect,
        tx,
        NoopLifecycle,
    )
    .expect("connect wiring");
    drop(connection);
    let runtime = tokio::runtime::Builder::new_current_thread().build().expect("runtime");
    runtime.block_on(client.shutdown());
}

/// The same for the other reasons only the read task knows: the inbound sink the application
/// closed stops the client instead of reconnecting, a refused re-authentication stays `Auth`,
/// and the broker's protocol violation stays `Protocol`.
#[rstest::rstest]
#[case::inbound_sink_closed(
    ReadOutcome::InboundSinkClosed,
    ConnectionOutcome::Fatal(FatalError::InboundSinkClosed)
)]
#[case::auth(
    ReadOutcome::Auth(AuthError::NotAuthorized),
    ConnectionOutcome::Auth(AuthError::NotAuthorized)
)]
#[case::protocol(
    ReadOutcome::Protocol(ProtocolError::Violation("malformed packet".into())),
    ConnectionOutcome::Protocol(ProtocolError::Violation("malformed packet".into()))
)]
#[tokio::test(start_paused = true)]
async fn a_read_side_reason_wins_over_the_write_error(
    #[case] read_outcome: ReadOutcome,
    #[case] expected: ConnectionOutcome,
) {
    let (_command_tx, command_rx) = mpsc::channel(1);
    let write_handle = tokio::spawn(async move {
        (
            WriteOutcome::Transport(TransportError::Connection("broken pipe".into())),
            command_rx,
        )
    });
    let read_handle = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        read_outcome
    });
    let mut command_rx = None;
    let (outcome, _, _) = <Connection>::supervise_tasks(
        read_handle,
        write_handle,
        StopSignal::new(),
        StopSignal::new(),
        &mut command_rx,
    )
    .await;
    assert_eq!(outcome, expected);
}

/// The filters of each SUBSCRIBE, and whether an UNSUBSCRIBE was then unanswered.
type UnsubscribeRaceLog = Arc<std::sync::Mutex<Vec<(Vec<String>, bool)>>>;

/// A mock broker session after the first: refuses every SUBSCRIBE, answers an UNSUBSCRIBE
/// `unsuback_after` late, and logs each SUBSCRIBE with whether an
/// UNSUBSCRIBE was then unanswered.
async fn refusing_session(
    mut framed_read: MockFramedRead,
    mut framed_write: MockFramedWrite,
    log: UnsubscribeRaceLog,
    unsuback_after: Duration,
) {
    use crate::codec::{SubscribeAck, SubscribeAckReason, UnsubscribeAck, UnsubscribeAckReason};

    let mut owed: Option<(tokio::time::Instant, crate::codec::Unsubscribe)> = None;
    loop {
        let due = owed.as_ref().map(|(at, _)| *at);
        let frame = tokio::select! {
            frame = framed_read.next() => frame,
            () = async { tokio::time::sleep_until(due.expect("armed")).await }, if due.is_some() => {
                let (_, unsub) = owed.take().expect("owed");
                let _ = framed_write
                    .send(Packet::UnsubscribeAck(UnsubscribeAck {
                        packet_id: unsub.packet_id,
                        properties: Vec::new(),
                        reason_string: None,
                        status: vec![UnsubscribeAckReason::Success; unsub.topic_filters.len()],
                    }))
                    .await;
                continue;
            }
        };
        match frame {
            Some(Ok((DecodedFrame::Control(Packet::Subscribe(sub)), _))) => {
                let filters = sub.topic_filters.iter().map(|(filter, _)| filter.to_string()).collect();
                log.lock().unwrap().push((filters, owed.is_some()));
                let _ = framed_write
                    .send(Packet::SubscribeAck(SubscribeAck {
                        packet_id: sub.packet_id,
                        properties: Vec::new(),
                        reason_string: None,
                        status: vec![SubscribeAckReason::NotAuthorized; sub.topic_filters.len()],
                    }))
                    .await;
            }
            Some(Ok((DecodedFrame::Control(Packet::Unsubscribe(unsub)), _))) => {
                owed = Some((tokio::time::Instant::now() + unsuback_after, unsub));
            }
            Some(Ok(_)) => {}
            Some(Err(_)) | None => return,
        }
    }
}

/// A refused filter that the application is unsubscribing is not asked for again while its
/// UNSUBSCRIBE waits for the UNSUBACK: the broker would subscribe it after the UNSUBSCRIBE.
/// The UNSUBACK takes it off the list and ends the retries.
#[tokio::test]
async fn no_restore_retry_while_the_filter_is_being_unsubscribed() {
    use std::sync::atomic::{AtomicU32, Ordering};

    let sessions = Arc::new(AtomicU32::new(0));
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let port = spawn_broker_loop({
        let log = Arc::clone(&log);
        move |mut framed_read, mut framed_write| {
            let session = sessions.fetch_add(1, Ordering::SeqCst) + 1;
            let log = Arc::clone(&log);
            async move {
                if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
                    return;
                }
                if session == 1 {
                    grant_one_subscribe_then_drop(&mut framed_read, &mut framed_write).await;
                    return;
                }
                refusing_session(framed_read, framed_write, log, Duration::from_millis(400)).await;
            }
        }
    })
    .await;
    let (client, run, _phase) = connect_and_lose_session(port, "restore/leaving").await;
    let mut refused = client.refused_subscriptions();
    timeout(Duration::from_secs(5), refused.wait_for(|list| !list.is_empty()))
        .await
        .expect("refusal listed")
        .expect("watch open");
    client
        .unsubscribe(vec![bytestring::ByteString::from_static("restore/leaving")])
        .await
        .expect("unsubscribe");
    assert!(refused.borrow().is_empty(), "UNSUBACK clears the list");

    let before = log.lock().unwrap().len();
    tokio::time::sleep(subscriptions::restore_retry_delay(8) * 2).await;
    let log = log.lock().unwrap().clone();
    assert_eq!(log.len(), before, "no SUBSCRIBE after the unsubscribe");
    assert!(
        log.iter().all(|(_, behind_unsubscribe)| !behind_unsubscribe),
        "a SUBSCRIBE went out behind the UNSUBSCRIBE: {log:?}"
    );
    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// Session 1 of a mock broker: grants the first SUBSCRIBE, then drops the client.
async fn grant_one_subscribe_then_drop(framed_read: &mut MockFramedRead, framed_write: &mut MockFramedWrite) {
    use crate::codec::{SubscribeAck, SubscribeAckReason};

    while let Some(Ok((frame, _))) = framed_read.next().await {
        if let DecodedFrame::Control(Packet::Subscribe(sub)) = frame {
            let _ = framed_write
                .send(Packet::SubscribeAck(SubscribeAck {
                    packet_id: sub.packet_id,
                    properties: Vec::new(),
                    reason_string: None,
                    status: vec![SubscribeAckReason::GrantedQos1; sub.topic_filters.len()],
                }))
                .await;
            return;
        }
    }
}

/// The SUBACK of a retried restore sits unread behind messages the application is slow to
/// take, longer than the ack timeout: the client held the answer up, not the broker, so the
/// connection stays and the grant is applied.
#[tokio::test]
async fn a_retry_answer_behind_a_slow_consumer_keeps_the_connection() {
    use crate::client::Subscription;
    use crate::codec::{QoS, SubscribeAck, SubscribeAckReason};
    use std::sync::atomic::{AtomicU32, Ordering};

    let sessions = Arc::new(AtomicU32::new(0));
    let port = spawn_broker_loop(move |mut framed_read, mut framed_write| {
        let session = sessions.fetch_add(1, Ordering::SeqCst) + 1;
        async move {
            if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
                return;
            }
            if session == 1 {
                grant_one_subscribe_then_drop(&mut framed_read, &mut framed_write).await;
                return;
            }
            let mut nth = 0;
            while let Some(Ok((frame, _))) = framed_read.next().await {
                let DecodedFrame::Control(Packet::Subscribe(sub)) = frame else {
                    continue;
                };
                nth += 1;
                // The retry's answer comes behind more messages than the client buffers.
                if nth == 2 {
                    for n in 1..=8u16 {
                        let packet_id = NonZeroU16::new(n).expect("nz");
                        send_inbound_qos1_publish(
                            &mut framed_write,
                            "restore/slow",
                            b"m",
                            packet_id,
                            Default::default(),
                        )
                        .await;
                    }
                }
                let status = if nth == 1 {
                    SubscribeAckReason::NotAuthorized
                } else {
                    SubscribeAckReason::GrantedQos1
                };
                let _ = framed_write
                    .send(Packet::SubscribeAck(SubscribeAck {
                        packet_id: sub.packet_id,
                        properties: Vec::new(),
                        reason_string: None,
                        status: vec![status; sub.topic_filters.len()],
                    }))
                    .await;
            }
        }
    })
    .await;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url).ack_timeout(Duration::from_millis(300));
    let (tx, rx) = flume::bounded::<InboundMessage>(2);
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        DelayedReconnect { delay: Duration::ZERO },
        tx,
        NoopLifecycle,
    )
    .expect("connect");
    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    client
        .subscribe(vec![Subscription::new("restore/slow", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    let _ = await_disconnected(&mut phase).await;
    await_connected(&mut phase).await;
    let _ = phase.borrow_and_update();

    // The consumer comes back after three ack timeouts.
    tokio::time::sleep(Duration::from_millis(900)).await;
    for _ in 0..8 {
        timeout(Duration::from_secs(5), rx.recv_async())
            .await
            .expect("message")
            .expect("open");
    }
    let mut refused = client.refused_subscriptions();
    timeout(Duration::from_secs(5), refused.wait_for(|list| list.is_empty()))
        .await
        .expect("the retry's grant applied")
        .expect("watch open");
    assert!(
        !phase.has_changed().unwrap(),
        "the connection stayed: {:?}",
        *phase.borrow()
    );

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// While the broker has not answered the restored subscriptions, a QoS 1 publish goes out and
/// completes, and `Connected` waits for the SUBACK. The broker here answers the restore only
/// after the client's publish: before, the publish waited for the restore, and both for the
/// ack timeout. With `fail_fast_when_disconnected` too: the link is up, so the publish is taken.
#[rstest::rstest]
#[case::queueing(false)]
#[case::fail_fast(true)]
#[tokio::test]
async fn publishes_flow_while_subscriptions_are_restored(#[case] fail_fast: bool) {
    use crate::client::Subscription;
    use crate::codec::{PublishAck, PublishAckReason, QoS, SubscribeAck, SubscribeAckReason};
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

    let sessions = Arc::new(AtomicU32::new(0));
    let suback_sent = Arc::new(AtomicBool::new(false));
    // The restore SUBACK waits until the test has seen the publish complete before it.
    let publish_seen = Arc::new(tokio::sync::Notify::new());
    let port = spawn_broker_loop({
        let suback_sent = Arc::clone(&suback_sent);
        let publish_seen = Arc::clone(&publish_seen);
        move |mut framed_read, mut framed_write| {
            let session = sessions.fetch_add(1, Ordering::SeqCst) + 1;
            let suback_sent = Arc::clone(&suback_sent);
            let publish_seen = Arc::clone(&publish_seen);
            async move {
                if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
                    return;
                }
                if session == 1 {
                    grant_one_subscribe_then_drop(&mut framed_read, &mut framed_write).await;
                    return;
                }
                let mut restore = None;
                while let Some(Ok((frame, _))) = framed_read.next().await {
                    match frame {
                        DecodedFrame::Control(Packet::Subscribe(sub)) => restore = Some(sub),
                        DecodedFrame::Publish(publish) => {
                            let Some(packet_id) = publish.meta.packet_id else {
                                continue;
                            };
                            let ack = PublishAck {
                                packet_id,
                                reason_code: PublishAckReason::Success,
                                properties: Vec::new(),
                                reason_string: None,
                            };
                            let _ = framed_write.send(Packet::PublishAck(ack)).await;
                            let Some(sub) = restore.take() else {
                                continue;
                            };
                            publish_seen.notified().await;
                            suback_sent.store(true, Ordering::SeqCst);
                            let _ = framed_write
                                .send(Packet::SubscribeAck(SubscribeAck {
                                    packet_id: sub.packet_id,
                                    properties: Vec::new(),
                                    reason_string: None,
                                    status: vec![SubscribeAckReason::GrantedQos1; sub.topic_filters.len()],
                                }))
                                .await;
                        }
                        _ => {}
                    }
                }
            }
        }
    })
    .await;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let options = ConnectOptions::new(url)
        .ack_timeout(Duration::from_secs(1))
        .fail_fast_when_disconnected(fail_fast);
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, mut phase) = connect(
        options,
        static_test_credentials(),
        DelayedReconnect { delay: Duration::ZERO },
        tx,
        NoopLifecycle,
    )
    .expect("connect");
    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    client
        .subscribe(vec![Subscription::new("restore/flow", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    let _ = await_disconnected(&mut phase).await;
    if fail_fast {
        // Until the next CONNACK fail-fast refuses; from then on the publish is taken.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !client.link_up_for_test() {
            assert!(tokio::time::Instant::now() < deadline, "next connection up in time");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!client.is_connected(), "still restoring: not Connected yet");
    }

    client
        .publish("out/flow", "x")
        .qos(QoS::AtLeastOnce)
        .await
        .expect("the publish completes during the restore");
    assert!(!client.is_connected(), "not Connected before the restore is answered");
    publish_seen.notify_one();
    await_connected(&mut phase).await;
    assert!(suback_sent.load(Ordering::SeqCst), "Connected only after the SUBACK");

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// A connection that ends while its subscriptions are being restored never reports
/// `Connected` and counts as a failed connect, not a lost session; the next one restores them.
#[cfg(feature = "stats")]
#[tokio::test]
async fn a_connection_lost_during_the_restore_is_a_failed_connect() {
    use crate::client::Subscription;
    use crate::codec::QoS;
    use std::sync::atomic::{AtomicU32, Ordering};

    let sessions = Arc::new(AtomicU32::new(0));
    let port = spawn_broker_loop(move |mut framed_read, mut framed_write| {
        let session = sessions.fetch_add(1, Ordering::SeqCst) + 1;
        async move {
            if !accept_connect_send_connack(&mut framed_read, &mut framed_write).await {
                return;
            }
            match session {
                1 | 3 => grant_one_subscribe_then_drop(&mut framed_read, &mut framed_write).await,
                // Session 2 drops the client on its restore SUBSCRIBE.
                _ => {
                    while let Some(Ok((frame, _))) = framed_read.next().await {
                        if let DecodedFrame::Control(Packet::Subscribe(_)) = frame {
                            return;
                        }
                    }
                }
            }
            if session == 3 {
                // Stays up after granting the restore.
                while let Some(Ok(_)) = framed_read.next().await {}
            }
        }
    })
    .await;

    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (client, connection, mut phase) = connect(
        ConnectOptions::new(url),
        static_test_credentials(),
        DelayedReconnect { delay: Duration::ZERO },
        tx,
        NoopLifecycle,
    )
    .expect("connect");
    let run = tokio::spawn(connection.run());
    await_connected(&mut phase).await;
    client
        .subscribe(vec![Subscription::new("restore/lost", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    let _ = await_disconnected(&mut phase).await;
    await_connected(&mut phase).await;
    assert!(
        matches!(*phase.borrow(), SessionPhase::Connected { generation: 3, .. }),
        "the connection lost during the restore was never Connected: {:?}",
        *phase.borrow()
    );
    let stats = client.stats().connection;
    assert_eq!(
        (stats.connects, stats.connection_losses, stats.connect_failures),
        (2, 1, 1)
    );

    client.shutdown().await;
    let _ = timeout(Duration::from_secs(5), run).await;
}

/// A lifecycle hook that panics unwinds the driver: the session still reads as
/// `Disconnected`, and the hook is not called again while unwinding, where a second panic
/// would abort the process.
#[tokio::test]
async fn a_panicking_lifecycle_hook_is_not_called_again_while_unwinding() {
    struct PanickingHook;

    impl LifecycleHook for PanickingHook {
        fn on_lifecycle(&self, _phase: &SessionPhase) {
            panic!("the hook fails");
        }
    }

    let port = spawn_mock_broker().await;
    let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid url");
    let (tx, _rx) = flume::bounded::<InboundMessage>(4);
    let (_client, connection, phase) = connect(
        ConnectOptions::new(url),
        static_test_credentials(),
        NoReconnect,
        tx,
        PanickingHook,
    )
    .expect("connect wiring");

    let joined = timeout(Duration::from_secs(5), tokio::spawn(connection.run()))
        .await
        .expect("the driver ends");
    assert!(joined.is_err_and(|error| error.is_panic()), "the hook's panic");
    assert!(
        matches!(&*phase.borrow(), SessionPhase::Disconnected(_)),
        "{:?}",
        *phase.borrow()
    );
}
