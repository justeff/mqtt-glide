//! The `testing` helpers used the way an application test would use them.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use mqtt_glide::bytes::Bytes;
use mqtt_glide::testing::{AuthStep, FaultProxy, PubAck, TestBroker};
use mqtt_glide::{
    ClientBuilder, ClientError, ConnectError, ConnectionOutcome, Delivery, InboundMessage, MqttClient, Publish, QoS,
    SessionPhase, ShutdownError, StandardReconnectPolicy, Subscription, WillMessage,
};
use mqtt_glide::{ConnectAckReason, DisconnectReason, PublishAckReason, SubscribeAckReason, TransportError};
use tokio::sync::mpsc;

const WAIT: Duration = Duration::from_secs(2);
/// How long a test watches for something that must not happen; it proves nothing beyond it.
const QUIET: Duration = Duration::from_millis(300);

async fn client(url: &str, id: &str) -> (MqttClient, mpsc::Receiver<InboundMessage>) {
    let (tx, rx) = mpsc::channel(64);
    let client = ClientBuilder::new(url)
        .expect("url")
        .client_id(id)
        .expect("client id")
        .inbound_sink(tx)
        .reconnect(StandardReconnectPolicy::backoff(
            Duration::from_millis(20),
            Duration::from_millis(200),
        ))
        .connect()
        .await
        .expect("connect");
    (client, rx)
}

async fn next(rx: &mut mpsc::Receiver<InboundMessage>) -> InboundMessage {
    tokio::time::timeout(WAIT, rx.recv())
        .await
        .expect("message in time")
        .expect("channel open")
}

/// Waits up to `within` while `busy` holds, looking every 10 ms; panics with `what` after.
async fn wait_while(within: Duration, what: &str, mut busy: impl FnMut() -> bool) {
    tokio::time::timeout(within, async {
        while busy() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect(what);
}

#[tokio::test]
async fn records_what_the_application_publishes() {
    let broker = TestBroker::start().await.expect("broker");
    let (app, _rx) = client(&broker.url(), "app").await;

    app.publish("plant/line-1/state", "running")
        .qos(QoS::AtLeastOnce)
        .retain(true)
        .user_property("source", "test")
        .await
        .expect("publish");
    app.publish("plant/line-1/count", "7").await.expect("publish");

    let received = broker.wait_for_publishes(2, WAIT).await;
    assert_eq!(received.len(), 2);
    assert_eq!(received[0].client_id, "app");
    assert_eq!(&*received[0].topic, "plant/line-1/state");
    assert_eq!(&received[0].payload[..], b"running");
    assert_eq!((received[0].qos, received[0].retain), (QoS::AtLeastOnce, true));
    assert_eq!(&*received[0].properties.user_properties[0].value, "test");
    assert_eq!(received[1].qos, QoS::AtMostOnce);
    assert_eq!(broker.connected_clients(), ["app"]);
}

#[tokio::test]
async fn routes_between_clients_with_wildcards_retained_messages_and_no_local() {
    let broker = TestBroker::start().await.expect("broker");
    let (publisher, mut publisher_rx) = client(&broker.url(), "publisher").await;
    let (subscriber, mut subscriber_rx) = client(&broker.url(), "subscriber").await;

    publisher
        .publish("sensors/t1", "21.5")
        .retain(true)
        .await
        .expect("retained publish");
    broker.wait_for_publishes(1, WAIT).await;

    subscriber
        .subscribe([("sensors/+", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    let retained = next(&mut subscriber_rx).await;
    assert!(retained.retain, "stored value arrives flagged as retained");
    assert_eq!(&retained.payload[..], b"21.5");

    publisher
        .subscribe([Subscription::new("sensors/#", QoS::AtMostOnce).no_local(true)])
        .await
        .expect("subscribe");
    // The retained message for the publisher's own subscription, then nothing of its own.
    assert_eq!(&next(&mut publisher_rx).await.payload[..], b"21.5");
    publisher
        .publish("sensors/t2", "19.0")
        .qos(QoS::AtLeastOnce)
        .await
        .expect("publish");
    let live = next(&mut subscriber_rx).await;
    assert_eq!(
        (&*live.topic, live.retain, live.qos),
        ("sensors/t2", false, QoS::AtLeastOnce)
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), publisher_rx.recv())
            .await
            .is_err(),
        "No Local: the publisher does not get its own message"
    );
    assert_eq!(broker.subscriptions("subscriber"), ["sensors/+"]);
}

#[tokio::test]
async fn injects_messages_and_balances_shared_subscriptions() {
    let broker = TestBroker::start().await.expect("broker");
    let (a, mut a_rx) = client(&broker.url(), "worker-a").await;
    let (b, mut b_rx) = client(&broker.url(), "worker-b").await;
    for worker in [&a, &b] {
        worker
            .subscribe([("$share/workers/jobs", QoS::AtLeastOnce)])
            .await
            .expect("subscribe");
    }

    for job in 0..4 {
        broker.publish(Publish::new("jobs", format!("job-{job}")).qos(QoS::AtLeastOnce));
    }
    let mut got = [0, 0];
    let mut jobs = Vec::new();
    for _ in 0..4 {
        let job = tokio::time::timeout(WAIT, async {
            tokio::select! {
                Some(job) = a_rx.recv() => { got[0] += 1; job }
                Some(job) = b_rx.recv() => { got[1] += 1; job }
            }
        })
        .await
        .expect("job in time");
        jobs.push(String::from_utf8_lossy(&job.payload).into_owned());
    }
    jobs.sort();
    assert_eq!(jobs, ["job-0", "job-1", "job-2", "job-3"], "every job once");
    assert_eq!(got, [2, 2], "each job goes to exactly one worker, in turn");
}

/// A shutdown while the driver waits to reconnect is the last phase, not the loss before it.
#[tokio::test]
async fn a_shutdown_between_attempts_is_the_last_phase() {
    for drop_handle in [false, true] {
        let broker = TestBroker::start().await.expect("broker");
        let client = ClientBuilder::new(broker.url())
            .expect("url")
            .discard_inbound()
            .reconnect(StandardReconnectPolicy::backoff(
                Duration::from_secs(30),
                Duration::from_secs(30),
            ))
            .connect()
            .await
            .expect("connect");
        let mut phase = client.session_phase();
        broker.refuse_connections(Some(ConnectAckReason::ServerUnavailable));
        broker.drop_connections();
        phase
            .wait_for(|phase| matches!(phase, SessionPhase::Disconnected(ConnectionOutcome::Transport(_))))
            .await
            .expect("lost");
        let expected = if drop_handle {
            drop(client);
            ShutdownError::ClientDropped
        } else {
            client.shutdown().await;
            ShutdownError::Requested
        };
        tokio::time::timeout(WAIT, async { while phase.changed().await.is_ok() {} })
            .await
            .expect("the driver ends");
        assert!(
            matches!(&*phase.borrow(), SessionPhase::Disconnected(ConnectionOutcome::Shutdown(why)) if *why == expected),
            "{:?}",
            *phase.borrow()
        );
    }
}

/// The members of each shared subscription take turns, whatever other groups receive in between.
#[tokio::test]
async fn every_shared_group_takes_its_own_turns() {
    let broker = TestBroker::start().await.expect("broker");
    let mut members = Vec::new();
    for filter in ["$share/a/ta", "$share/a/ta", "$share/b/tb", "$share/b/tb"] {
        let received = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&received);
        let client = ClientBuilder::new(broker.url())
            .expect("url")
            .on_inbound(move |_| {
                count.fetch_add(1, Ordering::SeqCst);
            })
            .connect()
            .await
            .expect("connect");
        client.subscribe([(filter, QoS::AtLeastOnce)]).await.expect("subscribe");
        members.push((client, received));
    }
    for _ in 0..10 {
        broker.publish(Publish::new("ta", "x"));
        broker.publish(Publish::new("tb", "x"));
    }
    let counts = || -> Vec<usize> {
        members
            .iter()
            .map(|(_, received)| received.load(Ordering::SeqCst))
            .collect()
    };
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while counts().iter().sum::<usize>() < 20 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(counts(), [5, 5, 5, 5]);
}

/// Two filters under one share name are two shared subscriptions ([MQTT-4.8.2]): a message
/// matching both is delivered once to each, not once to the group.
#[tokio::test]
async fn one_share_name_with_two_filters_delivers_to_each() {
    let broker = TestBroker::start().await.expect("broker");
    let (a, mut a_rx) = client(&broker.url(), "share-hash").await;
    let (b, mut b_rx) = client(&broker.url(), "share-plus").await;
    a.subscribe([("$share/g/a/#", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    b.subscribe([("$share/g/a/+", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");

    broker.publish(Publish::new("a/b", "both").qos(QoS::AtLeastOnce));
    assert_eq!(&next(&mut a_rx).await.payload[..], b"both");
    assert_eq!(&next(&mut b_rx).await.payload[..], b"both");
}

/// The shutdown sequence of `examples/graceful_shutdown.rs`: a worker leaving a shared group
/// unsubscribes, shuts down, and its inbound channel ends once the driver has finished, while
/// the rest of the group takes over.
#[tokio::test]
async fn a_worker_leaving_a_shared_group_hands_over_and_its_channel_ends() {
    let broker = TestBroker::start().await.expect("broker");
    let (a, mut a_rx) = client(&broker.url(), "worker-a").await;
    let (b, mut b_rx) = client(&broker.url(), "worker-b").await;
    for worker in [&a, &b] {
        worker
            .subscribe([("$share/workers/jobs", QoS::AtLeastOnce)])
            .await
            .expect("subscribe");
    }

    a.unsubscribe(["$share/workers/jobs"]).await.expect("unsubscribe");
    a.shutdown().await;
    tokio::time::timeout(WAIT, async { while a_rx.recv().await.is_some() {} })
        .await
        .expect("the channel ends once the driver has finished");

    for job in 0..4 {
        broker.publish(Publish::new("jobs", format!("job-{job}")).qos(QoS::AtLeastOnce));
    }
    for _ in 0..4 {
        next(&mut b_rx).await;
    }
    assert_eq!(broker.connected_clients(), ["worker-b"]);
}

#[tokio::test]
async fn a_dropped_client_reconnects_resubscribes_and_its_will_goes_out() {
    let broker = TestBroker::start().await.expect("broker");
    let (observer, mut observer_rx) = client(&broker.url(), "observer").await;
    observer
        .subscribe([("status/#", QoS::AtMostOnce)])
        .await
        .expect("subscribe");

    let (tx, mut device_rx) = mpsc::channel(16);
    let device = ClientBuilder::new(broker.url())
        .expect("url")
        .client_id("device")
        .expect("client id")
        .will(WillMessage::new("status/device", "offline"))
        .inbound_sink(tx)
        .reconnect(StandardReconnectPolicy::backoff(
            Duration::from_millis(20),
            Duration::from_millis(200),
        ))
        .connect()
        .await
        .expect("connect");
    device
        .subscribe([("cmd/device", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");

    assert!(broker.drop_client("device"));
    let will = next(&mut observer_rx).await;
    assert_eq!((&*will.topic, &will.payload[..]), ("status/device", &b"offline"[..]));

    assert!(broker.wait_for_connects(3, WAIT).await, "the device reconnected");
    assert!(
        broker.wait_for_subscription("device", "cmd/device", WAIT).await,
        "subscription restored"
    );
    broker.publish(Publish::new("cmd/device", "reboot").qos(QoS::AtLeastOnce));
    assert_eq!(&next(&mut device_rx).await.payload[..], b"reboot");
}

/// A device whose Will says it went offline.
async fn device_with_a_will(broker: &TestBroker) -> (MqttClient, mpsc::Receiver<InboundMessage>) {
    let (tx, rx) = mpsc::channel(16);
    let device = ClientBuilder::new(broker.url())
        .expect("url")
        .client_id("device")
        .expect("client id")
        .will(WillMessage::new("status/device", "offline"))
        .inbound_sink(tx)
        .connect()
        .await
        .expect("connect");
    (device, rx)
}

/// The connection lives as long as a client handle (a clone, a `Requester`): dropping the last
/// one ends it like `shutdown()`, except that the broker publishes the Will, and the driver
/// does not reconnect.
#[tokio::test]
async fn dropping_the_last_handle_ends_the_connection_with_the_will() {
    use mqtt_glide::{ConnectionOutcome, SessionPhase, ShutdownError};

    let broker = TestBroker::start().await.expect("broker");
    let (observer, mut observer_rx) = client(&broker.url(), "observer").await;
    observer
        .subscribe([("status/#", QoS::AtMostOnce)])
        .await
        .expect("subscribe");
    let (device, mut device_rx) = device_with_a_will(&broker).await;
    let mut phase = device.session_phase();
    let requester = device.requester("reply/device").await.expect("requester");

    drop(device);
    tokio::time::sleep(QUIET).await;
    assert_eq!(
        broker.connected_clients(),
        ["device", "observer"],
        "the requester keeps it"
    );

    drop(requester);
    let will = next(&mut observer_rx).await;
    assert_eq!((&*will.topic, &will.payload[..]), ("status/device", &b"offline"[..]));
    let ended = tokio::time::timeout(WAIT, device_rx.recv())
        .await
        .expect("receiver ends");
    assert!(ended.is_none(), "{ended:?}");
    let ended = tokio::time::timeout(
        WAIT,
        phase.wait_for(|phase| matches!(phase, SessionPhase::Disconnected(_))),
    )
    .await
    .expect("phase in time")
    .expect("phase")
    .clone();
    assert_eq!(
        ended,
        SessionPhase::Disconnected(ConnectionOutcome::Shutdown(ShutdownError::ClientDropped))
    );
    tokio::time::timeout(WAIT, async {
        while broker.connected_clients() != ["observer"] {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the broker saw the device go");
    let connects = broker.connect_count();
    tokio::time::sleep(QUIET).await;
    assert_eq!(broker.connected_clients(), ["observer"]);
    assert_eq!(broker.connect_count(), connects, "no reconnect");
}

/// `shutdown()` ends the connection with DISCONNECT 0x00: the broker discards the Will
/// ([MQTT-3.14.4-3]).
#[tokio::test]
async fn shutdown_discards_the_will() {
    let broker = TestBroker::start().await.expect("broker");
    let (observer, mut observer_rx) = client(&broker.url(), "observer").await;
    observer
        .subscribe([("status/#", QoS::AtMostOnce)])
        .await
        .expect("subscribe");
    let (device, _device_rx) = device_with_a_will(&broker).await;

    device.shutdown().await;
    drop(device);
    let will = tokio::time::timeout(Duration::from_millis(500), observer_rx.recv()).await;
    assert!(will.is_err(), "{will:?}");
    assert_eq!(broker.connected_clients(), ["observer"]);
}

/// A broker that refuses a subscription after a reconnect (an ACL revoked meanwhile) leaves
/// the client connected and publishing; the client lists the refusal and gets the
/// subscription back on its own once the broker allows it again.
#[tokio::test]
async fn a_subscription_refused_after_reconnect_comes_back_when_allowed_again() {
    let broker = TestBroker::start().await.expect("broker");
    let (device, mut device_rx) = client(&broker.url(), "device").await;
    device
        .subscribe([("cmd/device", QoS::AtLeastOnce), ("cfg/device", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");

    broker.refuse_subscription("cmd/device", Some(SubscribeAckReason::NotAuthorized));
    broker.drop_connections();
    let mut refused = device.refused_subscriptions();
    let listed = tokio::time::timeout(WAIT, refused.wait_for(|list| !list.is_empty()))
        .await
        .expect("refusal listed")
        .expect("watch open")
        .clone();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        (&*listed[0].filter, listed[0].reason),
        ("cmd/device", SubscribeAckReason::NotAuthorized)
    );
    assert!(device.is_connected(), "a refused filter does not end the connection");
    assert!(broker.wait_for_subscription("device", "cfg/device", WAIT).await);
    device
        .publish("status/device", "online")
        .qos(QoS::AtLeastOnce)
        .await
        .expect("publishing keeps working");

    broker.refuse_subscription("cmd/device", None);
    // First retry after 2.5 to 5 s.
    assert!(
        broker
            .wait_for_subscription("device", "cmd/device", Duration::from_secs(8))
            .await,
        "retried on the same connection"
    );
    tokio::time::timeout(WAIT, refused.wait_for(|list| list.is_empty()))
        .await
        .expect("list empty again")
        .expect("watch open");
    assert_eq!(broker.connect_count(), 2, "no reconnect for the retry");
    broker.publish(Publish::new("cmd/device", "reboot").qos(QoS::AtLeastOnce));
    assert_eq!(&next(&mut device_rx).await.payload[..], b"reboot");
}

#[tokio::test]
async fn dropping_every_connection_makes_all_clients_reconnect() {
    let broker = TestBroker::start().await.expect("broker");
    let (_a, _a_rx) = client(&broker.url(), "a").await;
    let (_b, _b_rx) = client(&broker.url(), "b").await;
    broker.drop_connections();
    assert!(broker.wait_for_connects(4, WAIT).await, "both reconnected");
    wait_while(WAIT, "both connected again", || {
        broker.connected_clients() != ["a", "b"]
    })
    .await;
}

#[tokio::test]
async fn refusals_and_rejections_reach_the_application() {
    let broker = TestBroker::start().await.expect("broker");
    let (app, _rx) = client(&broker.url(), "app").await;

    broker.reject_publishes(Some(PublishAckReason::NotAuthorized));
    let error = app
        .publish("forbidden", "x")
        .qos(QoS::AtLeastOnce)
        .await
        .expect_err("rejected");
    match error.error {
        ClientError::PublishRejected(rejection) => assert_eq!(rejection.reason, PublishAckReason::NotAuthorized),
        other => panic!("expected PublishRejected, got {other:?}"),
    }
    assert!(broker.received().is_empty(), "a rejected publish is not recorded");

    broker.refuse_connections(Some(ConnectAckReason::ServerUnavailable));
    let refused = ClientBuilder::new(broker.url())
        .expect("url")
        .discard_inbound()
        .connect()
        .await;
    assert!(
        matches!(
            &refused,
            Err(ConnectError::Failed(ConnectionOutcome::Transport(
                TransportError::ConnectRefused {
                    reason: ConnectAckReason::ServerUnavailable,
                    ..
                }
            )))
        ),
        "a CONNACK refusal surfaces as a connect error with its reason code: {:?}",
        refused.err()
    );
}

#[tokio::test]
async fn fault_proxy_resets_connections_on_demand() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = FaultProxy::start(([127, 0, 0, 1], broker.port()).into())
        .await
        .expect("proxy");
    let (app, _rx) = client(&proxy.url(), "behind-proxy").await;
    app.publish("t", "before").qos(QoS::AtLeastOnce).await.expect("publish");

    proxy.reset_all();
    assert!(
        broker.wait_for_connects(2, WAIT).await,
        "client reconnected through the proxy"
    );
    app.publish("t", "after")
        .qos(QoS::AtLeastOnce)
        .await
        .expect("publish after reset");
    let payloads: Vec<_> = broker
        .wait_for_publishes(2, WAIT)
        .await
        .into_iter()
        .map(|publish| publish.payload)
        .collect();
    assert_eq!(payloads, ["before", "after"]);
    assert_eq!(proxy.accepted(), 2);
}

/// A second client with the same Client Identifier takes the session (0x8E). The first one
/// sees the typed reason and, with the standard policy, waits its long delay instead of
/// taking the session straight back.
#[tokio::test]
async fn a_client_whose_session_was_taken_over_does_not_take_it_back() {
    use mqtt_glide::{ConnectionOutcome, DisconnectReason, SessionPhase};

    let broker = TestBroker::start().await.expect("broker");
    // Reconnect delay 20 ms, long delay (taken after a takeover) 5 s.
    let first = ClientBuilder::new(broker.url())
        .expect("url")
        .client_id("vcom-dispatch")
        .expect("client id")
        .discard_inbound()
        .reconnect(StandardReconnectPolicy::backoff(
            Duration::from_millis(20),
            Duration::from_secs(5),
        ))
        .connect()
        .await
        .expect("connect");
    let mut phase = first.session_phase();
    let (second, _rx2) = client(&broker.url(), "vcom-dispatch").await;

    let outcome = tokio::time::timeout(WAIT, async {
        loop {
            if let SessionPhase::Disconnected(outcome) = phase.borrow_and_update().clone() {
                return outcome;
            }
            phase.changed().await.expect("phase");
        }
    })
    .await
    .expect("first client disconnected");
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

    // Without the long delay the first client is back within 20 ms and takes the session.
    tokio::time::sleep(QUIET).await;
    assert_eq!(broker.connect_count(), 2, "no immediate reconnect");
    assert!(second.is_connected());
}

async fn persistent_client(url: &str, id: &str) -> (MqttClient, mpsc::Receiver<InboundMessage>) {
    let (tx, rx) = mpsc::channel(64);
    let client = ClientBuilder::new(url)
        .expect("url")
        .client_id(id)
        .expect("client id")
        .inbound_sink(tx)
        .reconnect(StandardReconnectPolicy::backoff(
            Duration::from_millis(20),
            Duration::from_millis(200),
        ))
        .options(|options| options.clean_start(false).session_expiry_interval(60))
        .connect()
        .await
        .expect("connect");
    (client, rx)
}

/// A client with a session gets the QoS 1 messages that arrived while it was away, without
/// subscribing again; QoS 0 ones are not kept.
#[tokio::test]
async fn a_resumed_session_receives_what_arrived_while_away() {
    let broker = TestBroker::start().await.expect("broker");
    let (worker, mut inbox) = persistent_client(&broker.url(), "worker").await;
    worker
        .subscribe([("jobs/#", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");

    broker.refuse_connections(Some(ConnectAckReason::ServerUnavailable));
    broker.drop_client("worker");
    assert!(broker.has_session("worker"));
    broker.publish(Publish::new("jobs/1", "kept").qos(QoS::AtLeastOnce));
    broker.publish(Publish::new("jobs/2", "not kept"));
    broker.refuse_connections(None);

    let message = next(&mut inbox).await;
    assert_eq!((&*message.topic, &message.payload[..]), ("jobs/1", &b"kept"[..]));
    assert!(
        tokio::time::timeout(Duration::from_millis(200), inbox.recv())
            .await
            .is_err(),
        "a QoS 0 message is not kept for an absent client"
    );
    assert_eq!(broker.subscriptions("worker"), ["jobs/#"], "restored with the session");
}

/// A resend the broker refuses says nothing about the first transmission, which it may have
/// delivered: the publish fails as `Delivery::Unknown`, not `Rejected`.
#[tokio::test]
async fn a_refused_resend_may_have_been_delivered() {
    let broker = TestBroker::start().await.expect("broker");
    let (dispatcher, _rx) = persistent_client(&broker.url(), "dispatcher").await;

    broker.withhold_pubacks(true);
    let completion = dispatcher
        .publish("vehicle/1/cmd", "unlock")
        .qos(QoS::AtLeastOnce)
        .ack_timeout(None)
        .start()
        .await
        .expect("queued");
    assert_eq!(broker.wait_for_publishes(1, WAIT).await.len(), 1);

    broker.withhold_pubacks(false);
    broker.ack_publishes(|_| PubAck::new(PublishAckReason::QuotaExceeded));
    broker.drop_client("dispatcher");
    let error = tokio::time::timeout(WAIT, completion.wait_for(None))
        .await
        .expect("answered after the resend")
        .expect_err("refused");
    assert_eq!(error.delivery, Delivery::Unknown);
    assert!(error.may_have_been_delivered());
    assert!(matches!(error.error, ClientError::PublishRejected(_)), "{error:?}");
}

/// A PUBACK lost on the way: the client resends the publish with DUP into its resumed
/// session, and the broker sees it twice.
#[tokio::test]
async fn a_publish_whose_puback_was_lost_is_resent_with_dup() {
    let broker = TestBroker::start().await.expect("broker");
    let (dispatcher, _rx) = persistent_client(&broker.url(), "dispatcher").await;

    broker.withhold_pubacks(true);
    let completion = dispatcher
        .publish("vehicle/1/cmd", "unlock")
        .qos(QoS::AtLeastOnce)
        .ack_timeout(None)
        .start()
        .await
        .expect("queued");
    assert_eq!(broker.wait_for_publishes(1, WAIT).await.len(), 1);

    broker.withhold_pubacks(false);
    broker.drop_client("dispatcher");
    let response = tokio::time::timeout(WAIT, completion.wait_for(None))
        .await
        .expect("acknowledged after the resend")
        .expect("accepted");
    assert!(response.resent());
    let received = broker.received();
    assert_eq!(received.len(), 2, "the broker got it twice");
    assert_eq!((received[0].dup, received[1].dup), (false, true));
    assert_eq!(received[0].payload, received[1].payload);
}

/// Without a Session Expiry Interval the session ends with the connection; Clean Start
/// discards a kept one.
#[tokio::test]
async fn sessions_end_without_expiry_or_with_clean_start() {
    let broker = TestBroker::start().await.expect("broker");
    let (_plain, _rx) = client(&broker.url(), "plain").await;
    broker.drop_client("plain");
    assert!(!broker.has_session("plain"));

    let (persistent, _rx) = persistent_client(&broker.url(), "fresh").await;
    persistent
        .subscribe([("a/#", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    persistent.shutdown().await;
    tokio::time::timeout(WAIT, async {
        while !broker.has_session("fresh") {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("session kept after a clean DISCONNECT");
    let (_restarted, _rx) = client(&broker.url(), "fresh").await;
    assert!(
        broker.subscriptions("fresh").is_empty(),
        "Clean Start dropped the session"
    );
}

/// The builder reconnects by default, while a broker that is not there at all still fails the
/// first connect at once instead of being retried behind the caller's back.
#[tokio::test]
async fn the_builder_reconnects_by_default_but_fails_the_first_connect_at_once() {
    let broker = TestBroker::start().await.expect("broker");
    let client = ClientBuilder::new(broker.url())
        .expect("url")
        .discard_inbound()
        .connect()
        .await
        .expect("connect");
    broker.drop_connections();
    assert!(
        broker.wait_for_connects(2, WAIT).await,
        "reconnected after the default delay"
    );
    client.shutdown().await;

    let port = broker.port();
    drop(broker);
    let started = std::time::Instant::now();
    let refused = ClientBuilder::new(format!("mqtt://127.0.0.1:{port}"))
        .expect("url")
        .discard_inbound()
        .connect()
        .await;
    assert!(
        matches!(
            &refused,
            Err(ConnectError::Failed(ConnectionOutcome::Transport(TransportError::Connection(failure))))
                if failure.kind() == Some(std::io::ErrorKind::ConnectionRefused)
        ),
        "the I/O error's kind is kept: {:?}",
        refused.err()
    );
    assert!(started.elapsed() < Duration::from_millis(500), "no retry before Err");
}

/// Response Information comes only when asked for, and a requester can build on it.
#[tokio::test]
async fn response_information_is_a_prefix_for_response_topics() {
    use mqtt_glide::SessionPhase;

    let broker = TestBroker::start().await.expect("broker");
    let response_information = |client: &MqttClient| match &*client.session_phase().borrow() {
        SessionPhase::Connected { session, .. } => session.response_information.clone(),
        other => panic!("not connected: {other:?}"),
    };

    let (plain, _rx) = client(&broker.url(), "plain").await;
    assert_eq!(response_information(&plain), None);

    let (responder, mut responder_rx) = client(&broker.url(), "responder").await;
    responder
        .subscribe([("service/time", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    let (tx, _rx) = mpsc::channel(8);
    let asking = ClientBuilder::new(broker.url())
        .expect("url")
        .client_id("asking")
        .expect("client id")
        .options(|options| options.request_response_information(true))
        .inbound_sink(tx)
        .connect()
        .await
        .expect("connect");
    let prefix = response_information(&asking).expect("Response Information");
    assert_eq!(&*prefix, "responses/asking");

    let requester = asking.requester(format!("{prefix}/time")).await.expect("requester");
    let request = tokio::spawn(async move { requester.request("service/time", "now?").await });
    let incoming = next(&mut responder_rx).await;
    assert_eq!(
        incoming.properties.response_topic.as_deref(),
        Some("responses/asking/time")
    );
    responder
        .send(Publish::reply_to(&incoming, "noon").expect("reply"))
        .await
        .expect("reply");
    let response = request.await.expect("join").expect("response");
    assert_eq!(&response.payload[..], b"noon");
}

/// `Duration::MAX` means "wait as long as it takes" for the `wait_for_*` helpers, not an
/// overflowing deadline.
#[tokio::test]
async fn wait_helpers_take_an_endless_timeout() {
    let broker = TestBroker::start().await.expect("broker");
    let (client, _rx) = client(&broker.url(), "patient").await;
    client
        .subscribe([("endless/#", QoS::AtMostOnce)])
        .await
        .expect("subscribe");
    client.publish("endless/t", "x").await.expect("publish");
    assert_eq!(broker.wait_for_publishes(1, Duration::MAX).await.len(), 1);
    assert!(broker.wait_for_connects(1, Duration::MAX).await);
    assert!(
        broker
            .wait_for_subscription("patient", "endless/#", Duration::MAX)
            .await
    );
}

/// A shared subscription cannot be a response topic (responses go to the topic itself, the
/// subscription to the topic after the group), and a requester closed through one clone fails
/// a request on another at once instead of publishing it and waiting out the timeout.
#[tokio::test]
async fn requester_refuses_shared_topics_and_requests_after_close() {
    let broker = TestBroker::start().await.expect("broker");
    let (asking, _rx) = client(&broker.url(), "asking").await;
    let refused = asking.requester("$share/group/replies").await.expect_err("shared");
    assert!(matches!(refused, ClientError::Invalid(_)), "{refused:?}");

    let requester = asking.requester("replies/closed").await.expect("requester");
    let clone = requester.clone();
    requester.close().await.expect("close");
    let failed = tokio::time::timeout(
        Duration::from_secs(1),
        clone.request("service/echo", "ping").timeout(Duration::from_secs(30)),
    )
    .await
    .expect("fails at once")
    .expect_err("closed");
    assert!(matches!(failed, ClientError::Invalid(_)), "{failed:?}");
}

/// A request waiting for its response ends with `ShuttingDown` once `shutdown()` stopped the
/// driver, not after its timeout: nothing would route the response any more.
#[tokio::test]
async fn a_waiting_request_ends_when_the_driver_shuts_down() {
    let broker = TestBroker::start().await.expect("broker");
    let (asking, _rx) = client(&broker.url(), "asking").await;
    let requester = asking.requester("replies/nobody").await.expect("requester");
    let request = tokio::spawn(async move {
        requester
            .request("service/silent", "ping")
            .timeout(Duration::from_secs(30))
            .await
    });
    let sent = broker.wait_for_publishes(1, Duration::from_secs(5)).await;
    assert_eq!(sent.len(), 1, "request sent");
    asking.shutdown().await;
    let failed = tokio::time::timeout(Duration::from_secs(5), request)
        .await
        .expect("ends with the driver, not after 30 s")
        .expect("task")
        .expect_err("no response");
    assert_eq!(failed, ClientError::ShuttingDown);
}

/// A response that arrived counts even when the request's own PUBACK never does: the caller
/// would otherwise ask again for what was already answered.
#[tokio::test]
async fn a_response_wins_over_a_missing_puback() {
    let broker = TestBroker::start().await.expect("broker");
    let (service, mut requests) = client(&broker.url(), "service").await;
    service
        .subscribe([("service/echo", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    let asking = ClientBuilder::new(broker.url())
        .expect("url")
        .options(|options| options.ack_timeout(Duration::from_millis(500)))
        .discard_inbound()
        .connect()
        .await
        .expect("connect");
    let requester = asking.requester("replies/unacknowledged").await.expect("requester");

    broker.withhold_pubacks(true);
    let answering = async {
        let request = next(&mut requests).await;
        let reply = Publish::reply_to(&request, "pong").expect("response topic");
        service.send(reply).await.expect("reply");
    };
    let asked = requester.request("service/echo", "ping").qos(QoS::AtLeastOnce);
    let (response, ()) = tokio::join!(asked.send(), answering);
    assert_eq!(response.expect("the response arrived").payload, "pong");
}

/// A broker that refuses the response topic's SUBSCRIBE or UNSUBSCRIBE says so with its reason
/// code. After a refused close the subscription remains: the responses that keep coming reach
/// the inbound sink, and the client can unsubscribe once the broker lets it.
#[tokio::test]
async fn a_refused_response_topic_subscribe_or_unsubscribe_is_reported() {
    use mqtt_glide::UnsubscribeAckReason;

    let broker = TestBroker::start().await.expect("broker");
    let (asking, mut asking_rx) = client(&broker.url(), "asking").await;
    broker.refuse_subscription("replies/denied", Some(SubscribeAckReason::NotAuthorized));
    let refused = asking.requester("replies/denied").await.expect_err("refused");
    assert!(
        matches!(
            &refused,
            ClientError::SubscribeRefused(refusal)
                if refusal.filter == "replies/denied" && refusal.reason == SubscribeAckReason::NotAuthorized
        ),
        "{refused:?}"
    );

    let requester = asking.requester("replies/kept").await.expect("requester");
    broker.refuse_unsubscribe("replies/kept", Some(UnsubscribeAckReason::NotAuthorized));
    let refused = requester.close().await.expect_err("refused");
    assert!(
        matches!(
            refused,
            ClientError::UnsubscribeRefused {
                reason: UnsubscribeAckReason::NotAuthorized,
                ..
            }
        ),
        "{refused:?}"
    );
    assert_eq!(broker.subscriptions("asking"), ["replies/kept"]);
    broker.publish(Publish::new("replies/kept", "late").correlation_data("c-1"));
    assert_eq!(&next(&mut asking_rx).await.payload[..], b"late");

    broker.refuse_unsubscribe("replies/kept", None);
    let response = asking.unsubscribe(["replies/kept"]).await.expect("unsubscribe");
    assert!(response.iter().all(|reason| reason.is_success()), "{response:?}");
    assert!(broker.subscriptions("asking").is_empty());
}

/// Closing every clone of one requester gives the response topic back once: another requester
/// the client made for the same topic keeps its route and subscription.
#[tokio::test]
async fn closing_clones_of_a_requester_leaves_another_requester_working() {
    let broker = TestBroker::start().await.expect("broker");
    let (responder, mut responder_rx) = client(&broker.url(), "responder").await;
    responder
        .subscribe([("service/echo", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    let (asking, _rx) = client(&broker.url(), "asking").await;
    let first = asking.requester("replies/shared").await.expect("first requester");
    let second = asking.requester("replies/shared").await.expect("second requester");
    let clone = first.clone();
    first.close().await.expect("close");
    clone.close().await.expect("close the clone");

    let request = tokio::spawn(async move { second.request("service/echo", "ping").await });
    let incoming = next(&mut responder_rx).await;
    responder
        .send(Publish::reply_to(&incoming, "pong").expect("reply"))
        .await
        .expect("reply");
    let response = request
        .await
        .expect("join")
        .expect("the second requester still gets it");
    assert_eq!(&response.payload[..], b"pong");
}

/// Closing a clone of a requester another clone closed does nothing, also after `shutdown()`.
#[tokio::test]
async fn closing_a_closed_requesters_clone_after_shutdown_succeeds() {
    let broker = TestBroker::start().await.expect("broker");
    let (asking, _rx) = client(&broker.url(), "asking").await;
    let requester = asking.requester("replies/closed").await.expect("requester");
    let clone = requester.clone();
    requester.close().await.expect("close");
    asking.shutdown().await;
    clone.close().await.expect("already closed: nothing to do");
}

/// A requester dropped without `close()` gives its response topic back once its last clone
/// is gone: the client unsubscribes, and messages on the topic reach the inbound sink again
/// instead of being swallowed. Another requester for the same topic keeps it.
#[tokio::test]
async fn dropping_the_last_clone_of_a_requester_unsubscribes() {
    let broker = TestBroker::start().await.expect("broker");
    let (asking, mut asking_rx) = client(&broker.url(), "asking").await;
    let first = asking.requester("replies/dropped").await.expect("first");
    let second = asking.requester("replies/dropped").await.expect("second");
    drop((first.clone(), first));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        broker.subscriptions("asking"),
        ["replies/dropped"],
        "the second one uses it"
    );

    drop(second);
    wait_while(Duration::from_secs(5), "unsubscribed", || {
        !broker.subscriptions("asking").is_empty()
    })
    .await;
    asking
        .subscribe([("replies/dropped", QoS::AtMostOnce)])
        .await
        .expect("subscribe");
    broker.publish(Publish::new("replies/dropped", "free").correlation_data("c-1"));
    assert_eq!(&next(&mut asking_rx).await.payload[..], b"free", "no longer swallowed");
}

/// Requesters on different topics subscribe side by side: many at once on a slow link would else
/// wait for each other's round trips until their timeout.
#[tokio::test]
async fn requesters_on_different_topics_do_not_wait_for_each_other() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = FaultProxy::start(([127, 0, 0, 1], broker.port()).into())
        .await
        .expect("proxy");
    let asking = ClientBuilder::new(proxy.url())
        .expect("url")
        .discard_inbound()
        .options(|options| options.ack_timeout(Duration::from_secs(1)))
        .connect()
        .await
        .expect("connect");
    proxy.set_latency(Duration::from_millis(100));
    let topics: Vec<String> = (0..20).map(|i| format!("replies/{i}")).collect();
    let made = futures_util::future::join_all(topics.iter().map(|topic| asking.requester(topic.as_str()))).await;
    for requester in made {
        requester.expect("a prompt broker answers all of them");
    }
}

/// A requester dropped during an outage unsubscribes once the connection is back, also with
/// `fail_fast_when_disconnected`: its topic would else be restored on every reconnect and its
/// messages reach the inbound sink.
#[tokio::test]
async fn a_requester_dropped_during_an_outage_unsubscribes_with_fail_fast() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = FaultProxy::start(([127, 0, 0, 1], broker.port()).into())
        .await
        .expect("proxy");
    let asking = ClientBuilder::new(proxy.url())
        .expect("url")
        .client_id("asking")
        .expect("client id")
        .discard_inbound()
        .options(|options| options.fail_fast_when_disconnected(true))
        .reconnect(StandardReconnectPolicy::backoff(
            Duration::from_millis(20),
            Duration::from_millis(200),
        ))
        .connect()
        .await
        .expect("connect");
    let requester = asking.requester("replies/dropped").await.expect("requester");
    proxy.set_refusing(true);
    proxy.reset_all();
    wait_while(WAIT, "disconnected", || asking.is_connected()).await;
    drop(requester);
    tokio::time::sleep(Duration::from_millis(50)).await;
    proxy.set_refusing(false);
    wait_while(WAIT, "connected", || !asking.is_connected()).await;
    wait_while(WAIT, "unsubscribed", || !broker.subscriptions("asking").is_empty()).await;
}

/// A requester whose last clone is dropped in a runtime that then goes away unrun still
/// stops swallowing its topic: messages on it reach the inbound sink.
#[tokio::test]
async fn a_requester_dropped_in_a_runtime_that_ends_gives_its_topic_back() {
    let broker = TestBroker::start().await.expect("broker");
    let (asking, mut asking_rx) = client(&broker.url(), "asking").await;
    let requester = asking.requester("replies/orphan").await.expect("requester");
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread().build().expect("runtime");
        runtime.block_on(async move { drop(requester) });
    })
    .join()
    .expect("thread");

    broker.publish(Publish::new("replies/orphan", "free").correlation_data("c-1"));
    assert_eq!(&next(&mut asking_rx).await.payload[..], b"free", "not swallowed");
}

/// With `fail_fast_when_disconnected`, a requester asked for while the link is down fails at
/// once, also while a dropped requester's UNSUBSCRIBE waits for the link.
#[tokio::test]
async fn a_requester_asked_for_while_disconnected_fails_fast() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = FaultProxy::start(format!("127.0.0.1:{}", broker.port()).parse().expect("addr"))
        .await
        .expect("proxy");
    let (tx, _rx) = mpsc::channel(64);
    let asking = ClientBuilder::new(proxy.url())
        .expect("url")
        .client_id("asking")
        .expect("client id")
        .inbound_sink(tx)
        .options(|options| options.fail_fast_when_disconnected(true))
        .connect()
        .await
        .expect("connect");
    let dropped = asking.requester("replies/dropped").await.expect("requester");

    proxy.set_refusing(true);
    proxy.reset_all();
    wait_while(WAIT, "disconnected", || asking.is_connected()).await;
    drop(dropped);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let asked = tokio::time::timeout(Duration::from_secs(1), asking.requester("replies/other")).await;
    assert!(matches!(asked, Ok(Err(ClientError::NotConnected))), "{asked:?}");
}

/// A `close()` given up while it waits for another requester's SUBSCRIBE leaves the topic to
/// the drop, which still gives it back.
#[tokio::test]
async fn a_close_given_up_while_waiting_still_gives_the_topic_back() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = FaultProxy::start(format!("127.0.0.1:{}", broker.port()).parse().expect("addr"))
        .await
        .expect("proxy");
    let (asking, _rx) = client(&proxy.url(), "asking").await;
    let first = asking.requester("replies/first").await.expect("first");

    proxy.set_stalled(true);
    let second = tokio::spawn({
        let asking = asking.clone();
        async move { asking.requester("replies/second").await }
    });
    // It takes the lock at once, then waits for the SUBACK the stalled proxy holds back.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let given_up = tokio::time::timeout(Duration::from_millis(100), first.close()).await;
    assert!(given_up.is_err(), "waited behind the second SUBSCRIBE");
    proxy.set_stalled(false);
    let _second = second.await.expect("task").expect("second");

    tokio::time::timeout(WAIT, async {
        while broker.subscriptions("asking") != ["replies/second"] {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the first topic given back: {:?}", broker.subscriptions("asking")));
}

/// A requester dropped while another one for the same topic is being made, which is then
/// given up: the last use of the topic goes with the given-up one, and the drop still
/// unsubscribes.
#[tokio::test]
async fn a_requester_dropped_while_another_is_given_up_still_unsubscribes() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = FaultProxy::start(format!("127.0.0.1:{}", broker.port()).parse().expect("addr"))
        .await
        .expect("proxy");
    let (asking, _rx) = client(&proxy.url(), "asking").await;
    let first = asking.requester("replies/shared").await.expect("first");

    proxy.set_stalled(true);
    let second = tokio::spawn({
        let asking = asking.clone();
        async move { tokio::time::timeout(Duration::from_millis(200), asking.requester("replies/shared")).await }
    });
    // It takes the topic and the lock at once, then waits for the SUBACK the proxy holds back.
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(first);
    assert!(second.await.expect("task").is_err(), "given up");
    proxy.set_stalled(false);

    tokio::time::timeout(WAIT, async {
        while !broker.subscriptions("asking").is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the topic given back: {:?}", broker.subscriptions("asking")));
}

/// A client whose broker gets `ack_stall_timeout` 1 s (and `ack_timeout` below it).
async fn watched_client(url: &str, id: &str, resumable: bool) -> MqttClient {
    let (tx, _rx) = mpsc::channel(64);
    ClientBuilder::new(url)
        .expect("url")
        .client_id(id)
        .expect("client id")
        .inbound_sink(tx)
        .reconnect(StandardReconnectPolicy::backoff(
            Duration::from_millis(20),
            Duration::from_millis(20),
        ))
        .options(|options| {
            let options = options
                .ack_timeout(Duration::from_millis(500))
                .ack_stall_timeout(Some(Duration::from_secs(1)));
            if resumable {
                options.clean_start(false).session_expiry_interval(60)
            } else {
                options
            }
        })
        .connect()
        .await
        .expect("connect")
}

/// A broker that keeps the connection up but never acknowledges a publish: the client ends
/// the connection after the ack stall timeout (between 1 and 1.5 s here) as unresponsive, and
/// the caller who would have waited for ever learns that the connection was lost.
#[tokio::test]
async fn a_broker_that_drops_a_publish_is_left_after_the_ack_stall_timeout() {
    use mqtt_glide::{Awaited, ConnectionOutcome, SessionPhase};

    let broker = TestBroker::start().await.expect("broker");
    let client = watched_client(&broker.url(), "dropped", false).await;
    let mut phase = client.session_phase();
    broker.withhold_pubacks(true);
    let started = tokio::time::Instant::now();
    let completion = client
        .publish("t", "x")
        .qos(QoS::AtLeastOnce)
        .ack_timeout(None)
        .start()
        .await
        .expect("queued");
    let ended = tokio::time::timeout(Duration::from_secs(5), completion.wait_for(None))
        .await
        .expect("answered");
    assert!(
        matches!(ended, Err(ref error) if error.error == ClientError::ConnectionLost),
        "{ended:?}"
    );
    let waited = started.elapsed();
    assert!(
        (Duration::from_millis(900)..Duration::from_millis(2500)).contains(&waited),
        "{waited:?}"
    );
    let outcome = phase
        .wait_for(|phase| matches!(phase, SessionPhase::Disconnected(_)))
        .await
        .expect("phase")
        .clone();
    assert!(
        matches!(
            outcome,
            SessionPhase::Disconnected(ConnectionOutcome::Transport(TransportError::Unresponsive {
                awaited: Awaited::PubAck,
                ..
            }))
        ),
        "{outcome:?}"
    );
}

/// In a resumed session the publish is resent after the stall ([MQTT-4.4.0-1]), and a broker
/// that drops it on three connections in a row gets it no more: the caller learns it was given
/// up, maybe delivered.
#[tokio::test]
async fn a_publish_left_unanswered_on_three_connections_is_given_up() {
    let broker = TestBroker::start().await.expect("broker");
    let client = watched_client(&broker.url(), "poisoned", true).await;
    broker.withhold_pubacks(true);
    let completion = client
        .publish("t", "x")
        .qos(QoS::AtLeastOnce)
        .ack_timeout(None)
        .start()
        .await
        .expect("queued");
    let given_up = tokio::time::timeout(Duration::from_secs(8), completion.wait_for(None))
        .await
        .expect("answered");
    let error = given_up.expect_err("given up");
    assert_eq!(error.error, ClientError::PublishUnanswered);
    assert!(error.may_have_been_delivered());
    let received = broker.received();
    assert_eq!(received.len(), 3, "sent on three connections");
    assert_eq!(
        received.iter().map(|publish| publish.dup).collect::<Vec<_>>(),
        [false, true, true]
    );
}

/// A read task held up by the application's own inline handler is no unresponsive broker:
/// the PUBACK waits unread in the socket while the handler blocks, and the ack watchdog does
/// not end the connection over it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocking_inline_handler_is_not_blamed_on_the_broker() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let broker = TestBroker::start().await.expect("broker");
    let handling = Arc::new(AtomicBool::new(false));
    let handler_flag = Arc::clone(&handling);
    let client = ClientBuilder::new(broker.url())
        .expect("url")
        .client_id("inline")
        .expect("client id")
        .on_inbound(move |message: InboundMessage| {
            if &*message.topic == "slow/work" {
                handler_flag.store(true, Ordering::Release);
                std::thread::sleep(Duration::from_millis(2_600));
            }
        })
        .options(|options| {
            options
                .ack_timeout(Duration::from_millis(500))
                .ack_stall_timeout(Some(Duration::from_secs(1)))
        })
        .connect()
        .await
        .expect("connect");
    client
        .subscribe([("slow/#", QoS::AtMostOnce)])
        .await
        .expect("subscribe");

    broker.publish(Publish::new("slow/work", "x"));
    // The read task is in the handler now (another worker polls this).
    tokio::time::timeout(WAIT, async {
        while !handling.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("handler entered");
    let answered = client.publish("out", "y").qos(QoS::AtLeastOnce).ack_timeout(None).await;
    assert!(answered.is_ok(), "{answered:?}");
    assert_eq!(broker.connect_count(), 1, "the connection stayed");
}

/// The broker keeps to the client's Receive Maximum ([MQTT-3.3.4-9]): with 2, a third QoS 1
/// delivery waits until a PUBACK makes room.
#[tokio::test]
async fn the_broker_keeps_to_the_clients_receive_maximum() {
    use std::num::NonZeroU16;

    use futures_util::{SinkExt, StreamExt};
    use mqtt_glide::SubscriptionOptions;
    use mqtt_glide::codec::{Connect, DecodedFrame, Packet, PublishAck, Subscribe, V5Codec};
    use tokio_util::codec::{FramedRead, FramedWrite};

    let broker = TestBroker::start().await.expect("broker");
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", broker.port()))
        .await
        .expect("connect");
    let (read, write) = stream.into_split();
    let mut read = FramedRead::new(read, V5Codec::with_max_packet_size(0));
    let mut write = FramedWrite::new(write, V5Codec::with_max_packet_size(0));
    let mut next_frame = async || {
        tokio::time::timeout(Duration::from_millis(300), read.next())
            .await
            .ok()
            .flatten()
            .map(|frame| frame.expect("decode").0)
    };
    let connect = Connect {
        clean_start: true,
        client_id: "slow".into(),
        receive_max: NonZeroU16::new(2),
        ..Connect::default()
    };
    write.send(Packet::Connect(Box::new(connect))).await.expect("CONNECT");
    assert!(matches!(
        next_frame().await,
        Some(DecodedFrame::Control(Packet::ConnectAck(_)))
    ));
    let subscribe = Subscribe {
        packet_id: NonZeroU16::new(1).expect("id"),
        id: None,
        user_properties: Vec::new(),
        topic_filters: vec![(
            "rm/#".into(),
            SubscriptionOptions {
                qos: QoS::AtLeastOnce,
                ..SubscriptionOptions::default()
            },
        )],
    };
    write.send(Packet::Subscribe(subscribe)).await.expect("SUBSCRIBE");
    assert!(matches!(
        next_frame().await,
        Some(DecodedFrame::Control(Packet::SubscribeAck(_)))
    ));

    for n in 0..4 {
        broker.publish(Publish::new("rm/t", format!("{n}")).qos(QoS::AtLeastOnce));
    }
    let mut ids = Vec::new();
    while let Some(DecodedFrame::Publish(publish)) = next_frame().await {
        ids.push(publish.meta.packet_id.expect("QoS 1"));
    }
    assert_eq!(ids.len(), 2, "two deliveries before a PUBACK");
    write
        .send(Packet::PublishAck(PublishAck {
            packet_id: ids[0],
            ..PublishAck::default()
        }))
        .await
        .expect("PUBACK");
    let third = next_frame().await;
    assert!(matches!(third, Some(DecodedFrame::Publish(_))), "{third:?}");
    assert!(next_frame().await.is_none(), "still two unacknowledged");
}

/// A raw MQTT 5 connection to `broker`, for what the client never does.
struct Raw {
    read: tokio_util::codec::FramedRead<tokio::net::tcp::OwnedReadHalf, mqtt_glide::codec::V5Codec>,
    write: tokio_util::codec::FramedWrite<tokio::net::tcp::OwnedWriteHalf, mqtt_glide::codec::V5Codec>,
}

impl Raw {
    async fn connect(
        broker: &TestBroker,
        connect: mqtt_glide::codec::Connect,
    ) -> (Self, mqtt_glide::codec::ConnectAck) {
        use mqtt_glide::codec::{DecodedFrame, Packet};

        let mut raw = Self::open(broker, connect).await;
        match raw.next().await {
            Some(DecodedFrame::Control(Packet::ConnectAck(ack))) => (raw, *ack),
            other => panic!("expected CONNACK, got {other:?}"),
        }
    }

    /// Sends `connect` and leaves the answer unread.
    async fn open(broker: &TestBroker, connect: mqtt_glide::codec::Connect) -> Self {
        use mqtt_glide::codec::{Packet, V5Codec};

        let stream = tokio::net::TcpStream::connect(("127.0.0.1", broker.port()))
            .await
            .expect("connect");
        let (read, write) = stream.into_split();
        let mut raw = Self {
            read: tokio_util::codec::FramedRead::new(read, V5Codec::with_max_packet_size(0)),
            write: tokio_util::codec::FramedWrite::new(write, V5Codec::with_max_packet_size(0)),
        };
        raw.send(Packet::Connect(Box::new(connect))).await;
        raw
    }

    /// The next frame within 300 ms.
    async fn next(&mut self) -> Option<mqtt_glide::codec::DecodedFrame> {
        use futures_util::StreamExt;

        tokio::time::timeout(Duration::from_millis(300), self.read.next())
            .await
            .ok()
            .flatten()
            .map(|frame| frame.expect("decode").0)
    }

    async fn send(&mut self, packet: mqtt_glide::codec::Packet) {
        use futures_util::SinkExt;

        self.write.send(packet).await.expect("send");
    }

    async fn subscribe_qos1(&mut self, filter: &str) {
        use mqtt_glide::SubscriptionOptions;
        use mqtt_glide::codec::{DecodedFrame, Packet, Subscribe};

        self.send(Packet::Subscribe(Subscribe {
            packet_id: std::num::NonZeroU16::MIN,
            id: None,
            user_properties: Vec::new(),
            topic_filters: vec![(
                filter.into(),
                SubscriptionOptions {
                    qos: QoS::AtLeastOnce,
                    ..SubscriptionOptions::default()
                },
            )],
        }))
        .await;
        assert!(matches!(
            self.next().await,
            Some(DecodedFrame::Control(Packet::SubscribeAck(_)))
        ));
    }

    /// The payloads of the PUBLISHes that come before a quiet 300 ms, with their Packet
    /// Identifiers and DUP flags.
    async fn publishes(&mut self) -> Vec<(std::num::NonZeroU16, bool, String)> {
        let mut seen = Vec::new();
        while let Some(mqtt_glide::codec::DecodedFrame::Publish(publish)) = self.next().await {
            seen.push((
                publish.meta.packet_id.expect("QoS 1"),
                publish.meta.dup,
                String::from_utf8_lossy(&publish.message.payload).into_owned(),
            ));
        }
        seen
    }
}

/// A resumed session's unacknowledged deliveries go out again within the new connection's
/// Receive Maximum and Maximum Packet Size: one that no longer fits is dropped as a new one
/// would be.
#[tokio::test]
async fn a_resumed_session_replays_within_the_new_limits() {
    use std::num::{NonZeroU16, NonZeroU32};

    use mqtt_glide::codec::{Connect, Packet, PublishAck};

    let broker = TestBroker::start().await.expect("broker");
    let first = Connect {
        clean_start: true,
        client_id: "resumer".into(),
        session_expiry_interval: 60,
        ..Connect::default()
    };
    let (mut raw, _) = Raw::connect(&broker, first).await;
    raw.subscribe_qos1("replay/#").await;
    for payload in ["0".to_owned(), "1".to_owned(), "x".repeat(200), "3".to_owned()] {
        broker.publish(Publish::new("replay/t", payload).qos(QoS::AtLeastOnce));
    }
    assert_eq!(raw.publishes().await.len(), 4, "all four delivered, none acknowledged");
    drop(raw);
    assert!(
        broker.wait_for_connects(1, Duration::from_secs(1)).await,
        "the broker saw the first connection"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;

    let again = Connect {
        clean_start: false,
        client_id: "resumer".into(),
        session_expiry_interval: 60,
        receive_max: NonZeroU16::new(2),
        max_packet_size: NonZeroU32::new(100),
        ..Connect::default()
    };
    let (mut raw, ack) = Raw::connect(&broker, again).await;
    assert!(ack.session_present);
    let replayed = raw.publishes().await;
    let payloads: Vec<_> = replayed
        .iter()
        .map(|(_, dup, payload)| (*dup, payload.as_str()))
        .collect();
    assert_eq!(payloads, [(true, "0"), (true, "1")], "two, the Receive Maximum");
    raw.send(Packet::PublishAck(PublishAck {
        packet_id: replayed[0].0,
        ..PublishAck::default()
    }))
    .await;
    let rest: Vec<_> = raw
        .publishes()
        .await
        .into_iter()
        .map(|(_, dup, payload)| (dup, payload))
        .collect();
    assert_eq!(rest, [(true, "3".to_owned())], "the large one no longer fits");
}

/// The broker keeps to the client's Maximum Packet Size from the CONNECT on: an AUTH
/// challenge too large for it is not sent.
#[tokio::test]
async fn an_auth_challenge_keeps_to_the_clients_maximum_packet_size() {
    use mqtt_glide::codec::{Connect, DecodedFrame, Packet};

    let broker = TestBroker::start().await.expect("broker");
    broker.enhanced_auth("m", |_| AuthStep::Continue(Bytes::from(vec![b'x'; 64])));
    let connect = Connect {
        clean_start: true,
        auth_method: Some("m".into()),
        max_packet_size: std::num::NonZeroU32::new(32),
        ..Connect::default()
    };
    let mut raw = Raw::open(&broker, connect).await;
    let frame = raw.next().await;
    assert!(
        !matches!(frame, Some(DecodedFrame::Control(Packet::Auth(_)))),
        "{frame:?}"
    );
}

/// After its own DISCONNECT the broker reads no more: the connection is gone at once, also
/// when the client keeps its side open, and its session is kept.
#[tokio::test]
async fn a_disconnect_from_the_broker_ends_the_connection_on_its_side() {
    use mqtt_glide::codec::{Connect, DecodedFrame, Packet};

    let broker = TestBroker::start().await.expect("broker");
    let connect = Connect {
        clean_start: true,
        client_id: "lingering".into(),
        session_expiry_interval: 60,
        ..Connect::default()
    };
    let (mut raw, _) = Raw::connect(&broker, connect).await;
    broker.disconnect_all(DisconnectReason::ServerShuttingDown);
    assert!(matches!(
        raw.next().await,
        Some(DecodedFrame::Control(Packet::Disconnect(_)))
    ));
    wait_while(
        Duration::from_secs(1),
        "the connection ended on the broker's side",
        || !broker.connected_clients().is_empty(),
    )
    .await;
    assert!(broker.has_session("lingering"));
    drop(raw);
}

/// A packet the broker cannot accept is answered with a DISCONNECT that says why (§4.13), here
/// a SUBSCRIBE without a Topic Filter: Protocol Error ([MQTT-3.8.3-2]).
#[tokio::test]
async fn a_bad_packet_gets_a_disconnect_with_its_reason() {
    use mqtt_glide::codec::{Connect, DecodedFrame, Packet};
    use tokio::io::AsyncWriteExt;

    let broker = TestBroker::start().await.expect("broker");
    let connect = Connect {
        clean_start: true,
        client_id: "sloppy".into(),
        ..Connect::default()
    };
    let (mut raw, _) = Raw::connect(&broker, connect).await;
    // SUBSCRIBE, Packet Identifier 1, no properties, no Topic Filter.
    raw.write
        .get_mut()
        .write_all(&[0x82, 0x03, 0x00, 0x01, 0x00])
        .await
        .expect("SUBSCRIBE");
    match raw.next().await {
        Some(DecodedFrame::Control(Packet::Disconnect(disconnect))) => {
            assert_eq!(disconnect.reason_code, DisconnectReason::ProtocolError);
        }
        other => panic!("expected a DISCONNECT, got {other:?}"),
    }
}

/// A PUBLISH the broker could not forward, here with a control character in its topic, ends
/// the connection as at Mosquitto and HiveMQ, instead of being acknowledged and then lost.
#[tokio::test]
async fn a_publish_with_a_control_character_is_not_taken() {
    use mqtt_glide::codec::{Connect, DecodedFrame, Packet};
    use tokio::io::AsyncWriteExt;

    let broker = TestBroker::start().await.expect("broker");
    let connect = Connect {
        clean_start: true,
        client_id: "raw".into(),
        ..Connect::default()
    };
    let (mut raw, _) = Raw::connect(&broker, connect).await;
    // PUBLISH QoS 1 to "a\u{1}b", Packet Identifier 7, no properties, payload "x".
    let publish = [0x32, 0x09, 0x00, 0x03, b'a', 0x01, b'b', 0x00, 0x07, 0x00, b'x'];
    raw.write.get_mut().write_all(&publish).await.expect("PUBLISH");
    match raw.next().await {
        Some(DecodedFrame::Control(Packet::Disconnect(disconnect))) => {
            assert_eq!(disconnect.reason_code, DisconnectReason::MalformedPacket);
        }
        other => panic!("expected a DISCONNECT, got {other:?}"),
    }
    assert!(broker.received().is_empty());
}

/// Topic Filters that break the rules are refused with 0x8F, in a SUBSCRIBE and in an
/// UNSUBSCRIBE, as a real broker does; the others in the same packet are granted.
#[tokio::test]
async fn invalid_topic_filters_are_refused() {
    use std::num::NonZeroU16;

    use mqtt_glide::SubscriptionOptions;
    use mqtt_glide::codec::{Connect, DecodedFrame, Packet, Subscribe, Unsubscribe, UnsubscribeAckReason};

    let broker = TestBroker::start().await.expect("broker");
    let connect = Connect {
        clean_start: true,
        client_id: "raw".into(),
        ..Connect::default()
    };
    let (mut raw, _) = Raw::connect(&broker, connect).await;
    let filters = ["a/#/b", "a+/b", "$share//t", "$share/g", "ok/+"];
    raw.send(Packet::Subscribe(Subscribe {
        packet_id: NonZeroU16::MIN,
        id: None,
        user_properties: Vec::new(),
        topic_filters: filters
            .iter()
            .map(|filter| ((*filter).into(), SubscriptionOptions::default()))
            .collect(),
    }))
    .await;
    match raw.next().await {
        Some(DecodedFrame::Control(Packet::SubscribeAck(ack))) => assert_eq!(
            ack.status,
            [
                SubscribeAckReason::TopicFilterInvalid,
                SubscribeAckReason::TopicFilterInvalid,
                SubscribeAckReason::TopicFilterInvalid,
                SubscribeAckReason::TopicFilterInvalid,
                SubscribeAckReason::GrantedQos0,
            ]
        ),
        other => panic!("expected a SUBACK, got {other:?}"),
    }
    assert_eq!(broker.subscriptions("raw"), ["ok/+"]);

    raw.send(Packet::Unsubscribe(Unsubscribe {
        packet_id: NonZeroU16::MIN,
        user_properties: Vec::new(),
        topic_filters: vec!["a/#/b".into(), "ok/+".into()],
    }))
    .await;
    match raw.next().await {
        Some(DecodedFrame::Control(Packet::UnsubscribeAck(ack))) => assert_eq!(
            ack.status,
            [UnsubscribeAckReason::TopicFilterInvalid, UnsubscribeAckReason::Success]
        ),
        other => panic!("expected an UNSUBACK, got {other:?}"),
    }
}

/// The Client Identifier the broker assigns is one no other client uses, also when clients
/// chose ids of its own pattern ([MQTT-3.1.3-6]).
#[tokio::test]
async fn an_assigned_client_id_is_unique() {
    use mqtt_glide::codec::Connect;

    let broker = TestBroker::start().await.expect("broker");
    // Five connections before the one asking: its connection counter is among these.
    let mut chosen = Vec::new();
    for n in 3..8 {
        let connect = Connect {
            clean_start: true,
            client_id: format!("test-broker-{n}").into(),
            ..Connect::default()
        };
        chosen.push(Raw::connect(&broker, connect).await.0);
    }
    let connect = Connect {
        clean_start: true,
        ..Connect::default()
    };
    let (_raw, ack) = Raw::connect(&broker, connect).await;
    let assigned = ack.assigned_client_id.expect("assigned").to_string();
    assert!(!(3..8).any(|n| assigned == format!("test-broker-{n}")), "{assigned}");
    assert_eq!(broker.connected_clients().len(), 6, "no one taken over");
}

/// Two clients without a Client Identifier that connect at the same time get different ones,
/// also when the first one's choice is still open while it authenticates.
#[tokio::test]
async fn clients_connecting_together_are_assigned_different_ids() {
    use mqtt_glide::codec::{Auth, AuthReasonCode, Connect, DecodedFrame, Packet};

    let broker = TestBroker::start().await.expect("broker");
    broker.enhanced_auth("m", |request| match request.data {
        None => AuthStep::Continue(Bytes::from_static(b"c")),
        Some(_) => AuthStep::Accept(None),
    });
    // Connection 1 takes the id connection 2 would be assigned first.
    let explicit = Connect {
        clean_start: true,
        client_id: "test-broker-2".into(),
        ..Connect::default()
    };
    let _first = Raw::connect(&broker, explicit).await;
    let anonymous = || Connect {
        clean_start: true,
        auth_method: Some("m".into()),
        ..Connect::default()
    };
    // Both wait in their challenge: neither id is registered yet.
    let mut second = Raw::open(&broker, anonymous()).await;
    assert!(matches!(
        second.next().await,
        Some(DecodedFrame::Control(Packet::Auth(_)))
    ));
    let mut third = Raw::open(&broker, anonymous()).await;
    assert!(matches!(
        third.next().await,
        Some(DecodedFrame::Control(Packet::Auth(_)))
    ));
    assert_eq!(
        broker.connected_clients(),
        ["test-broker-2"],
        "not connected before the CONNACK"
    );
    let mut ids = Vec::new();
    for raw in [&mut second, &mut third] {
        raw.send(Packet::Auth(Auth {
            reason_code: AuthReasonCode::ContinueAuth,
            auth_method: Some("m".into()),
            auth_data: Some(Bytes::from_static(b"r")),
            reason_string: None,
            user_properties: Vec::new(),
        }))
        .await;
        match raw.next().await {
            Some(DecodedFrame::Control(Packet::ConnectAck(ack))) => {
                ids.push(ack.assigned_client_id.expect("assigned").to_string());
            }
            other => panic!("expected CONNACK, got {other:?}"),
        }
    }
    assert_ne!(ids[0], ids[1]);
    assert!(!ids.contains(&"test-broker-2".to_owned()), "{ids:?}");
    assert_eq!(broker.connected_clients().len(), 3, "no one taken over");
}

/// A Client Identifier a client chose and is still authenticating with is not assigned to
/// another one meanwhile, which it would take over once accepted.
#[tokio::test]
async fn an_id_still_authenticating_is_not_assigned() {
    use mqtt_glide::codec::{Connect, DecodedFrame, Packet};

    let broker = TestBroker::start().await.expect("broker");
    broker.enhanced_auth("m", |request| match request.data {
        None => AuthStep::Continue(Bytes::from_static(b"c")),
        Some(_) => AuthStep::Accept(None),
    });
    // Connection 1 chose the id connection 2 would be assigned first.
    let chosen = Connect {
        clean_start: true,
        client_id: "test-broker-2".into(),
        auth_method: Some("m".into()),
        ..Connect::default()
    };
    let mut first = Raw::open(&broker, chosen).await;
    assert!(matches!(
        first.next().await,
        Some(DecodedFrame::Control(Packet::Auth(_)))
    ));
    let anonymous = Connect {
        clean_start: true,
        ..Connect::default()
    };
    let (_second, ack) = Raw::connect(&broker, anonymous).await;
    let assigned = ack.assigned_client_id.expect("assigned");
    assert_ne!(&*assigned, "test-broker-2");
}

/// An upstream that resets the connection reaches the client as a reset, not as a clean
/// close.
#[tokio::test]
async fn fault_proxy_passes_an_upstream_reset_on() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = upstream.local_addr().expect("addr");
    let crash = tokio::spawn(async move {
        let (mut socket, _) = upstream.accept().await.expect("accept");
        let mut byte = [0u8; 1];
        let _ = socket.read(&mut byte).await;
        #[allow(deprecated, reason = "the RST is the point")]
        let _ = socket.set_linger(Some(Duration::ZERO));
    });
    let proxy = FaultProxy::start(address).await.expect("proxy");
    let mut client = tokio::net::TcpStream::connect(("127.0.0.1", proxy.port()))
        .await
        .expect("connect");
    client.write_all(b"x").await.expect("write");
    crash.await.expect("upstream");
    let mut buf = [0u8; 1];
    let read = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buf))
        .await
        .expect("in time");
    assert!(
        matches!(&read, Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset),
        "{read:?}"
    );
}

/// A stalled link holds back a close as it holds back data: the client sees it only once the
/// link flows again.
#[tokio::test]
async fn fault_proxy_holds_back_a_close_while_stalled() {
    use tokio::io::AsyncReadExt;

    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = upstream.local_addr().expect("addr");
    let (close_tx, close_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let (socket, _) = upstream.accept().await.expect("accept");
        let _ = close_rx.await;
        drop(socket);
    });
    let proxy = FaultProxy::start(address).await.expect("proxy");
    let mut client = tokio::net::TcpStream::connect(("127.0.0.1", proxy.port()))
        .await
        .expect("connect");
    tokio::time::sleep(Duration::from_millis(50)).await;
    proxy.set_stalled(true);
    let _ = close_tx.send(());
    server.await.expect("upstream");
    let mut buf = [0u8; 1];
    let early = tokio::time::timeout(Duration::from_millis(200), client.read(&mut buf)).await;
    assert!(early.is_err(), "nothing while stalled: {early:?}");
    proxy.set_stalled(false);
    let late = tokio::time::timeout(Duration::from_secs(2), client.read(&mut buf))
        .await
        .expect("the close after the stall");
    assert!(matches!(late, Ok(0)), "{late:?}");
}

/// A PUBACK text with U+0000, which no MQTT string may hold, is left out instead of making
/// the PUBACK malformed: the publish is acknowledged as set.
#[tokio::test]
async fn a_puback_text_with_u0000_is_left_out() {
    use mqtt_glide::testing::PubAck;

    let broker = TestBroker::start().await.expect("broker");
    broker.ack_publishes(|_| {
        PubAck::new(PublishAckReason::NoMatchingSubscribers)
            .reason_string("a\0b")
            .user_property("k", "v\0")
            .user_property("kept", "yes")
    });
    let (app, _rx) = client(&broker.url(), "app").await;
    let response = app.publish("t", "x").qos(QoS::AtLeastOnce).await.expect("acknowledged");
    assert_eq!(response.reason(), Some(PublishAckReason::NoMatchingSubscribers));
    assert_eq!(response.reason_string(), None);
    assert_eq!(response.user_properties().len(), 1);
}

/// A PUBACK's Reason String is left out when it would take the PUBACK past the client's
/// Maximum Packet Size ([MQTT-3.4.2-2]).
#[tokio::test]
async fn a_puback_keeps_to_the_clients_maximum_packet_size() {
    use std::num::{NonZeroU16, NonZeroU32};

    use mqtt_glide::PublishMessage;
    use mqtt_glide::codec::{Connect, DecodedFrame, Packet, PublishDelivery, encode_publish};
    use mqtt_glide::testing::PubAck;
    use tokio::io::AsyncWriteExt;

    let broker = TestBroker::start().await.expect("broker");
    broker.ack_publishes(|_| PubAck::new(PublishAckReason::Success).reason_string("x".repeat(200)));
    let connect = Connect {
        clean_start: true,
        client_id: "small".into(),
        max_packet_size: NonZeroU32::new(64),
        ..Connect::default()
    };
    let (mut raw, _) = Raw::connect(&broker, connect).await;
    let delivery = PublishDelivery {
        dup: false,
        retain: false,
        qos: QoS::AtLeastOnce,
        packet_id: NonZeroU16::new(5),
    };
    let mut wire = bytes::BytesMut::new();
    encode_publish(&PublishMessage::new("small/t", "x"), delivery, 0, &mut wire).expect("encode");
    raw.write.get_mut().write_all(&wire).await.expect("PUBLISH");
    match raw.next().await {
        Some(DecodedFrame::Control(Packet::PublishAck(ack))) => {
            assert_eq!(ack.packet_id.get(), 5);
            assert_eq!(ack.reason_string, None);
        }
        other => panic!("expected the PUBACK, got {other:?}"),
    }
}

/// A broker that keeps to a small Receive Maximum is never taken for one past it, however
/// slowly the application reads: every message arrives, the connection stays.
#[tokio::test]
async fn a_broker_within_the_receive_maximum_is_never_disconnected() {
    const N: usize = 500;
    let broker = TestBroker::start().await.expect("broker");
    let (tx, mut rx) = mpsc::channel(1);
    let client = ClientBuilder::new(broker.url())
        .expect("url")
        .client_id("small-window")
        .expect("client id")
        .inbound_sink(tx)
        .options(|options| options.receive_maximum(std::num::NonZeroU16::new(2).expect("2")))
        .connect()
        .await
        .expect("connect");
    client
        .subscribe([("window/#", QoS::AtLeastOnce)])
        .await
        .expect("subscribe");
    for n in 0..N {
        broker.publish(Publish::new("window/t", n.to_string()).qos(QoS::AtLeastOnce));
    }
    for n in 0..N {
        let message = next(&mut rx).await;
        assert_eq!(&message.payload[..], n.to_string().as_bytes());
        if n % 50 == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    assert!(client.is_connected());
    assert_eq!(broker.connect_count(), 1, "no reconnect");
}

/// Retain Handling picks when retained messages come with a subscribe ([MQTT-3.3.1-9],
/// [MQTT-3.3.1-11]; and per §3.3.1.3: with 1 only for a new subscription, Appendix B swaps
/// that rule's cases). A marker published after the subscribe shows none came before it.
#[tokio::test]
async fn retain_handling_decides_which_subscribes_get_retained_messages() {
    use mqtt_glide::RetainHandling;

    let broker = TestBroker::start().await.expect("broker");
    broker.publish(Publish::new("state/a", "kept").retain(true));
    let (client, mut rx) = client(&broker.url(), "retained").await;
    let mut subscribe_then_first = async |handling: RetainHandling| {
        client
            .subscribe([Subscription::new("state/#", QoS::AtMostOnce).retain_handling(handling)])
            .await
            .expect("subscribe");
        broker.publish(Publish::new("state/marker", "m"));
        let first = next(&mut rx).await;
        if &*first.topic != "state/marker" {
            assert_eq!(&*next(&mut rx).await.topic, "state/marker");
        }
        first.topic.to_string()
    };
    assert_eq!(
        subscribe_then_first(RetainHandling::NoAtSubscribe).await,
        "state/marker"
    );
    client.unsubscribe(["state/#"]).await.expect("unsubscribe");
    assert_eq!(
        subscribe_then_first(RetainHandling::AtSubscribeNew).await,
        "state/a",
        "new"
    );
    assert_eq!(
        subscribe_then_first(RetainHandling::AtSubscribeNew).await,
        "state/marker",
        "exists already"
    );
    assert_eq!(subscribe_then_first(RetainHandling::AtSubscribe).await, "state/a");
}

/// Retain As Published keeps RETAIN on forwarded messages; without it they arrive with RETAIN 0
/// ([MQTT-3.3.1-12], [MQTT-3.3.1-13]).
#[tokio::test]
async fn retain_as_published_keeps_the_retain_flag() {
    let broker = TestBroker::start().await.expect("broker");
    let (kept, mut kept_rx) = client(&broker.url(), "rap").await;
    kept.subscribe([Subscription::new("live/#", QoS::AtMostOnce).retain_as_published(true)])
        .await
        .expect("subscribe");
    let (plain, mut plain_rx) = client(&broker.url(), "plain").await;
    plain.subscribe([("live/#", QoS::AtMostOnce)]).await.expect("subscribe");

    broker.publish(Publish::new("live/a", "r").retain(true));
    assert!(next(&mut kept_rx).await.retain);
    assert!(!next(&mut plain_rx).await.retain);
    broker.publish(Publish::new("live/b", "n"));
    assert!(!next(&mut kept_rx).await.retain);
    assert!(!next(&mut plain_rx).await.retain);
}

/// A broker that answers with Session Expiry 0 keeps no session, however long the client asked
/// for; one that announces an interval keeps it.
#[tokio::test]
async fn the_broker_can_set_the_session_expiry() {
    let broker = TestBroker::start().await.expect("broker");
    broker.session_expiry_interval(Some(0));
    let (short, _rx) = persistent_client(&broker.url(), "short").await;
    short.shutdown().await;
    broker.session_expiry_interval(Some(60));
    let (kept, _rx) = client(&broker.url(), "kept").await;
    kept.shutdown().await;
    wait_while(WAIT, "both gone", || !broker.connected_clients().is_empty()).await;
    assert!(!broker.has_session("short"));
    assert!(broker.has_session("kept"), "the broker's interval, not the client's 0");
}

/// A client without a Client Identifier keeps the one the broker assigned
/// ([MQTT-3.1.3-6], [MQTT-3.1.3-7]): with Clean Start 0 its reconnect resumes that session and
/// resends the unacknowledged publish with DUP, under the same id.
#[tokio::test]
async fn a_client_without_an_id_keeps_the_assigned_one_and_resumes_its_session() {
    use mqtt_glide::{BrokerUrl, ConnectOptions, NoopLifecycle, SessionPhase};

    let broker = TestBroker::start().await.expect("broker");
    let options = ConnectOptions::new(BrokerUrl::parse(&broker.url()).expect("url"))
        .clean_start(false)
        .session_expiry_interval(60);
    let (tx, _rx) = mpsc::channel(16);
    let (client, connection, mut phase) = mqtt_glide::connect(
        options,
        mqtt_glide::AnonymousCredentials,
        StandardReconnectPolicy::backoff(Duration::from_millis(20), Duration::from_millis(20)),
        tx,
        NoopLifecycle,
    )
    .expect("wiring");
    let run = tokio::spawn(connection.run());
    let connected = tokio::time::timeout(
        WAIT,
        phase.wait_for(|phase| matches!(phase, SessionPhase::Connected { .. })),
    )
    .await
    .expect("connected")
    .expect("phase")
    .clone();
    let SessionPhase::Connected { session: first, .. } = connected else {
        unreachable!()
    };
    assert!(first.client_id.starts_with("test-broker-"), "{:?}", first.client_id);
    assert!(!first.session_present);

    broker.withhold_pubacks(true);
    let publish = client
        .start_publish(Publish::new("kept/a", "x").qos(QoS::AtLeastOnce))
        .await
        .expect("start");
    broker.wait_for_publishes(1, WAIT).await;
    broker.withhold_pubacks(false);
    assert!(broker.drop_client(&first.client_id));

    let resent = tokio::time::timeout(WAIT, publish.wait()).await.expect("answered");
    assert!(resent.is_ok(), "{resent:?}");
    let received = broker.received();
    assert_eq!(received.len(), 2);
    assert!(received[1].dup, "resent into the resumed session");
    assert_eq!(received[1].client_id, &*first.client_id, "under the same id");
    assert_eq!(broker.connect_count(), 2);
    client.shutdown().await;
    let _ = run.await;
}

/// The client keeps to the Session Expiry Interval the broker answers with (§3.2.2.3.2): one
/// raised above the client's 0 makes a lost unacknowledged publish session state, resent with
/// DUP after the reconnect ([MQTT-4.4.0-1]); one lowered to 0 makes it fail as lost.
#[rstest::rstest]
#[case::raised(0, Some(60), true)]
#[case::lowered(60, Some(0), false)]
#[tokio::test]
async fn the_session_expiry_from_the_connack_decides_the_resend(
    #[case] asked: u32,
    #[case] granted: Option<u32>,
    #[case] resent: bool,
) {
    use mqtt_glide::SessionPhase;

    let broker = TestBroker::start().await.expect("broker");
    broker.session_expiry_interval(granted);
    let (tx, _rx) = mpsc::channel(16);
    let client = ClientBuilder::new(broker.url())
        .expect("url")
        .client_id("expiry")
        .expect("client id")
        .inbound_sink(tx)
        .reconnect(StandardReconnectPolicy::backoff(
            Duration::from_millis(20),
            Duration::from_millis(20),
        ))
        .options(|options| options.clean_start(false).session_expiry_interval(asked))
        .connect()
        .await
        .expect("connect");
    let phase = client.session_phase().borrow().clone();
    let SessionPhase::Connected { session, .. } = phase else {
        panic!("{phase:?}")
    };
    assert_eq!(session.session_expiry_interval, granted.unwrap_or(0));

    broker.withhold_pubacks(true);
    let publish = client
        .start_publish(Publish::new("expiry/a", "x").qos(QoS::AtLeastOnce))
        .await
        .expect("start");
    broker.wait_for_publishes(1, WAIT).await;
    broker.withhold_pubacks(false);
    assert!(broker.drop_client("expiry"));
    let outcome = tokio::time::timeout(WAIT, publish.wait()).await.expect("answered");
    if resent {
        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(broker.received()[1].dup);
    } else {
        let error = outcome.expect_err("lost");
        assert_eq!(error.error, ClientError::ConnectionLost);
        assert!(broker.wait_for_connects(2, WAIT).await);
        assert_eq!(broker.received().len(), 1, "nothing resent into a fresh session");
    }
}

/// `shutdown()` reaches the write task of a later connection, not only the first one's: the
/// signal holds the waker of whichever task waits on it now.
#[tokio::test]
async fn shutdown_after_a_reconnect_ends_the_new_connection() {
    use mqtt_glide::{ConnectionOutcome, SessionPhase, ShutdownError};

    let broker = TestBroker::start().await.expect("broker");
    let (client, _rx) = client(&broker.url(), "twice").await;
    assert!(broker.drop_client("twice"));
    assert!(broker.wait_for_connects(2, WAIT).await, "reconnected");
    let mut phase = client.session_phase();
    tokio::time::timeout(
        WAIT,
        phase.wait_for(|phase| matches!(phase, SessionPhase::Connected { .. })),
    )
    .await
    .expect("connected again")
    .expect("phase");

    client.shutdown().await;
    let ended = tokio::time::timeout(
        WAIT,
        phase.wait_for(|phase| matches!(phase, SessionPhase::Disconnected(_))),
    )
    .await
    .expect("the new connection ends at once")
    .expect("phase")
    .clone();
    assert_eq!(
        ended,
        SessionPhase::Disconnected(ConnectionOutcome::Shutdown(ShutdownError::Requested))
    );
}

/// A device with `will`, as `id`, resuming a session of `expiry` seconds.
async fn device_with(broker: &TestBroker, id: &str, will: WillMessage, expiry: u32) -> MqttClient {
    let (tx, _rx) = mpsc::channel(16);
    ClientBuilder::new(broker.url())
        .expect("url")
        .client_id(id)
        .expect("client id")
        .will(will)
        .inbound_sink(tx)
        .reconnect(mqtt_glide::NoReconnect)
        .options(|options| options.clean_start(false).session_expiry_interval(expiry))
        .connect()
        .await
        .expect("connect")
}

/// A connection taken over by another with the same Client Identifier ends without
/// DISCONNECT 0x00, so its Will is published (§3.1.4, §3.1.2.5).
#[tokio::test]
async fn a_taken_over_connection_publishes_its_will() {
    let broker = TestBroker::start().await.expect("broker");
    let (observer, mut observer_rx) = client(&broker.url(), "observer").await;
    observer
        .subscribe([("status/#", QoS::AtMostOnce)])
        .await
        .expect("subscribe");
    let _first = device_with(&broker, "device", WillMessage::new("status/device", "offline"), 0).await;
    let _second = device_with(&broker, "device", WillMessage::new("status/device", "offline"), 0).await;
    let will = next(&mut observer_rx).await;
    assert_eq!(&will.payload[..], b"offline");
}

/// A Will Delay Interval holds the Will back (§3.1.2.5): published once it passed, and not at
/// all when the client resumes its session before ([MQTT-3.1.3-9]).
#[tokio::test]
async fn a_will_delay_holds_the_will_back_until_the_client_returns() {
    let broker = TestBroker::start().await.expect("broker");
    let (observer, mut observer_rx) = client(&broker.url(), "observer").await;
    observer
        .subscribe([("status/#", QoS::AtMostOnce)])
        .await
        .expect("subscribe");
    let delayed = |topic: &'static str| WillMessage::new(topic, "offline").will_delay_interval(1);

    let _late = device_with(&broker, "late", delayed("status/late"), 60).await;
    // From a thread outside the runtime, as a test may drive the broker.
    let dropped = std::thread::scope(|scope| scope.spawn(|| broker.drop_client("late")).join());
    assert!(dropped.expect("no panic"));
    let early = tokio::time::timeout(Duration::from_millis(500), observer_rx.recv()).await;
    assert!(early.is_err(), "not before the delay: {early:?}");
    assert_eq!(&*next(&mut observer_rx).await.topic, "status/late");

    let _back = device_with(&broker, "back", delayed("status/back"), 60).await;
    assert!(broker.drop_client("back"));
    let _resumed = device_with(&broker, "back", delayed("status/back"), 60).await;
    let none = tokio::time::timeout(Duration::from_millis(1500), observer_rx.recv()).await;
    assert!(none.is_err(), "the resumed session cancelled it: {none:?}");
}

/// The broker never sends a client a packet above the Maximum Packet Size it announced
/// ([MQTT-3.1.2-24]): a message too large for it is dropped as if delivered, not resent.
#[tokio::test]
async fn a_message_too_large_for_the_client_is_not_sent_to_it() {
    let broker = TestBroker::start().await.expect("broker");
    let (tx, mut rx) = mpsc::channel(16);
    let small = ClientBuilder::new(broker.url())
        .expect("url")
        .client_id("small")
        .expect("client id")
        .inbound_sink(tx)
        .options(|options| options.maximum_packet_size(std::num::NonZeroU32::new(256).expect("nz")))
        .connect()
        .await
        .expect("connect");
    small.subscribe([("big/#", QoS::AtLeastOnce)]).await.expect("subscribe");
    broker.publish(Publish::new("big/one", vec![0u8; 1024]).qos(QoS::AtLeastOnce));
    broker.publish(Publish::new("big/two", "fits").qos(QoS::AtLeastOnce));
    assert_eq!(&next(&mut rx).await.payload[..], b"fits");
    assert_eq!(broker.connect_count(), 1, "the client did not have to reconnect");
}

/// The broker does not offer Subscription Identifiers, which its deliveries never carry:
/// `subscribe_with_id` is refused as against any broker without them.
#[tokio::test]
async fn subscription_identifiers_are_not_offered() {
    let broker = TestBroker::start().await.expect("broker");
    let (app, _rx) = client(&broker.url(), "app").await;
    let refused = app
        .subscribe_with_id(
            std::num::NonZeroU32::new(7).expect("id"),
            [("tagged/#", QoS::AtMostOnce)],
        )
        .await
        .expect_err("not offered");
    assert!(matches!(refused, ClientError::Invalid(_)), "{refused:?}");
}

/// `disconnect_all` ends every connection with a broker DISCONNECT: its reason reaches the
/// client, which reconnects.
#[tokio::test]
async fn disconnect_all_reaches_the_clients_with_its_reason() {
    let broker = TestBroker::start().await.expect("broker");
    let (app, _rx) = client(&broker.url(), "app").await;
    let mut phase = app.session_phase();
    broker.disconnect_all(DisconnectReason::ServerShuttingDown);
    let reason = tokio::time::timeout(WAIT, async {
        loop {
            phase.changed().await.expect("driver alive");
            if let SessionPhase::Disconnected(ConnectionOutcome::Transport(TransportError::BrokerDisconnect {
                reason,
                ..
            })) = &*phase.borrow_and_update()
            {
                return *reason;
            }
        }
    })
    .await
    .expect("disconnected in time");
    assert_eq!(reason, DisconnectReason::ServerShuttingDown);
    assert!(broker.wait_for_connects(2, WAIT).await, "the client reconnected");
}

/// Only DISCONNECT 0x00 discards the Will (§3.14.4): a client that leaves with an
/// error reason (0x80, as after a failed re-authentication) has its Will published.
#[tokio::test]
async fn a_disconnect_with_an_error_reason_publishes_the_will() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let broker = TestBroker::start().await.expect("broker");
    let (observer, mut observer_rx) = client(&broker.url(), "observer").await;
    observer
        .subscribe([("status/#", QoS::AtMostOnce)])
        .await
        .expect("subscribe");

    let mut raw = tokio::net::TcpStream::connect(("127.0.0.1", broker.port()))
        .await
        .expect("connect");
    #[rustfmt::skip]
    let connect: &[u8] = &[
        0x10, 31,
        0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05,
        0x06, // Will Flag, Clean Start
        0x00, 0x3C, 0x00, // Keep Alive 60 s, no properties
        0x00, 0x01, b'w', // Client Identifier
        0x00, // no Will properties
        0x00, 0x08, b's', b't', b'a', b't', b'u', b's', b'/', b'w',
        0x00, 0x04, b'g', b'o', b'n', b'e',
    ];
    raw.write_all(connect).await.expect("CONNECT");
    let mut connack = [0u8; 2];
    raw.read_exact(&mut connack).await.expect("CONNACK");
    assert_eq!(connack[0], 0x20);
    let mut rest = vec![0u8; usize::from(connack[1])];
    raw.read_exact(&mut rest).await.expect("CONNACK body");
    raw.write_all(&[0xE0, 0x01, 0x80]).await.expect("DISCONNECT 0x80");

    let will = next(&mut observer_rx).await;
    assert_eq!((&*will.topic, &will.payload[..]), ("status/w", &b"gone"[..]));
}

/// A stall set while a chunk waits out the latency holds that chunk back too.
#[tokio::test]
async fn a_stalled_proxy_holds_back_a_delayed_chunk() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = FaultProxy::start(([127, 0, 0, 1], broker.port()).into())
        .await
        .expect("proxy");
    let (app, _rx) = client(&proxy.url(), "app").await;

    proxy.set_latency(Duration::from_millis(200));
    app.publish("t", "held").await.expect("queued");
    tokio::time::sleep(Duration::from_millis(50)).await;
    proxy.set_stalled(true);
    tokio::time::sleep(Duration::from_millis(200) + QUIET).await;
    assert!(broker.received().is_empty(), "stalled");
    proxy.set_stalled(false);
    assert_eq!(broker.wait_for_publishes(1, WAIT).await.len(), 1);
}

/// Requesters are made one after another; while the broker answers none, each call still ends
/// after its own time, not after that of all before it.
#[tokio::test]
async fn requesters_made_at_once_do_not_add_up_their_timeouts() {
    // Accepts connections and never answers.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = silent.local_addr().expect("address").port();
    let client = ClientBuilder::new(format!("mqtt://127.0.0.1:{port}"))
        .expect("url")
        .options(|options| options.ack_timeout(Duration::from_millis(300)))
        .wait_connected(false)
        .discard_inbound()
        .connect()
        .await
        .expect("client");
    let asked = std::time::Instant::now();
    let (a, b, c, d, e) = tokio::join!(
        client.requester("replies/a"),
        client.requester("replies/b"),
        client.requester("replies/c"),
        client.requester("replies/d"),
        client.requester("replies/e"),
    );
    for requester in [a, b, c, d, e] {
        assert!(matches!(requester, Err(ClientError::Timeout(_))), "{requester:?}");
    }
    assert!(asked.elapsed() < Duration::from_secs(1), "{:?}", asked.elapsed());
}
