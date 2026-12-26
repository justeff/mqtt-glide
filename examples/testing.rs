//! Test a service against the in-process [`TestBroker`](mqtt_glide::testing::TestBroker): no
//! broker to install, no mocked client.
//!
//! The service switches lights on command (`cmd/<room>`) and reports their state, retained
//! (`state/<room>`). In your crate the checks below go into a `#[tokio::test]`, with
//! `mqtt-glide = { version = "0.6", features = ["testing"] }` under `[dev-dependencies]`.
//!
//! ```shell
//! cargo run --example testing --features testing
//! ```

use std::time::Duration;

use mqtt_glide::testing::TestBroker;
use mqtt_glide::{ClientBuilder, MqttClient, Publish, QoS};
use tokio::sync::mpsc;

const WAIT: Duration = Duration::from_secs(5);

/// The code under test: what would live in your service.
async fn start_light_service(broker_url: &str) -> Result<MqttClient, Box<dyn std::error::Error>> {
    let (tx, mut commands) = mpsc::channel(64);
    let client = ClientBuilder::new(broker_url)?
        .client_id("lights")?
        .inbound_sink(tx)
        .connect()
        .await?;
    client.subscribe([("cmd/+", QoS::AtLeastOnce)]).await?;

    let reporter = client.clone();
    tokio::spawn(async move {
        while let Some(command) = commands.recv().await {
            let room = command.topic.trim_start_matches("cmd/");
            let state = Publish::new(format!("state/{room}"), command.payload)
                .qos(QoS::AtLeastOnce)
                .retain(true);
            // Fine for a few commands; a busy service publishes from another task, or a full
            // channel holds up the PUBACK this waits for.
            if let Err(error) = reporter.send(state).await {
                eprintln!("state report failed: {error}");
            }
        }
    });
    Ok(client)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let broker = TestBroker::start().await?;
    let service = start_light_service(&broker.url()).await?;
    assert!(broker.wait_for_subscription("lights", "cmd/+", WAIT).await);

    // A wall switch sends a command; the service must report the new state, retained.
    broker.publish(Publish::new("cmd/kitchen", "on").qos(QoS::AtLeastOnce));
    let sent = broker.wait_for_publishes(1, WAIT).await;
    assert_eq!((&*sent[0].topic, &sent[0].payload[..]), ("state/kitchen", &b"on"[..]));
    assert!(sent[0].retain);

    // The network drops: the service must reconnect and subscribe again on its own.
    broker.drop_client("lights");
    assert!(broker.wait_for_connects(2, WAIT).await);
    assert!(broker.wait_for_subscription("lights", "cmd/+", WAIT).await);

    // And it still works afterwards.
    broker.publish(Publish::new("cmd/kitchen", "off").qos(QoS::AtLeastOnce));
    let sent = broker.wait_for_publishes(2, WAIT).await;
    assert_eq!(&sent[1].payload[..], b"off");

    service.shutdown().await;
    println!("light service passed");
    Ok(())
}
