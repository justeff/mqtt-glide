//! Subscribe and receive via `inbound_sink` (enqueue-before-ack).
//!
//! Shows [`Subscription`] options, a shared subscription, a bounded receive, `unsubscribe`, and
//! `shutdown`.
//! Inbound QoS 1 is `PUBACK`ed only after the mpsc sink accepts the message.
//! For tiny sync work on the read task, see [`on_inbound.rs`](on_inbound.rs).
//!
//! ```shell
//! MQTT_GLIDE_BROKER=mqtt://127.0.0.1:1883 cargo run --example subscribe
//! ```

use std::time::Duration;

use mqtt_glide::{ClientBuilder, QoS, Subscription, shared_filter};
use tokio::sync::mpsc;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let broker = std::env::var("MQTT_GLIDE_BROKER").unwrap_or_else(|_| "mqtt://127.0.0.1:1883".into());
    let (tx, mut rx) = mpsc::channel(1024);

    let client = ClientBuilder::new(&broker)?.inbound_sink(tx).connect().await?;

    let filter = "demo/glide/subscribe";
    // Every client in the group "workers" gets its share of the jobs, none gets all of them.
    let jobs = shared_filter("workers", "demo/glide/jobs")?;
    let response = client
        .subscribe([
            // Tuple form still works; Subscription adds No Local / retain options.
            Subscription::new(filter, QoS::AtLeastOnce).retain_as_published(true),
            Subscription::new("demo/glide/cmd", QoS::AtLeastOnce).no_local(true),
            Subscription::new(jobs.as_str(), QoS::AtLeastOnce),
        ])
        .await?;
    // Per-filter SUBACK reason codes (the response also carries the broker's Reason String and
    // User Properties) — never collapsed to a bool.
    println!("SUBACK: {:?}", response.as_slice());

    // Self-publish so the example works without an external publisher.
    client.publish(filter, "ping").qos(QoS::AtLeastOnce).send().await?;

    // App-level bound only: ack/connect timeouts do not cover waiting on the inbound sink.
    let msg = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .map_err(|_| "timed out waiting for inbound publish")?
        .ok_or("inbound sink closed")?;
    println!("{} => {} bytes", msg.topic, msg.payload.len());

    let unsub = client.unsubscribe([filter, "demo/glide/cmd", jobs.as_str()]).await?;
    println!("UNSUBACK: {unsub:?}");

    client.shutdown().await;
    Ok(())
}
