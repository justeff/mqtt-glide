//! Fluent publish paths, MQTT 5 properties, `publish_batch`, shared filter, and Will Message.
//!
//! Prefer [`MqttClient::publish`](mqtt_glide::MqttClient::publish) for one-shots.
//! Use [`Publish::new`](mqtt_glide::Publish::new) when the message is built
//! ahead of time (workers, reuse). Use [`publish_batch`](mqtt_glide::MqttClient::publish_batch)
//! for a burst through a sliding window — see also [`pipeline.rs`](pipeline.rs).
//! Auth / reconnect hooks: see [`hooks.rs`](hooks.rs).
//!
//! ```shell
//! MQTT_GLIDE_BROKER=mqtt://127.0.0.1:1883 cargo run --example publish
//! ```

use std::num::NonZeroUsize;

use mqtt_glide::{ClientBuilder, Publish, PublishProperties, QoS, WillMessage, shared_filter};
use tokio::sync::mpsc;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let broker = std::env::var("MQTT_GLIDE_BROKER").unwrap_or_else(|_| "mqtt://127.0.0.1:1883".into());
    let (tx, _rx) = mpsc::channel(256);

    let client = ClientBuilder::new(&broker)?
        // Graceful `shutdown()` → Normal DISCONNECT → broker deletes the Will.
        .will(
            WillMessage::new("demo/glide/lwt", "offline")
                .qos(QoS::AtLeastOnce)
                .retain(true),
        )
        .inbound_sink(tx)
        .connect()
        .await?;

    // Fluent one-shot (default path).
    client
        .publish("sensors/room1/temp", "22.5")
        .qos(QoS::AtLeastOnce)
        .message_expiry(3600)
        .user_property("unit", "celsius")
        .send()
        .await?;

    // Pre-built `Publish` value, sent later.
    let message = Publish::new("sensors/room1/humidity", "48")
        .qos(QoS::AtLeastOnce)
        .properties(
            PublishProperties::default()
                .content_type("text/plain")
                .user_property("unit", "percent")
                .message_expiry(3600),
        );
    client.send(message).await?;

    // A whole burst through a sliding window — simpler than a manual window loop.
    let batch = [
        Publish::new("sensors/room1/batch/0", "a").qos(QoS::AtLeastOnce),
        Publish::new("sensors/room1/batch/1", "b").qos(QoS::AtLeastOnce),
        Publish::new("sensors/room1/batch/2", "c").qos(QoS::AtLeastOnce),
    ];
    client
        .publish_batch(batch, NonZeroUsize::new(8).expect("window"))
        .await?;

    let filter = shared_filter("workers", "jobs/inbox")?;
    client.subscribe([(filter, QoS::AtLeastOnce)]).await?;

    client.shutdown().await?;
    Ok(())
}
