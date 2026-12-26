//! Sliding-window outbound publish helper ([`PublishWindow`]).

use std::collections::VecDeque;
use std::num::NonZeroUsize;

use crate::ack::{PublishError, PublishResponse};
use crate::client::MqttClient;
use crate::connection::PublishTicket;
use crate::publish::Publish;

/// Bounded in-flight window over [`MqttClient::start_publish`](crate::MqttClient::start_publish).
///
/// Keeps at most `capacity` publishes open. [`Self::push`] waits on the oldest
/// one when full, then enqueues (waiting for command-channel room). After the
/// burst, call [`Self::drain`]. The window may be wider than the broker's Receive
/// Maximum: QoS 1 publishes beyond it wait inside the driver for a free slot.
///
/// Dropping without [`Self::drain`] discards the open publishes (same as dropping
/// [`PublishCompletion`](crate::PublishCompletion) without
/// [`PublishCompletion::wait`](crate::PublishCompletion::wait)):
/// publishes the write task has already encoded proceed, still-queued ones may be skipped.
///
/// # Example
///
/// ```no_run
/// use std::num::NonZeroUsize;
///
/// use mqtt_glide::{ClientBuilder, Publish, QoS};
///
/// # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
/// let client = ClientBuilder::new("mqtt://127.0.0.1:1883")?
///     .discard_inbound()
///     .connect()
///     .await?;
///
/// let mut pipe = client.publish_window(NonZeroUsize::new(64).expect("nz"));
/// for i in 0..1_000 {
///     pipe.push(Publish::new(format!("out/{i}"), "x").qos(QoS::AtLeastOnce)).await?;
/// }
/// pipe.drain().await?;
/// client.shutdown().await;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct PublishWindow<'a> {
    client: &'a MqttClient,
    in_flight: VecDeque<PublishTicket>,
    capacity: usize,
}

impl<'a> PublishWindow<'a> {
    /// Creates a window bound to `client` with the given in-flight capacity.
    #[inline]
    pub(crate) fn new(client: &'a MqttClient, capacity: NonZeroUsize) -> Self {
        let capacity = capacity.get();
        Self {
            client,
            // Grows as publishes open: a limit far above what is ever in flight (no more
            // than 65,535 QoS 1 publishes can be) must not allocate up front.
            in_flight: VecDeque::with_capacity(capacity.min(1024)),
            capacity,
        }
    }

    /// Maximum number of open publishes.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Number of open publishes awaiting their answer.
    #[inline]
    pub fn len(&self) -> usize {
        self.in_flight.len()
    }

    /// Whether no publishes are open.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.in_flight.is_empty()
    }

    /// Enqueues one PUBLISH, waiting on the oldest in-flight publish when the window is full.
    ///
    /// Accepts a [`Publish`] (or a [`PublishMessage`](crate::PublishMessage) as QoS 0).
    /// Errors from the oldest publish surface here; QoS 2 → [`ClientError::Invalid`](crate::ClientError::Invalid);
    /// no command-channel room within the ack timeout → [`ClientError::Backpressure`](crate::ClientError::Backpressure).
    ///
    /// On an error, `publish` was not enqueued. The error's
    /// [`delivery`](crate::PublishError::delivery) describes the publish that failed, which
    /// can be an earlier one waited on to make room. Where each message's outcome matters, start
    /// the publishes yourself ([`PublishBuilder::start`](crate::PublishBuilder::start)) and wait
    /// on each completion.
    ///
    /// Cancel safe: dropping the future while it waits for room leaves the waited-on publish in
    /// the window, and `publish` is then not enqueued.
    pub async fn push(&mut self, publish: impl Into<Publish>) -> Result<(), PublishError> {
        let publish = publish.into();
        self.ensure_slot().await?;
        let ticket = self
            .client
            .start_publish_ticket(publish, Some(self.client.ack_timeout))
            .await?;
        self.in_flight.push_back(ticket);
        Ok(())
    }

    /// Awaits and removes the oldest in-flight publish: `None` when the window is empty.
    ///
    /// ```no_run
    /// # async fn demo(mut window: mqtt_glide::PublishWindow<'_>) {
    /// while let Some(result) = window.wait_one().await {
    ///     if let Err(error) = result {
    ///         eprintln!("publish failed: {error} ({:?})", error.delivery);
    ///     }
    /// }
    /// # }
    /// ```
    ///
    /// Cancel safe: a dropped wait leaves the publish in the window.
    pub async fn wait_one(&mut self) -> Option<Result<PublishResponse, PublishError>> {
        let client = self.client;
        let ticket = self.in_flight.front_mut()?;
        // Popped only once answered: a dropped wait leaves the publish in the window.
        let result = client.wait_window_ticket(ticket).await;
        self.in_flight.pop_front();
        Some(result)
    }

    /// Awaits all remaining in-flight publishes (FIFO). Consumes the window.
    ///
    /// Stops at the first error and drops the remaining publishes: those already written go on,
    /// those still queued or waiting for the broker's Receive Maximum are not sent. The error says
    /// nothing about them; call [`Self::wait_one`] in a loop to see every result.
    pub async fn drain(mut self) -> Result<(), PublishError> {
        while let Some(result) = self.wait_one().await {
            result?;
        }
        Ok(())
    }

    async fn ensure_slot(&mut self) -> Result<(), PublishError> {
        while self.in_flight.len() >= self.capacity {
            if let Some(result) = self.wait_one().await {
                result?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroUsize};

    use bytes::Bytes;
    use futures_util::{SinkExt, StreamExt};

    use super::*;
    use crate::codec::{ConnectAck, DecodedFrame, Packet, QoS};
    use crate::connection::test_support::{accept_connect_send_connack_with, spawn_broker_once};
    use crate::test_util::{options_for, puback, spawn_puback_broker, start};

    #[tokio::test]
    async fn publish_window_fluent_qos1_pipeline_roundtrip() {
        let (port, observed) = spawn_puback_broker(NonZeroU16::new(16).expect("nz"), |packet| {
            packet.message.payload.clone()
        })
        .await;
        let (client, _rx, run) = start(options_for(port).receive_maximum(NonZeroU16::new(16).expect("nz"))).await;

        let mut pipe = client.publish_window(NonZeroUsize::new(4).expect("nz"));
        for i in 0..10u8 {
            pipe.push(Publish::new("t/window", Bytes::from(vec![i])).qos(QoS::AtLeastOnce))
                .await
                .expect("push");
        }
        pipe.drain().await.expect("drain");

        let frames = observed.lock().await.clone();
        assert_eq!(frames.len(), 10);
        for (i, payload) in frames.iter().enumerate() {
            assert_eq!(&**payload, &[i as u8]);
        }

        client.shutdown().await;
        let _ = run.await;
    }

    /// Window wider than the broker's Receive Maximum must wait for PUBACKs, not fail.
    /// (Default mosquitto advertises 20; examples use a window of 64.)
    #[tokio::test]
    async fn publish_window_wider_than_server_receive_maximum() {
        let port = spawn_broker_once(move |mut framed_read, mut framed_write| async move {
            let ack = ConnectAck {
                receive_max: NonZeroU16::new(2).expect("nz"),
                ..ConnectAck::default()
            };
            if !accept_connect_send_connack_with(&mut framed_read, &mut framed_write, ack).await {
                return;
            }
            loop {
                match framed_read.next().await {
                    Some(Ok((DecodedFrame::Publish(packet), _))) => {
                        let Some(id) = packet.meta.packet_id else {
                            continue;
                        };
                        // Delay so several publishes are queued while the window is full.
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                        let _ = framed_write.send(puback(id)).await;
                    }
                    Some(Ok((DecodedFrame::Control(Packet::Disconnect(_)), _))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
        })
        .await;

        let (client, _rx, run) = start(options_for(port)).await;

        let mut pipe = client.publish_window(NonZeroUsize::new(8).expect("nz"));
        for i in 0..20u8 {
            pipe.push(Publish::new("t/window-rm", Bytes::from(vec![i])).qos(QoS::AtLeastOnce))
                .await
                .expect("push must not fail on broker Receive Maximum");
        }
        pipe.drain()
            .await
            .expect("drain must not fail on broker Receive Maximum");

        client.shutdown().await;
        let _ = run.await;
    }

    #[tokio::test]
    async fn publish_window_push_message_api() {
        let port = crate::connection::test_support::spawn_mock_broker().await;
        let (client, _rx, run) = start(options_for(port)).await;

        let mut pipe = client.publish_window(NonZeroUsize::new(2).expect("nz"));
        pipe.push(crate::PublishMessage::new("t/raw", "a")).await.expect("push");
        assert_eq!(pipe.len(), 1);
        assert!(!pipe.is_empty());
        let first = pipe.wait_one().await.expect("one in flight");
        assert!(first.is_ok(), "{first:?}");
        assert!(pipe.wait_one().await.is_none(), "the window is empty");
        pipe.drain().await.expect("drain");

        client.shutdown().await;
        let _ = run.await;
    }

    #[tokio::test]
    async fn publish_batch_qos1_roundtrip() {
        let (port, observed) = spawn_puback_broker(NonZeroU16::new(16).expect("nz"), |packet| {
            packet.message.payload.clone()
        })
        .await;
        let (client, _rx, run) = start(options_for(port).receive_maximum(NonZeroU16::new(16).expect("nz"))).await;

        let messages = (0..5u8).map(|i| Publish::new("t/batch", Bytes::from(vec![i])).qos(QoS::AtLeastOnce));
        client
            .publish_batch(messages, NonZeroUsize::new(4).expect("nz"))
            .await
            .expect("publish_batch");

        let frames = observed.lock().await.clone();
        assert_eq!(frames.len(), 5);
        for (i, payload) in frames.iter().enumerate() {
            assert_eq!(&**payload, &[i as u8]);
        }

        client.shutdown().await;
        let _ = run.await;
    }

    /// Timing out a push that waits for room must not drop the publish it waited on.
    #[tokio::test]
    async fn a_cancelled_push_keeps_the_publish_it_waited_on() {
        let port = spawn_broker_once(move |mut framed_read, mut framed_write| async move {
            if !accept_connect_send_connack_with(&mut framed_read, &mut framed_write, ConnectAck::default()).await {
                return;
            }
            // Never answers a PUBLISH.
            while let Some(Ok(_)) = framed_read.next().await {}
        })
        .await;
        let (client, _rx, run) = start(options_for(port)).await;

        let mut pipe = client.publish_window(NonZeroUsize::new(1).expect("nz"));
        pipe.push(Publish::new("t/a", "a").qos(QoS::AtLeastOnce))
            .await
            .expect("push");
        let second = Publish::new("t/b", "b").qos(QoS::AtLeastOnce);
        let pushed = tokio::time::timeout(std::time::Duration::from_millis(50), pipe.push(second)).await;
        assert!(pushed.is_err(), "the window is full, the push waits");
        assert_eq!(pipe.len(), 1, "the first publish is still in the window");

        client.shutdown().await;
        let _ = run.await;
    }
}
