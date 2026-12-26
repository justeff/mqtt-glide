<p align="center">
  <img src="https://raw.githubusercontent.com/justeff/mqtt-glide/main/assets/banner.jpg" alt="mqtt-glide: the smooth, lightweight and reliable MQTT client" width="800">
</p>

<p align="center">
  <a href="https://crates.io/crates/mqtt-glide"><img src="https://img.shields.io/crates/v/mqtt-glide.svg" alt="crates.io"></a>
  <a href="https://docs.rs/mqtt-glide"><img src="https://docs.rs/mqtt-glide/badge.svg" alt="docs.rs"></a>
  <a href="https://github.com/justeff/mqtt-glide/actions/workflows/ci.yml"><img src="https://github.com/justeff/mqtt-glide/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/crates/msrv/mqtt-glide.svg" alt="MSRV">
  <a href="#license"><img src="https://img.shields.io/crates/l/mqtt-glide.svg" alt="license: MIT OR Apache-2.0"></a>
  <a href="https://github.com/justeff/mqtt-glide/commits/main"><img src="https://img.shields.io/github/commit-activity/m/justeff/mqtt-glide.svg" alt="commit activity"></a>
</p>

# mqtt-glide

An MQTT 5 client for Tokio. You connect once, get a cloneable handle, and publish and receive from your own tasks. There is no event loop your application has to poll.

Inbound messages go to a sink you provide: a channel, or a closure that runs inline. For QoS 1, mqtt-glide sends `PUBACK` only after that sink has accepted the message, so a message the broker considers delivered is already in your queue, not in flight somewhere inside the client.

MQTT 5 only, QoS 0 and 1, over TCP, TLS or (opt-in) WebSocket. No MQTT 3.1.1, no QoS 2 and no `no_std`; see the [feature matrix](#feature-matrix) before you adopt it.

## Install

```toml
[dependencies]
mqtt-glide = "0.6"
tokio = { version = "1", features = ["rt-multi-thread", "macros", "net", "time"] }
```

| Feature | Adds |
|---------|------|
| `tls-rustls-aws-lc` (default), `tls-rustls-ring` | The rustls crypto provider for `mqtts://`; with both on, ring is used. Without aws-lc-rs: `default-features = false, features = ["tls-rustls-ring"]` |
| `websocket` | `ws://` and `wss://` broker URLs, for networks that only let HTTP(S) out |
| `async-channel`, `flume` | An `InboundSink` for that crate's `Sender`, for several consumers draining one queue; cheap work per message can run in `.on_inbound` on the read task, without a queue. Ties your build to that crate's version |
| `testing` | An in-process test broker and fault proxy for your tests; see [Testing your application](#testing-your-application) |
| `stats` | `client.stats()`: counters to hand to your metrics system; compiled out without the feature |

Minimum supported Rust version: **1.88**. It is raised only in a minor release, and every raise is listed in the changelog.

## Quickstart

Connect, publish once, shut down. No event loop to drive:

```rust,no_run
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use mqtt_glide::{ClientBuilder, QoS};

    let client = ClientBuilder::new("mqtt://127.0.0.1:1883")?
        .discard_inbound()
        .connect()
        .await?;

    client
        .publish("sensors/room1/temp", "22.5")
        .qos(QoS::AtLeastOnce)
        .send()
        .await?;

    client.shutdown().await;
    Ok(())
}
```

Receiving is the mirror image: hand the client a channel sender, then read the receiver wherever you like.

```rust,no_run
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use mqtt_glide::{ClientBuilder, InboundMessage, QoS};

    let (tx, mut rx) = tokio::sync::mpsc::channel::<InboundMessage>(1024);

    let client = ClientBuilder::new("mqtt://127.0.0.1:1883")?
        .inbound_sink(tx)
        .connect()
        .await?;

    client.subscribe([("sensors/+/temp", QoS::AtLeastOnce)]).await?;

    // For QoS 1, PUBACK goes out after this channel accepted the message,
    // not when it was decoded off the socket.
    while let Some(msg) = rx.recv().await {
        println!("{}: {} bytes", msg.topic, msg.payload.len());
    }

    client.shutdown().await;
    Ok(())
}
```

If the channel is full, the read task waits and the broker stops sending. That is backpressure working, not a stall. Runnable versions of these flows and more live under [`examples/`](#examples); the reference is on [docs.rs](https://docs.rs/mqtt-glide).

## What makes it different

### Enqueue-before-ack

1. The read task decodes a QoS 1 message off the socket.
2. It pushes the message into your `InboundSink`, waiting if the sink is full.
3. Only once the sink has accepted it is `PUBACK` sent.
4. Your workers take it off the other end and do the work.

A client that acks at step 1 tells the broker "delivered" while the message still only exists inside the client. If the process dies there, the broker has already moved on. Here the broker keeps ownership until your queue has the message. From then on it belongs to your application. There is no library-owned inbound queue in front of your sink to size, drain or reason about.

### A slow consumer costs throughput, not the session

`connect()` spawns a driver that owns the socket, reconnects and credential refresh; your code keeps only the cloneable `MqttClient` handle. Reading and writing run as separate tasks on a split socket:

```text
                 +---------------------------+
                 |   MqttClient (handle)     |  clone it, share it
                 +-------------+-------------+
                               | commands
                               v
        +----------------------+----------------------+
        |              connection driver              |
        |     keep-alive · reconnect · credentials    |
        +----------+----------------------+-----------+
                   |                      |
              write task              read task
            encode + flush         decode + route
                   |                      |
                   |                      +---> InboundSink (your queue)
                   |                      |
                   +-----------+----------+
                               |
                  one TCP/TLS socket (split)
```

While the read task waits on a full sink, the write task keeps sending `PINGREQ` and your publishes, and the keep-alive watchdog tells "the broker is gone" apart from "we are busy". A backed-up consumer slows down reading; it does not get you disconnected. Acknowledgements in both directions and request responses still wait for the sink, so do not await a publish or request in the loop that drains it; `receive_maximum` bounds how far behind the read side can fall.

### Your MQTT code gets tests, not mocks

Mocking the client only proves your code called a function. With the `testing` feature, a test starts a real MQTT 5 broker inside the test process in milliseconds, one per test, with no container. Your code connects to it as it would in production. See [Testing your application](#testing-your-application).

### Spec-backed and fuzzed

Every normative statement of [OASIS MQTT 5.0](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) is listed in [`CONFORMANCE.md`](CONFORMANCE.md) with its scope for a client and the tests that check it; CI fails when the page goes stale. The codec is fuzzed with arbitrary broker input in arbitrary read sizes ([`fuzz/`](fuzz/README.md)). Authentication stays outside the crate: a `CredentialsProvider` for username and password, an `Authenticator` for enhanced authentication (SCRAM, Kerberos, a broker's own scheme).

## Coming from rumqttc?

There is no event loop to poll, you pass your own channel in instead of forwarding notifications into it, and a slow consumer slows down reading instead of starving `PINGREQ`.

| In rumqttc | Here |
|------------|------|
| `EventLoop::poll()` in a task you own | Driver task spawned by `connect()`; the connection lives as long as an `MqttClient` handle |
| `Event::Incoming(Packet::Publish(..))` from the poll loop | Messages arrive in the `InboundSink` you injected |
| `manual_acks` plus an explicit `ack(..)` call | `PUBACK` follows sink acceptance; nothing to call |
| Connection state inferred from polled events | `LifecycleHook`, or the `SessionPhase` watch (`client.session_phase()`) |
| `publish(..)` resolves when the request is queued for the event loop | `publish(..).await` resolves once the frame is in the write buffer (QoS 0) or with the `PUBACK` (QoS 1): `PublishResponse`, or a `PublishError` with the broker's refusal |
| Request/response: match your own correlation data in the poll loop | `client.requester(topic)` then `request(..).await` |

What it costs: no MQTT 3.1.1 and no QoS 2. Both are out of scope, not pending; if you need either, rumqttc remains the better fit. Unacknowledged QoS 1 publishes are kept in memory only: they are resent after a reconnect into a resumed session, not after a process restart. rumqttc is also the far more widely deployed crate.

## Upgrading from 0.5

The compiler points at the API changes; the [CHANGELOG](CHANGELOG.md) lists each with its replacement. Some behaviour changes without a compile error:

- The default reconnect backs off: about 1, 2, 4, 8 and 16 s, then 15 to 30 s.
- A broker that leaves an acknowledgement unanswered for `ack_stall_timeout` (30 s) is reconnected to.
- Dropping the last handle ends the connection like `shutdown()`, except that the broker publishes the Will.
- The client enforces its Receive Maximum and refuses control characters in the strings it sends; `ClientId::from_prefix` panics on them.

## Before production

The defaults are chosen for a predictable first run, not for a long-lived service:

- **A new client ID every process.** For broker-side session resume across restarts, set a stable one (`.client_id("my-service")?`). Two processes must not share one: the broker ends the older connection with 0x8E Session taken over.
- **No session.** `clean_start` is `true` and `session_expiry_interval` is `0`, so the broker forgets your subscriptions and anything queued for you when the connection ends. Resuming needs `clean_start(false)` and a non-zero `session_expiry_interval`; after a restart also the stable client ID.
- **Publishes wait out an outage.** A publish made while disconnected is sent once the connection is back, if its caller still waits for it (`ack_timeout`, 5 s; `.ack_timeout(None)` waits as long as it takes). That holds for QoS 0 too, and subscribers take a late value for current. With `fail_fast_when_disconnected(true)` publishes not sent yet fail with `ClientError::NotConnected` instead, also those already waiting when the connection drops.

| Setting | Default | Change it when |
|---------|--------:|----------------|
| reconnect policy | backoff from 1 s, doubling up to 30 s, with jitter; the first connect fails at once | other bounds (`StandardReconnectPolicy::backoff`), or `NoReconnect` for a one-shot tool |
| `client_id` | random UUID | you need session resume across restarts |
| `clean_start` / `session_expiry_interval` | `true` / `0` | same (needs the stable `client_id` too) |
| `fail_fast_when_disconnected` | `false` (queue) | a publish that cannot go out now is worthless |
| `command_channel_capacity` | `32` | you keep more publishes in flight than that; see [`publish_window`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.PublishWindow.html) |
| `receive_maximum` | `256` | the broker is far away or messages arrive in large bursts (raise it); slow members of a shared subscription should not hold many messages (lower it) |
| `keep_alive` | 60 s | your broker or NAT expects otherwise; with `0` set `tcp_keepalive` |
| `connect_timeout` / `ack_timeout` | 5 s / 5 s | links are slow or the broker is far |
| `ack_stall_timeout` | 30 s | your broker can take longer than that to acknowledge anything (`None` turns the check off) |
| `shutdown_timeout` | 2 s | shutdown must flush a large backlog |
| `maximum_packet_size` (inbound) | 1 MiB | you accept larger payloads |
| `topic_alias_maximum` / `outbound_topic_alias_maximum` | `0` / `0` | long topics published or received often |

`ClientBuilder` sets the reconnect policy, client ID, credentials, authenticator, lifecycle hook, Will and `wait_connected`; everything else is a [`ConnectOptions`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.ConnectOptions.html) setter, reached through `.options`:

```rust,no_run
# async fn demo() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use mqtt_glide::ClientBuilder;

let client = ClientBuilder::new("mqtt://127.0.0.1:1883")?
    .client_id("my-service")?
    .options(|options| {
        options
            .clean_start(false)
            .session_expiry_interval(3600)
            .fail_fast_when_disconnected(true)
    })
    .discard_inbound()
    .connect()
    .await?;
# client.shutdown().await;
# Ok(())
# }
```

A service that Kubernetes or systemd stops with SIGTERM loses nothing it acknowledged if it unsubscribes a shared group, calls `shutdown()` and handles messages until the inbound channel ends; [`graceful_shutdown.rs`](examples/graceful_shutdown.rs) shows the sequence.

## Testing your application

The `testing` feature (for `[dev-dependencies]`, no extra dependencies) lets the tests of a service built on mqtt-glide run against real MQTT, without a broker container and without mocking the client. Such a test can answer three questions:

- **Does the service publish the right thing?** Topic, payload, QoS, retain flag and properties of everything it sent.
- **Does it react to what arrives?** The test publishes as a device or another service would, so the service's subscriptions and wildcards are exercised too.
- **Does it survive trouble?** A dropped network, a broker that refuses connections or rejects publishes (as a wrong ACL would), latency, a silent stall, or packets cut at arbitrary bytes.

```toml
[dev-dependencies]
mqtt-glide = { version = "0.6", features = ["testing"] }
```

A test for a service that switches lights on command and reports their state:

```rust,no_run
# #[cfg(feature = "testing")]
# async fn demo() -> Result<(), Box<dyn std::error::Error>> {
# async fn start_light_service(_broker_url: String) {}
use std::time::Duration;
use mqtt_glide::{Publish, QoS, testing::TestBroker};

const WAIT: Duration = Duration::from_secs(2);

let broker = TestBroker::start().await?;
start_light_service(broker.url()).await; // your code, connecting as client ID "lights"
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
# Ok(())
# }
```

[`examples/testing.rs`](examples/testing.rs) runs it against a small light service. `TestBroker` routes like a broker (wildcards, retained messages, Wills, `$share` groups, sessions that resume) and can cut connections, refuse them, reject publishes or subscriptions, or withhold `PUBACK`s. `FaultProxy` sits in front of any broker and adds latency, silent stalls, split packets and resets. The full lists are in the [`testing` docs](https://docs.rs/mqtt-glide/latest/mqtt_glide/testing/index.html).

`TestBroker` is a test double, not a broker to run, and it checks your service, not mqtt-glide: it shares the crate's codec. The crate itself is tested against real brokers and [`CONFORMANCE.md`](CONFORMANCE.md).

## Examples

Run any of them with `cargo run --example <name>`; they connect to `MQTT_GLIDE_BROKER` (default `mqtt://127.0.0.1:1883`).

| Example | Shows |
|---------|-------|
| [`subscribe.rs`](examples/subscribe.rs) | `inbound_sink`, `Subscription` options, a shared filter, receive, `unsubscribe` |
| [`on_inbound.rs`](examples/on_inbound.rs) | Inline `.on_inbound` handler on the read task |
| [`publish.rs`](examples/publish.rs) | `publish` with properties, `Publish::new` + `send`, `publish_batch`, Will Message |
| [`pipeline.rs`](examples/pipeline.rs) | Many publishes in flight with `publish_window` |
| [`request_response.rs`](examples/request_response.rs) | `client.requester(topic)` + `request(..)`, answering with `Publish::reply_to` |
| [`tls.rs`](examples/tls.rs) | `mqtts://` with system roots, or `TlsConfig` with a private CA, client certificate and ALPN |
| [`hooks.rs`](examples/hooks.rs) | `CredentialsProvider`, `LifecycleHook`, `StandardReconnectPolicy::backoff` |
| [`graceful_shutdown.rs`](examples/graceful_shutdown.rs) | SIGTERM: unsubscribe a shared group, `shutdown()`, drain the channel |
| [`testing.rs`](examples/testing.rs) | A service tested against `TestBroker` (`--features testing`, no broker needed) |

## Feature matrix

Legend: ✅ supported · ❌ not implemented (out of scope)

| Area | Status | Notes |
|------|:------:|-------|
| MQTT 5, QoS 0 and 1 | ✅ | MQTT 3.1.1 out of scope |
| QoS 2 | ❌ | Rejected at the API |
| TLS (rustls) | ✅ | System roots, private CA, client certificates, ALPN, server name override |
| WebSocket | ✅ opt-in | `websocket` feature |
| HTTP proxy (`CONNECT` tunnel) | ✅ opt-in | `ConnectOptions::http_proxy`; not read from `HTTP(S)_PROXY`; no SOCKS |
| Shared subscriptions, wildcards | ✅ | `shared_filter`, `topic_matches` |
| Subscription Identifiers | ✅ | `subscribe_with_id` |
| Request / response | ✅ | `client.requester(..)`, `Publish::reply_to` |
| Will message | ✅ | `WillMessage`, QoS 0 or 1 |
| Topic Alias | ✅ opt-in | Inbound and outbound, per connection |
| Persistent sessions | ✅ in process | Unacknowledged QoS 1 resent with `DUP` after a reconnect; kept in memory, not across restarts |
| Enhanced authentication | ✅ opt-in | `Authenticator`, `client.reauthenticate()`; the mechanism is yours |
| Server redirection | ✅ opt-in | `follow_server_redirects(true)` |
| Reason Strings, User Properties | ✅ | On every acknowledgement; the Reason String also on a broker `DISCONNECT` or refused `CONNACK` |
| Graceful shutdown | ✅ | Drain, then `DISCONNECT`, within `shutdown_timeout` |
| TCP keepalive, socket buffers | ✅ opt-in | `tcp_keepalive`, `tcp_send_buffer_size` / `tcp_recv_buffer_size` |
| Client counters | ✅ opt-in | `stats` feature |
| Test helpers | ✅ opt-in | `testing` feature |

Up to the broker: dropping messages after their Message Expiry Interval, rebalancing a shared subscription while one member is slow, and redelivering after an unclean disconnect.

## Performance

Mosquitto `2.1.2-alpine` with its default flow control, 256 B, QoS 1. Linux on an Intel Core Ultra 7 258V laptop, client on 2 pinned P-cores, broker and publisher on one each. Median of 5 runs, clients taking turns (msg/s · CPU ns/msg; **bold** = best in row):

| Scenario | glide | rumqttc-v5-next 0.34.0 | mqtt5 0.50.0 |
|----------|------:|--------:|------:|
| 8 callers sharing one client | **331 667** · **4 047** | 219 416 · 5 539 | 167 515 · 8 567 |
| 64 callers sharing one client | **362 616** · **3 961** | 234 304 · 6 310 | 179 111 · 8 657 |
| 512 callers sharing one client | **360 898** · **3 945** | 236 607 · 6 212 | 179 145 · 8 613 |
| 50 000 msg/s offered, p50 / p99 | **133 / 232 µs** · **4 884** | 208 / 354 µs · 6 914 | 259 / 475 µs · 9 153 |
| Receiving, Mosquitto is the limit | 184 746 · **2 959** | **197 721** · 3 861 | n/a |
| Receiving, broker not the limit (mock) | **3 979 295** · **254** | 303 602 · 3 388 | n/a |

- glide publishes fastest and cheapest at every caller count and has the lowest latency at a fixed load. Against a broker that is never the bottleneck (mock), its pipelined publishing is 6 to 11× the peers'.
- Receiving from Mosquitto, the broker is the limit: rumqttc gets 7 % more messages through, glide needs 23 % less CPU per message. Where the broker is not the limit (mock), glide receives 13× as much. Both rows send the PUBACK once the message is in the app's queue, which mqtt5 cannot; the numbers with PUBACK on decode are in the benchmarks.

[`BENCHMARKS.md`](BENCHMARKS.md) has the other scenarios and the fairness rules; [`benches/README.md`](benches/README.md) how to run them yourself.

## License

Licensed under either of

- Apache License, Version 2.0 ([`LICENSE-APACHE`](LICENSE-APACHE) or https://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([`LICENSE-MIT`](LICENSE-MIT) or https://opensource.org/licenses/MIT)

at your option.
