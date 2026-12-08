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

TLS goes through rustls with one of two crypto providers: `tls-rustls-aws-lc` (default) or `tls-rustls-ring`. With both enabled (another crate in your build left the default on, or `--all-features`), ring is used, since it is only ever enabled on purpose. The client builds its `ClientConfig` with `builder_with_provider` and does not rely on a process-global rustls default. To build without aws-lc-rs:

```toml
mqtt-glide = { version = "0.6", default-features = false, features = ["tls-rustls-ring"] }
```

MQTT over WebSocket (for networks that only let HTTP(S) out, or brokers behind an HTTP ingress) is behind the optional `websocket` feature; it adds `tokio-tungstenite` for the handshake and framing only:

```toml
mqtt-glide = { version = "0.6", features = ["websocket"] }
```

Then connect with `ws://broker:8080/mqtt` or `wss://broker/mqtt`.

Minimum supported Rust version: **1.88**. It is raised only in a minor release (before 1.0: a `0.x` bump), never in a patch release, and every raise is listed in the changelog.

Inbound messages go into any `InboundSink`; `tokio::sync::mpsc::Sender` works out of the box. For several consumer tasks draining one queue, enable `async-channel` or `flume` and hand the client that crate's `Sender`. Each feature ties your build to that crate's version, so an upgrade in mqtt-glide is a breaking change for you:

```toml
mqtt-glide = { version = "0.6", features = ["async-channel"] }
async-channel = "2"
```

Which one: `tokio::sync::mpsc` for one consumer. With several clients (brokers) feeding one queue that several consumers drain, async-channel was faster than flume in most cells of the [fan-in bench](benches/results/inbound-sinks.md), by up to 69%; flume was a few percent ahead in some cells with real per-message work. One `tokio::sync::mpsc` per worker, chosen by a hash of the topic, was faster still and keeps per-topic order. Cheap per-message work is fastest in `.on_inbound`, with no queue at all.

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

If the channel is full, the read task waits and the broker stops sending. That is backpressure working, not a stall. Nothing in your code has to be polled for the connection to stay alive.

`connect()` spawns the connection driver; the cloneable `MqttClient` handle is all your code keeps. Runnable versions of both flows live under [`examples/`](examples/); the tables further down are the reference for knobs and semantics.

## What makes it different

### What happens to an inbound QoS 1 message

1. The read task decodes the frame off the socket.
2. It pushes the message into your `InboundSink`, waiting if the sink is full.
3. Only once the sink has accepted it is `PUBACK` sent.
4. Your workers take it off the other end and do the work.

Step 3 after step 2 is the whole point, and the rest of this document calls it **enqueue-before-ack**. A client that acks at step 1 tells the broker "delivered" while the message still only exists inside the client. If the process dies there, the broker has already moved on. Here the broker keeps ownership until your queue has the message. The guarantee ends there: once the handoff succeeded, the message belongs to your application, and what happens to it afterwards is your responsibility.

### One handoff instead of two queues

Decoded messages go directly into your `InboundSink`: a `tokio::sync::mpsc` sender (or `flume` / `async-channel` with the feature), an inline handler, or your own implementation. There is no library-owned inbound queue in front of it to size, drain, or reason about.

### A slow consumer costs throughput, not the session

Read and write run as separate tasks on a split socket. While the read task waits on a full sink, the write task keeps sending `PINGREQ`, and the keep-alive watchdog knows the difference between "the broker is gone" and "we are busy". A backed-up consumer does not get you disconnected. It is not free: outbound `PUBACK`s wait until the sink accepts, and inbound frames (including `PINGRESP`) sit unread in the socket buffer while the read task is blocked; `receive_maximum` bounds how far behind it can fall.

| Concern | Approach |
|---------|----------|
| App API | Cloneable `MqttClient` (no polling) |
| I/O | Separate read and write tasks on a split socket |
| Inbound | Injectable `InboundSink` (e.g. `tokio::mpsc`, `flume` or `async-channel` with the feature) |
| QoS 1 ingress | enqueue-before-ack: `PUBACK` only after the sink accepts |
| Keep-alive under load | Write keeps sending `PINGREQ` while read waits on a full sink; liveness treats that stall as self-induced |
| Shutdown | Graceful drain, then `DISCONNECT` |
| Testing your service | In-process test broker and fault proxy (`testing` feature) |

### Your MQTT code gets tests, not mocks

Mocking the client only proves your code called a function. With the `testing` feature, a test starts a real MQTT 5 broker inside the test process in milliseconds, one per test, with no container. Your code connects to it as it would in production. The test then checks what the code published, plays the devices or services on the other side, and cuts the network, refuses connections or rejects publishes to see how the code copes. See [Testing your application](#testing-your-application).

## Design goals

- Clean drain: graceful shutdown without reaching into crate internals, and no "acked but not forwarded" window.
- Spec-backed: every normative statement of [OASIS MQTT 5.0](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) is listed in [`CONFORMANCE.md`](CONFORMANCE.md) with its scope for a client and the tests that check it. The page is generated from the `[MQTT-x.y.z-n]` references in the tests, and CI fails when it goes stale.
- Fuzzed: the codec is fuzzed with arbitrary broker input in arbitrary read sizes ([`fuzz/`](fuzz/README.md)).
- Auth stays outside: a `CredentialsProvider` hook for username and password, an `Authenticator` for enhanced authentication (SCRAM, Kerberos, a broker's own scheme). No OAuth, token manager or SASL mechanism lives in this crate.

Non-goals are deliberate rather than unfinished; the [feature matrix](#feature-matrix) lists them.

## Coming from rumqttc?

Three things change in your code.

### No `eventloop.poll()`

In a polled client the event loop is yours to drive: connection progress, keep-alive, and incoming publishes all happen as a side effect of your poll call. Here `connect()` spawns the driver and it owns the socket; your code only keeps `MqttClient` handles, which are cheap to clone. The connection lives as long as one of them: dropping the last ends it like `shutdown()`, except that the broker still publishes the Will.

### One queue instead of two

A polled loop hands you notifications that you forward into your own channel: two queues, two capacities, two places to get backpressure wrong. You pass your channel in at connect time instead, and the driver writes into it.

### Backpressure is a policy, not an accident

When a full application queue blocks the same loop that sends `PINGREQ`, a slow consumer can end the session. With read and write split, a slow consumer slows down reading only.

| In rumqttc | Here |
|------------|------|
| `EventLoop::poll()` in a task you own | Driver task spawned by `connect()` |
| `Event::Incoming(Packet::Publish(..))` from the poll loop | Messages arrive in the `InboundSink` you injected |
| `manual_acks` plus an explicit `ack(..)` call | `PUBACK` follows sink acceptance; nothing to call |
| Connection state inferred from polled events | `LifecycleHook`, or the `SessionPhase` watch (`client.session_phase()`) |
| `publish(..)` resolves when the request is queued for the event loop | `publish(..)` resolves when the frame is encoded into the write buffer (QoS 0; not necessarily flushed) or when `PUBACK` arrives (QoS 1) |
| The `PubAck` (reason code, Reason String) shows up in the poll loop, to be matched to the publish yourself | `publish(..).await` returns it: `PublishResponse` on success, `ClientError::PublishRejected` inside the `PublishError` on refusal |
| Request/response: match your own correlation data in the poll loop | `client.requester(topic)` then `request(..).await` |

### What it costs

No MQTT 3.1.1 and no QoS 2: both are out of scope, not pending. If you need either, rumqttc remains the better fit. Unacknowledged QoS 1 publishes are kept in memory only: they are resent after a reconnect into a resumed session (see [No session](#no-session)), but not after a process restart. Cross-process session resume needs a stable client ID (`.client_id("…")?` or `ClientId::try_new`) plus `clean_start(false)` and a non-zero `session_expiry`. rumqttc is also the far more widely deployed crate.

## Upgrading from 0.5

The compiler points at each of these:

- **Errors:** `AppError` is `ClientError`. Its four acknowledgement timeouts are one `Timeout(_)`, `InvalidRequest` is `Invalid`, `CommandChannelClosed` is `Stopped` and `SendFailed` is `ConnectionLost`. `ConnectionOutcome::Application(_)` is `Fatal(FatalError::…)`. `ConnectError::Transport(e)` (likewise `Auth`, `Protocol`, `Shutdown`) is `ConnectError::Failed(ConnectionOutcome::Transport(e))`, and options that cannot work are `ConnectError::InvalidOptions`. Error texts are an `ErrorDetail` instead of a `String`: `.message()` reads one, `"text".into()` builds one.
- **Shutdown:** `shutdown().await` returns nothing, so drop the `?`. It returns once the driver has finished: DISCONNECT sent, connection closed. Dropping the last handle now ends the connection too, and the broker publishes the Will.
- **Options:** `ConnectOptions` fields are private: `o.tcp_nodelay = false` becomes `o.tcp_nodelay(false)`. `keep_alive(30)` and `session_expiry(3600)` take whole seconds (`session_expiry(0)`: no session). The Will is one `WillMessage`: `.will(WillMessage::new(topic, payload).qos(q).retain(r))`.
- **Reconnect:** `StandardReconnectPolicy::new(delay, max_auth_backoff)` waited `delay` after every failure. `backoff(first, max)` instead doubles the wait from `first` up to `max`, each wait drawn between half and all of its step; `backoff(delay, delay)` comes closest to the old fixed delay. `mark_live`, `with_auth_failure_threshold` and the other auth-failure counters are gone: the driver sees itself how long a session lasted. A custom `ReconnectPolicy::delay_after` also takes a `&ReconnectContext`.
- **Renames:** `DisconnectReasonCode` is `DisconnectReason`, `SubscribeAckReason::is_granted` is `is_success`, `COMMAND_CHANNEL_CAPACITY` is `DEFAULT_COMMAND_CHANNEL_CAPACITY`, and `mqtt_glide::shared_filter::…` items are at the crate root. `InboundMessage` and `WillMessage` are built with `new` instead of a struct literal.

Some behaviour changes without a compile error. The default reconnect backs off: up to 1, 2, 4, 8 and 16 s, then 15 to 30 s. A broker that leaves an acknowledgement unanswered for `ack_stall_timeout` (30 s) is reconnected to. The client enforces its Receive Maximum and refuses control characters in the strings it sends. The [CHANGELOG](CHANGELOG.md) lists them all.

## Upgrading from 0.4

Three changes can affect existing code. One default changed: `receive_maximum` is `256` instead of `32`, so a broker may keep up to 256 inbound QoS 1 messages unacknowledged with this client (see [Receive Maximum](#receive-maximum)). `.options(|o| o.receive_maximum(NonZeroU16::new(32).unwrap()))` keeps the old window, for example for shared subscriptions with slow members. `ConnectOptions` and `ClientBuilder` are no longer `UnwindSafe`, because they can hold an `Authenticator`; code that moves them into `std::panic::catch_unwind` wraps them in `AssertUnwindSafe`. `Subscription` can no longer be built as a struct literal; use `Subscription::new(filter, qos)` or `(filter, qos)`. The rest of 0.5 is [enhanced authentication](#enhanced-authentication) with re-authentication, Response Information, socket buffer sizes, faster inbound QoS 1 and large publishes, and the `async-channel` feature; the [CHANGELOG](CHANGELOG.md#050---2026-11-02) has the details.

## Upgrading from 0.3

- **Publish results:** awaiting a publish returns `Result<PublishResponse, PublishError>` instead of `Result<(), AppError>`. The response carries the PUBACK (reason code, Reason String, User Properties, whether it answers a resend); the error carries the `ClientError` plus `delivery`, whether the broker can have the message. `PublishError` converts into `ClientError`, so `publish(..).await?` in a function returning `ClientError` needs no change; code that matches `Err(ClientError::…)` on a publish matches `err.error` instead.
- **Message properties:** a message's `properties` field is a `Properties` that derefs to `PublishProperties`. Reading and changing it is unchanged; a struct literal needs `props.into()`.
- **Broker reasons:** a broker DISCONNECT is `TransportError::BrokerDisconnect { reason, .. }` and a refused CONNACK `TransportError::ConnectRefused { reason, .. }`, with the reason code as a field instead of text inside `TransportError::Connection` or `ProtocolError::Violation`.
- **TLS:** `TlsConfig` is a struct; `TlsConfig::SystemRoots` becomes `TlsConfig::system_roots()`.
- **Reconnect:** the builder reconnects by default (`StandardReconnectPolicy::default()`); `.reconnect(NoReconnect)` keeps the old behaviour.

The [CHANGELOG](CHANGELOG.md#040---2026-10-19) has the details.

## Architecture

`connect()` gives you a handle and starts one driver over a single socket:

1. `MqttClient`: a cheap cloneable handle. It sends commands and does no socket I/O.
2. Write task: encodes `PUBLISH` / `SUBSCRIBE` / `PINGREQ` and everything else the client sends.
3. Read task: decodes frames, answers control packets itself, and passes application `PUBLISH` to your sink. It writes the `PUBACK`s of accepted messages itself, through the writer it shares with the write task, when the write task is not writing; otherwise the write task sends them ahead of your publishes.

The driver around these tasks (`Connection::run`) owns reconnects and credential refresh; neither is your code's job.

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

Why split read and write? A stalled handoff must not freeze keep-alive. The read task can sit on a sink push while the write task keeps sending `PINGREQ` and your publishes. A full sink still delays outbound `PUBACK`s (they wait on sink acceptance), and inbound frames sit unread in the socket buffer; the inbound receive window bounds how far that can grow, and control frames that were already decoded are handled before the next handoff wait.

## Defaults worth changing before production

The builder defaults are chosen for a predictable first run, not for a long-lived service. Three of them will surprise you:

### A new client ID every process (by default)

Without an explicit `client_id`, the builder mints a fresh UUID (`ClientId::from_prefix("glide")`). That ID is reused for reconnects inside the same process. For broker-side session resume across restarts, set a stable ID with `.client_id("my-service")?` (or `.client_id(ClientId::try_new("my-service")?)` on `ConnectOptions`) together with `clean_start(false)` and a non-zero `session_expiry`. Two processes must not share one ID: the broker hands the session to whichever connected last and ends the other connection with 0x8E Session taken over. `StandardReconnectPolicy` then waits its long delay rather than taking the session straight back, but during a rolling update one ID per pod (with a short `session_expiry`) avoids the takeover altogether.

### No session

`clean_start` is `true` and `session_expiry` is 0 (property omitted), so the broker drops your subscriptions and anything queued for you as soon as the connection ends. Resuming a session needs `clean_start(false)` plus a non-zero `session_expiry`; when CONNACK reports `session_present = false`, the client subscribes again to everything the application subscribed to.

A service restarted with `clean_start(false)`, the same client ID and an unexpired session resumes the session the broker kept for it, and receives what was queued meanwhile. The broker keeps that session's subscriptions as well, including ones the new version no longer wants. A service that changes its subscriptions between versions should unsubscribe the old filters, or connect once with Clean Start to discard the session.

What happens to your publishes when the connection drops and the client reconnects:

| Publish state at the drop | Clean Start (`true`) | Resumed session (`clean_start(false)`, `session_expiry` > 0) |
|---|---|---|
| Never sent (parked behind Receive Maximum, or still queued) | sent on the next connection | sent on the next connection |
| QoS 1 sent, `PUBACK` missing | fails with `ClientError::ConnectionLost` | resent in order with its original packet id and `DUP` set ([MQTT-4.4.0-1]) and what is left of its Message Expiry Interval (at least 1 s); fails with `ConnectionLost` if CONNACK reports no session, and with `PublishRefusedByDisconnect` once the broker has ended three connections in a row with a DISCONNECT that refuses a publish (`NotAuthorized`, `QuotaExceeded`, `PacketTooLarge`, ...) while it was the oldest unacknowledged one, or with `PublishUnanswered` once three connections in a row ended because the broker left it unacknowledged past `ack_stall_timeout` |

That holds for QoS 0 too: a value published during an outage arrives after it, and the subscribers take it for current. When a stale value is worse than none, as with live sensor readings, set `fail_fast_when_disconnected(true)` and publishes fail with `ClientError::NotConnected` until the connection is back.

A caller that stops waiting earlier (its `ack_timeout` ran out during a long reconnect backoff) gets `ClientError::Timeout`, and `PublishError::delivery` says which case it hit. For QoS 1, `Delivery::NotSent`: the publish had not been written, and it never will be, so publishing it again cannot duplicate it. `Delivery::Unknown`: it had been written; an unacknowledged one in a resumed session is still resent, so publishing it again yourself can deliver it twice. QoS 0 keeps no write state (it would cost QoS 0 throughput), so its timeout says `Unknown`; one not yet written is still never written afterwards. To wait for the PUBACK however long a reconnect takes, use `.ack_timeout(None)` on the publish, or `PublishCompletion::wait_for(None)`.

### Capacities sized for a few connections, not a pipeline

`command_channel_capacity` is `32` and `receive_maximum` is `256`. See [Flow control](#flow-control).

| Setting | Default | Change it when |
|---------|--------:|----------------|
| reconnect policy | `StandardReconnectPolicy::default()`: backoff from 1 s, doubling up to 30 s, with jitter; the first connect fails at once | other bounds (`StandardReconnectPolicy::backoff`), or `NoReconnect` for a one-shot tool whose dropped connection should stay dropped |
| `client_id` | random UUID | you need session resume across restarts (`.client_id("…")?`) |
| `clean_start` / `session_expiry` | `true` / `0` | same (needs the stable `client_id` too) |
| `topic_alias_maximum` / `outbound_topic_aliases` | `0` / `0` | long topics published or received often: aliases replace the topic bytes after the first message per connection |
| `fail_fast_when_disconnected` | `false` (queue) | a publish that cannot go out now is worthless, or you buffer yourself: commands then fail with `ClientError::NotConnected` during reconnects; check `client.is_connected()` for a snapshot |
| `command_channel_capacity` | `32` | you keep more than ~32 publishes in flight |
| `receive_maximum` | `256` | the broker is far away or messages arrive in large bursts (raise to 1024 or more); one slow member of a shared subscription should not hold many messages (lower it) |
| `keep_alive` | 60 s | your broker or NAT expects otherwise; with `0` set `tcp_keepalive`, or a dead path goes unnoticed |
| `connect_timeout` / `ack_timeout` | 5 s / 5 s | links are slow or the broker is far |
| `ack_stall_timeout` | 30 s | your broker can take longer than that to acknowledge anything at all (`None` turns the check off) |
| `graceful_disconnect_timeout` | 2 s | shutdown must flush a large backlog |
| `max_packet_size` (inbound) | 1 MiB | you accept larger payloads |
| `wait_connected` | `true` | you want `connect()` to return before CONNACK |

On `ClientBuilder` itself only `reconnect`, `client_id` (a string), `credentials`, `lifecycle`, the Will setters and `wait_connected` exist. Every other setting in the table, and the other opt-ins such as `follow_server_redirects` and `http_proxy`, is a field of [`ConnectOptions`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.ConnectOptions.html) (which lists the full set; `wait_connected` is not among them). Set them through [`ClientBuilder::options`](https://docs.rs/mqtt-glide/latest/mqtt_glide/builder/struct.ClientBuilder.html#method.options), or start from `ClientBuilder::from_options`:

```rust,no_run
# async fn demo() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
use std::time::Duration;

use mqtt_glide::ClientBuilder;

let client = ClientBuilder::new("mqtt://127.0.0.1:1883")?
    .client_id("my-service")?
    .options(|options| {
        options
            .clean_start(false)
            .session_expiry(3600)
            .fail_fast_when_disconnected(true)
            .topic_alias_maximum(16)
            .follow_server_redirects(true)
    })
    .discard_inbound()
    .connect()
    .await?;
# client.shutdown().await;
# Ok(())
# }
```

## Flow control

Three limits, easy to confuse, only two of them yours to set.

### Command channel capacity

`ConnectOptions::command_channel_capacity`, default `32`: how many commands may queue up for the write task. When it is full, `publish` / `send` / `subscribe` / `unsubscribe` and `PublishWindow::push` and `start_publish` wait up to `ack_timeout` for room (then `ClientError::Backpressure`), while `try_start_publish` fails fast with `ClientError::Backpressure`. Set it to at least the number of publishes you keep in flight.

### Receive Maximum

`ConnectOptions::receive_maximum`, default `256`: how many inbound QoS 1 messages the broker may leave unacknowledged with this client. mqtt-glide sends the `PUBACK` once the message is in your sink, so inbound QoS 1 throughput is at most this window per round trip to the broker: 256 at 1 ms is 256 000 msg/s, at 20 ms 12 800 msg/s. Raise it for distant brokers or large bursts. Lower it for shared subscriptions with slow members: each member can hold up to this many unacknowledged messages that no other member of the group can take. The window does not bound the client's memory; the sink does. A broker that sends a QoS 1 message while it is owed the whole window of `PUBACK`s breaks its side of the limit: the client disconnects it with 0x93 Receive Maximum exceeded (`ProtocolError::ReceiveMaximumExceeded`); the message is not delivered.

What a slow sink can hold is bounded by its own capacity, the read task's one message in hand, and `max_packet_size` per message. A decoded message usually costs about its wire size, payload and strings share the read buffer. Sharing has a flip side when you keep messages: a kept message holds the read buffer it came from, and with it the other messages read into that buffer, so a cache of small messages interleaved with large ones can hold far more than its own bytes. Copy what you keep for long (`Bytes::copy_from_slice`). User Properties are the exception: each costs about 70 bytes of heap however short it is, so a broker sending a 1 MiB PUBLISH packed with empty User Properties (5 bytes each on the wire) makes it about 14 MiB once decoded. If you do not trust the broker's publishers, size `max_packet_size` and the sink with that factor in mind.

### Outbound inflight

Not yours: the broker's Receive Maximum from `CONNACK` decides how many of your QoS 1 publishes can await `PUBACK` at once. Publishes beyond that window wait in order inside the write task (up to 32, then the command channel fills) and go out as `PUBACK`s free slots. They do not fail, and subscribe / unsubscribe are not held up behind them.

How many publishes you have in flight is an application decision, not a library option. That is what [`publish_window`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.PublishWindow.html) gives you.

Do not confuse `DEFAULT_RECEIVE_MAXIMUM` (`256`, on `ConnectOptions`) with the protocol default of `65535`, which applies when the wire property is absent. Internal write coalesce / soft-flush sizes are fixed; there is no env-var tuning in the library (`MQTT_COMPARE_*` is bench-only).

| Goal | What to set |
|------|-------------|
| Outbound pipeline / many concurrent `publish` | `command_channel_capacity` ≥ your in-flight count; prefer [`publish_window`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.PublishWindow.html) (or your own window over `start_publish`) |
| Inbound QoS 1 under load | Larger `receive_maximum`; keep the `InboundSink` draining (a full sink stalls decode and delays `PUBACK`) |
| Comparing against another client | Same receive window and request capacity as the peer; measure pipelined or concurrent QoS 1, not serial round-trips |

## API reference

The tables below are the lookup surface: which call to reach for, what it guarantees, and which defaults apply. Full signatures live on [docs.rs](https://docs.rs/mqtt-glide).

Prefer convenience (zero extra cost vs. the primitives underneath):

| Goal | API |
|------|-----|
| Connect | [`ClientBuilder`](https://docs.rs/mqtt-glide/latest/mqtt_glide/builder/struct.ClientBuilder.html): `.inbound_sink` / `.on_inbound` / `.discard_inbound` before `connect` |
| One publish | [`publish`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.MqttClient.html#method.publish) → `.await` (or `.send().await`) |
| Many publishes in flight | [`publish_window`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.PublishWindow.html) → `.push(Publish::new(..)).await` … `.drain().await` |
| Burst | [`publish_batch`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.MqttClient.html#method.publish_batch) → one call (`push` + `drain` under the hood) |
| Subscribe | [`subscribe`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.MqttClient.html#method.subscribe) / `subscribe_with_id` → per-filter reason codes plus the broker's Reason String and User Properties |
| Request / response | `client.requester(response_topic).await?` → `.request(topic, payload).await` resolves with the response |
| Receive + workers | `.inbound_sink(mpsc)` + your `recv` loop |
| Tiny sync inbound work | `.on_inbound(\|msg\| …)` (runs on the read task; keep it short) |

Power (same semantics, more control): [`connect`](https://docs.rs/mqtt-glide/latest/mqtt_glide/fn.connect.html), custom [`InboundSink`](https://docs.rs/mqtt-glide/latest/mqtt_glide/trait.InboundSink.html), [`send`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.MqttClient.html#method.send) / [`start_publish`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.MqttClient.html#method.start_publish) / [`try_start_publish`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.MqttClient.html#method.try_start_publish) + [`PublishCompletion`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.PublishCompletion.html).

### Publish paths

| Method | Role | Notes |
|--------|------|-------|
| `publish(topic, payload)` | Convenience one-shot | `.await` or `.send().await`; `.start().await` returns a `PublishCompletion` once queued, `.try_start()` without waiting at all. Default QoS 0. Setters: `.qos()`, `.retain()`, `.message_expiry(secs)`, `.user_property(name, value)` / `.user_properties(iter)`, `.content_type()`, `.response_topic()`, `.correlation_data()`. `.properties(...)` replaces the whole struct; call it before the other property setters. |
| `publish_window(n)` | Convenience pipeline | Sliding window over `start_publish` (no task per message). `.push(impl Into<Publish>)` waits for command-channel room. Always `.drain()` after the burst. |
| `publish_batch(msgs, n)` | Convenience burst | Internal window of capacity `n`; each message is an `impl Into<Publish>` carrying its own QoS / retain. |
| `send(publish)` | Power one-shot | Ready [`Publish`](https://docs.rs/mqtt-glide/latest/mqtt_glide/struct.Publish.html) value (also converts from a `PublishMessage`). |
| `start_publish` / `try_start_publish` + `PublishCompletion` | Power pipeline | Custom windowing / wait order. `start_publish` waits for command-channel room (up to `ack_timeout`); `try_start_publish` fails at once with `ClientError::Backpressure` on a full channel, like `try_send` on a channel. |
| `client.requester(topic)` → `request(topic, payload)` | Request / response | Subscribes once to `topic` (QoS 1, restored on reconnect); each request carries it as Response Topic with fresh Correlation Data and resolves with the matching `InboundMessage`. Setters: `.qos()`, `.timeout()` (default 10 s, then `ClientError::ResponseTimeout`), `.user_property()`, `.content_type()`, `.message_expiry()`. Responses never reach the inbound sink. A refused response topic fails with `ClientError::SubscribeRefused`; `close()` unsubscribes it, `ClientError::UnsubscribeRefused` if the broker refuses. |
| `Publish::reply_to(&request, payload)` | Answering side | `Some(Publish)` addressed to the request's Response Topic with its Correlation Data copied; `None` if the request carried no Response Topic. |

QoS 2 is rejected (`ClientError::Invalid`). Packet ID / `dup` are assigned by the driver.

A completed publish returns a `PublishResponse`: for QoS 1 the PUBACK's `reason()` (`Success` or `NoMatchingSubscribers`), `reason_string()` and `user_properties()` as the broker sent them, and `resent()` when the PUBACK answers a DUP resend after a reconnect (the message may then have reached subscribers twice). QoS 0 has no acknowledgement: `reason()` is `None`. A failed publish returns a `PublishError`: the `error` (`ClientError`), and `delivery`: `NotSent` (never written; publishing again cannot duplicate it), `Unknown` (written, no PUBACK, so it may be at the broker; also any QoS 0 timeout) or `Rejected` (the broker refused it with reason 0x80+, `ClientError::PublishRejected(PublishRejection)` with the reason code, Reason String and User Properties). `start` / `try_start` / `start_publish` / `try_start_publish` fail only before anything was sent (`Delivery::NotSent`). Set a per-publish acknowledgement timeout with `.ack_timeout(Some(d))`, or `None` to wait until the PUBACK or a definite failure.

### Inbound handoff

| API | When |
|-----|------|
| `.inbound_sink(tx)` | Normal apps: queue to workers (enqueue-before-ack) |
| `.on_inbound(handler)` | Inline on the read task: counters, filters, metrics, tiny sync work. Not for heavy processing (stalls decode/keepalive) |
| `.discard_inbound()` | Outbound-only / ignore inbound |
| Custom `InboundSink` | Special buffers, existing systems |

Each delivery is an `InboundMessage`: `topic`, `payload`, `properties`, plus `retain` (a retained message the broker sent because you subscribed, as opposed to a live one), `dup` (possible QoS 1 redelivery, e.g. after a reconnect into a resumed session) the delivered `qos`, and `subscription_ids` (the identifiers of the `subscribe_with_id` subscriptions it matched; empty otherwise). `Publish::from(msg)` republishes one.

### Subscribe, unsubscribe, shutdown

| Method | Notes |
|--------|-------|
| `subscribe(filters)` | `SubscribeResponse`: one reason code per filter (`reasons`, also via deref / `as_slice`) plus the SUBACK's `reason_string` and `user_properties`. A wildcard or shared filter the broker's CONNACK does not offer is not sent; it gets the reason code the broker would give (0xA2, 0x9E). Accepts `[("topic", QoS)]`, `[Subscription::new(...).no_local(true)]`, or a `Vec`. QoS 2 filters are rejected (`Invalid`). |
| `subscribe_with_id(id, filters)` | Same, tagging the filters with a Subscription Identifier (`1..=268_435_455`); matching inbound messages report it in `subscription_ids`. Kept across reconnects; `Invalid` if the broker announced no support. |
| `unsubscribe(filters)` | `UnsubscribeResponse`: per-filter `UNSUBACK` reason codes plus `reason_string` and `user_properties`. Accepts `["topic"]` / `Vec` / any `IntoIterator`. |
| `shutdown()` | Graceful drain, then `DISCONNECT`: queued publishes are sent, outbound QoS 1 waits for its `PUBACK`s and a SUBSCRIBE or UNSUBSCRIBE already sent for its acknowledgement, inbound keeps being delivered and acknowledged meanwhile. New commands fail with `ClientError::ShuttingDown`. Bounded by `graceful_disconnect_timeout`; `shutdown().await` returns when it is done (at most that budget plus 1 s), so a program may end right after it. Dropping the last handle does the same, but with `DISCONNECT` 0x04, so the broker publishes the Will. |

Shared filters: build with `shared_filter(group, topic)` (validates ShareName). To route inbound messages by filter, `topic_matches(filter, topic)` applies the MQTT matching rules (`+`, `#`, `$`-topics, `$share/…`); Subscription Identifiers (`subscribe_with_id`) let the broker do it instead.

A service that Kubernetes (or systemd) stops with SIGTERM loses nothing it acknowledged if it unsubscribes a shared group first, calls `shutdown()`, and keeps handling messages until the inbound channel ends: the channel closes once the driver has finished. [`graceful_shutdown.rs`](examples/graceful_shutdown.rs) shows the sequence, including when to skip the unsubscribe (persistent sessions).

Granted subscriptions are remembered and restored on reconnect whenever the broker holds no session for the client (Clean Start, or CONNACK without Session Present). Each `subscribe` call is repeated as its own SUBSCRIBE, so a broker that caps the filters per SUBSCRIBE (AWS IoT Core: 8) accepts the restore as it accepted the original; up to ten wait for their SUBACK at once. `SessionPhase::Connected` is published, and `is_connected()` turns true, once the broker answered every one of them, granted or refused. Inbound messages, your publishes and requests already flow meanwhile; a message you publish then can miss your own filters that are not back yet. A connection lost before every filter was answered leaves the rest to the next one, also when that one resumes the session the restore created. After a reconnect, `Connected` therefore means "connected, and every filter the broker allows is subscribed again"; on the first connect it only means "connected", and readiness is your own `subscribe` returning granted reason codes.

If the broker refuses a restored filter (for example after an ACL change), the connection stays up, and the other subscriptions and publishing keep working. The filter appears in `client.refused_subscriptions()`, a watch with the SUBACK reason code and Reason String, and is logged at `warn`. The client asks for it again on the same connection, first after about 5 s, then doubling up to every 5 minutes, until the broker grants it or you `unsubscribe` it, so a fixed ACL needs no restart. A filter the broker's CONNACK rules out (no Wildcard or Shared Subscriptions, or longer than its Maximum Packet Size) is not sent on that connection at all; it is listed with the reason and restored by the next connection that takes it. A non-empty list makes a good "degraded" health check. Only a broker that does not answer the SUBSCRIBE at all within `ack_timeout` makes the client reconnect.

### Hooks

| Trait / helper | Role |
|----------------|------|
| `CredentialsProvider` | Async `credentials()` before each `CONNECT`; `invalidate()` on CONNECT-level `NotAuthorized` only |
| `Authenticator` | Enhanced authentication (§4.12): `method()`, async `start()` per `CONNECT` and per re-authentication, an `AuthExchange` answering each broker challenge (`respond`) and checking the broker's final data (`finish`); `invalidate()` like the credentials. See [Enhanced authentication](#enhanced-authentication) |
| `ReconnectPolicy` | `delay_after(outcome, ctx) -> Option<Duration>` (`None` = stop); `ctx` has the attempt in a row and how long the session lasted. The outcome of a broker `DISCONNECT` or refused `CONNACK` includes the broker's Reason String (and Server Reference). Ready-made: `StandardReconnectPolicy` |
| `LifecycleHook` | Sync `Connected` / `Disconnected` side effects on the driver task; keep short (no await). `ClientBuilder` already waits for the first `Connected`. For async waits use the [`SessionPhase`](https://docs.rs/mqtt-glide/latest/mqtt_glide/enum.SessionPhase.html) watch (`client.session_phase()`, any client) and `client.is_connected()` for a snapshot |
| `InboundSink` | Injectable inbound handoff; built-ins: `tokio::mpsc`, `OnInboundSink` (`.on_inbound`), `flume` and `async-channel` (features). Custom sinks **MUST** be cancel-safe |

### TLS

An `mqtts://` (or `wss://`) URL verifies the broker against the operating system's root certificates. `ConnectOptions::tls(TlsConfig)` changes that for brokers on a private PKI and for brokers that want client certificates:

```rust,no_run
# async fn demo() -> Result<(), Box<dyn std::error::Error>> {
use mqtt_glide::{ClientBuilder, TlsConfig};

let tls = TlsConfig::ca_pem_file("/etc/mqtt/ca.pem")
    .client_auth_pem_files("/etc/mqtt/tls.crt", "/etc/mqtt/tls.key");
let client = ClientBuilder::new("mqtts://broker.internal:8883")?
    .options(|o| o.tls(tls))
    .discard_inbound()
    .connect()
    .await?;
# let _ = client;
# Ok(())
# }
```

- **Trust:** `ca_pem(bytes)` / `ca_pem_file(path)` trust that CA instead of the system roots; `.with_system_roots()` trusts both. The broker certificate is always verified; there is no option to skip that.
- **Client certificate (mutual TLS):** `client_auth_pem(chain, key)` / `client_auth_pem_files(chain, key)`; PKCS#8, PKCS#1 and SEC1 keys. The configuration's copy of the key is wiped from memory when it is dropped and never shows in `Debug`.
- **Rotation:** the `*_file` variants read the files on every connect, so a certificate renewed on disk (a Kubernetes Secret updated by cert-manager) is used from the next reconnect on. A missing file fails that attempt with `TransportError::Tls` naming the path.
- **ALPN:** `.alpn(["x-amzn-mqtt-ca"])`, e.g. for AWS IoT Core on port 443.
- **Server name:** `.server_name("broker.internal")` verifies the certificate against that name and sends it as SNI while the URL still says where to connect (a bare IP, a port-forward).

PEM given as bytes is checked when the `TlsConfig` is built (`TlsConfigError`); files are checked when they are read.

### Enhanced authentication

For brokers that authenticate in a challenge / response exchange (SCRAM, Kerberos, a scheme of their own) instead of, or besides, username and password. The crate runs the exchange; the mechanism is yours, behind `Authenticator` and `AuthExchange`:

```rust,no_run
# use bytes::Bytes;
# use mqtt_glide::{AuthError, AuthExchange, Authenticator};
# struct Scram;
# struct ScramExchange;
# impl Authenticator for Scram {
#     type Exchange = ScramExchange;
#     fn method(&self) -> &str { "SCRAM-SHA-256" }
#     async fn start(&self) -> Result<(ScramExchange, Option<Bytes>), AuthError> { Ok((ScramExchange, None)) }
# }
# impl AuthExchange for ScramExchange {
#     async fn respond(&mut self, _: Option<Bytes>) -> Result<Option<Bytes>, AuthError> { Ok(None) }
# }
# async fn demo() -> Result<(), Box<dyn std::error::Error>> {
use mqtt_glide::ClientBuilder;

let client = ClientBuilder::new("mqtts://broker.internal:8883")?
    .authenticator(Scram)
    .discard_inbound()
    .connect()
    .await?;

// Later, for example before a token runs out: a fresh exchange on the open connection.
client.reauthenticate().await?;
# Ok(())
# }
```

- **CONNECT:** carries `method()` and the data from `start()`. Each AUTH 0x18 challenge goes to `respond`, whose answer goes back as AUTH 0x18; nothing else is sent before the CONNACK. The CONNACK's data goes to `finish`, where a method like SCRAM checks the broker's signature. The whole exchange counts against `connect_timeout`.
- **Re-authentication:** `reauthenticate()` sends AUTH 0x19 and runs the same exchange next to the normal traffic: publishes, acknowledgements and inbound messages keep flowing. Answers are due within `ack_timeout`.
- **Failures:** a broker refusal (CONNACK 0x86 / 0x87 or DISCONNECT 0x87) is `AuthError::NotAuthorized` and calls `invalidate()`; 0x8C Bad authentication method is `AuthError::BadAuthenticationMethod`, which does not, and a CONNECT refused with it is retried after 15 to 30 s. The authenticator failing or distrusting the broker sends DISCONNECT 0x80 and closes the connection; the reconnect policy decides what follows, and the next connection authenticates afresh. Only a failing `start()` during a re-authentication leaves the connection alone, since nothing was sent yet.
- **Testing:** `TestBroker::enhanced_auth(method, |request| AuthStep::…)` scripts the broker side, re-authentication included. The crate's own broker tests run SCRAM-SHA-256 against EMQX, in the CONNECT and in a re-authentication.

### Examples

Broader flows live under [`examples/`](examples/) and are the better starting point than copying README snippets. Run any of them with `cargo run --example <name>`; they connect to `MQTT_GLIDE_BROKER` (default `mqtt://127.0.0.1:1883`).

| Example | Shows |
|---------|--------|
| [`subscribe.rs`](examples/subscribe.rs) | `inbound_sink`, `Subscription` options, receive, `unsubscribe`, `shutdown` |
| [`on_inbound.rs`](examples/on_inbound.rs) | Inline `.on_inbound` handler (read-task; keep short) |
| [`publish.rs`](examples/publish.rs) | `publish`, `Publish::new` + `send`, `publish_batch`, Will Message, shared filter |
| [`pipeline.rs`](examples/pipeline.rs) | `publish_window` + `.push(Publish::new(..))` / `.drain()` (mixed topics) |
| [`request_response.rs`](examples/request_response.rs) | `client.requester(topic)` + `request(..).await`, answering with `Publish::reply_to` |
| [`tls.rs`](examples/tls.rs) | `mqtts://` with system roots, or `TlsConfig` with a private CA, client certificate and ALPN |
| [`hooks.rs`](examples/hooks.rs) | `CredentialsProvider`, `LifecycleHook`, `StandardReconnectPolicy::backoff` |
| [`graceful_shutdown.rs`](examples/graceful_shutdown.rs) | SIGTERM handling: unsubscribe a shared group, `shutdown()`, drain the channel until it ends |

### Defaults and semantics

| Knob | Default | Notes |
|------|--------:|-------|
| `ack_timeout` | 5 s | Shared `PUBACK` / `SUBACK` / `UNSUBACK` await |
| `ack_stall_timeout` | 30 s | The oldest `PUBACK`, or a `SUBACK` / `UNSUBACK`, missing this long on a live connection ends it as `TransportError::Unresponsive` (a broker that keeps acknowledging, and time the client held things up, never count); `None` turns it off |
| Request timeout | 10 s | `DEFAULT_REQUEST_TIMEOUT`; per request via `.timeout(..)` |
| `connect_timeout` | 5 s | Shared TCP + TLS + `CONNACK` budget |
| `graceful_disconnect_timeout` | 2 s | Caps the whole `shutdown` drain: queued sends, outbound `PUBACK` wait, inbound delivery + `PUBACK` flush, `DISCONNECT` |
| Packet IDs | n/a | Reserved until matching ACK or session teardown (no reap-on-cancel) |
| Inbound QoS 1 `PUBACK` | n/a | Only after successful `InboundSink` push; custom `send` **MUST** be cancel-safe |
| Readiness | n/a | `ClientBuilder::connect` waits for the first `Connected` (`wait_connected`, default `true`); the low-level `connect` returns a `SessionPhase` watch instead. Use the hook or the watch for side effects, not both |
| `CredentialsProvider::invalidate` | no-op | On `CONNACK` `NotAuthorized` / `BadUserNameOrPassword` and on a broker `DISCONNECT` `NotAuthorized`, which brokers also send for an ACL violation with valid credentials; never on a `SUBACK` refusal |
| `Authenticator::invalidate` | no-op | Same rule as `CredentialsProvider::invalidate`, plus when `AuthExchange::finish` rejects the broker |

`StandardReconnectPolicy`: each failed attempt in a row doubles the delay from the first one up to the maximum (1 s and 30 s by default), of which a random half is waited, so a fleet does not redial a recovering broker in lockstep. A session that stayed up for the maximum (at most 30 s) ends the streak, and its loss is redialled within the first delay. Rate limits, quotas, bans (CONNACK 0x8A, 0x97, 0x9F; DISCONNECT 0x9F) and a session takeover wait half to all of the maximum at once. After an outage the client may return up to the maximum after the broker; a publish that waits longer than its `ack_timeout` fails with `ClientError::Timeout`. Credential cache clearing is `CredentialsProvider::invalidate`, not this policy.

Custom `InboundSink` cancel safety: built-ins (`tokio::mpsc`, `OnInboundSink`, `flume`, `async-channel`) are fine. If you implement `InboundSink`, dropping `send()` before `Ok(())` **MUST** mean the message was not accepted by your consumer. On shutdown the driver may drop a pending send and will withhold `PUBACK` in that case. `.on_inbound` runs on the connection read task; keep the handler short or use a channel sink.

Spec **SHOULD**s this client adopts: `CONNACK` within `connect_timeout`; `PINGRESP` watchdog (~1× Keep Alive) with handoff-stall exemption, ending the connection as `TransportError::Unresponsive`. A full socket the broker keeps draining counts as a live broker, so a backlog on a slow uplink does not end it. Bytes the kernel accepted whole but has not sent yet cannot be seen: if a burst of that size takes longer than Keep Alive (or `ack_stall_timeout`, for a QoS 1 publish) to go out, set a longer one or a smaller `tcp_send_buffer_size`.

## Testing your application

The `testing` feature (meant for `[dev-dependencies]`, no extra dependencies) lets the tests of a service built on mqtt-glide run against real MQTT, without a broker container and without mocking the client. Such a test can answer three questions:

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

The two helpers:

- `testing::TestBroker`: an in-process MQTT 5 broker on a free local port. It routes between its clients (wildcards, retained messages, Wills with their Will Delay, `$share` groups, No Local), records what clients publish (`received`, `wait_for_publishes`), shows who is connected and subscribed (`connected_clients`, `subscriptions`, `wait_for_connects`, `wait_for_subscription`), injects messages (`publish`), and simulates trouble: `drop_client` / `drop_connections` (network cut), `disconnect_all(reason)`, `refuse_connections(reason)`, `reject_publishes(reason)`, `ack_publishes(|publish| PubAck::new(..).reason_string(..))` (a chosen PUBACK per message: 0x10 No Matching Subscribers, a Reason String, User Properties), `refuse_subscription(filter, reason)`, `refuse_unsubscribe(filter, reason)`, `withhold_pubacks(true)` (PUBACKs lost on the way, so the client resends with DUP), `session_expiry(Some(..))` (the broker's own Session Expiry Interval in CONNACK). It keeps to the client's Receive Maximum and honours Retain Handling and Retain As Published. Sessions work like on a real broker: a client with a Session Expiry Interval resumes its subscriptions, gets unacknowledged deliveries again with DUP and the QoS 1 messages that arrived while it was away (`has_session(client_id)`; `ReceivedPublish::dup` shows resends). A client that asks for Response Information gets `responses/<client id>`; `enhanced_auth(method, |request| AuthStep::…)` scripts enhanced authentication, re-authentication included. It is a test double, not a broker to run: sessions live in memory only, username and password are not checked, and there is no QoS 2 and no Subscription Identifiers.
- `testing::FaultProxy`: a TCP proxy in front of any broker (the `TestBroker` or a real one) that adds latency, stalls silently, splits packets at arbitrary bytes, resets connections or refuses new ones, switched at runtime.

The `TestBroker` checks your service, not mqtt-glide: it shares the crate's codec, so it cannot catch the crate's own misreadings of the spec. That is what the tests against real brokers and [`CONFORMANCE.md`](CONFORMANCE.md) are for.

## Metrics

With the `stats` feature, `client.stats()` returns what the connection has done since `connect`, across reconnects:

- **Connection:** sessions established, failed attempts, lost sessions, keep-alive pings.
- **Outbound:** publishes per QoS, resends after a reconnect, PUBACKs accepted and rejected, PUBACKs that came after the caller gave up (`late_acks`), and right now: publishes waiting for their PUBACK, publishes waiting for a slot in the broker's Receive Maximum, commands queued for the connection.
- **Inbound:** publishes per QoS, duplicates, how often and how long the inbound sink was full.
- **Bytes** in each direction.

The crate does not choose a metrics system for you. Read the snapshot on each scrape (a few dozen atomic loads) and hand the numbers to Prometheus, OpenTelemetry or a log line. Without the feature the counting is compiled out. With it on, each counted event is a relaxed load and store on a counter that only the task owning it writes: no lock, no read-modify-write, and no cache line shared with other connections. An interleaved on/off comparison found no difference beyond the run-to-run spread.

```toml
mqtt-glide = { version = "0.6", features = ["stats"] }
```

```rust,no_run
# #[cfg(feature = "stats")]
# fn demo(client: &mqtt_glide::MqttClient) {
let stats = client.stats();
let reconnects = stats.connection.connects.saturating_sub(1);
let broker_is_slow = stats.outbound.awaiting_quota > 0;
let consumer_held_up_the_broker_for = stats.inbound.handoff_stall_time;
# let _ = (reconnects, broker_is_slow, consumer_held_up_the_broker_for);
# }
```

## Feature matrix

The authoritative answer to "does it do X?", including the things it deliberately does not do.

Legend: ✅ supported · ⚠️ partial / deferred · ❌ not implemented (open or out of scope)

| Area | Status | Notes |
|------|:------:|-------|
| MQTT 5 wire (`CONNECT`…`DISCONNECT`, QoS 0/1) | ✅ | MQTT 3.1.1 out of scope |
| Shared subscriptions (`$share/…`) | ✅ | Caller builds the filter; `shared_filter` validates ShareName |
| Topic filter wildcards | ✅ | Client validates `+` / `#` placement before encode; `topic_matches` matches a topic against a filter |
| Publish properties (expiry, user props, content type, `response_topic`, `correlation_data`) | ✅ | On `PublishProperties` (a message holds them as `Properties`, allocated only when set); setters on `Publish` |
| TLS (rustls) | ✅ | System roots by default; `TlsConfig` for a private CA, client certificates (mutual TLS), ALPN and a server name override. Feature-selected crypto provider |
| Reconnect / credentials hooks | ✅ | Traits + optional helpers |
| Enqueue-before-ack + `InboundSink` | ✅ | Product backpressure policy |
| Cap / Receive Maximum flow control | ✅ | See [Flow control](#flow-control) |
| Inbound Maximum Packet Size | ✅ | CONNECT advertises [`DEFAULT_MAX_PACKET_SIZE`](https://docs.rs/mqtt-glide/latest/mqtt_glide/constant.DEFAULT_MAX_PACKET_SIZE.html) (1 MiB) by default; override via `ConnectOptions::max_packet_size`. Broker CONNACK limit applies outbound only |
| Graceful `shutdown` | ✅ | Budget via `graceful_disconnect_timeout` |
| Subscription identifiers | ✅ | `subscribe_with_id(id, filters)`; inbound `InboundMessage::subscription_ids`; kept across resubscribe; refused when CONNACK says unsupported |
| Request/response | ✅ | `client.requester(response_topic)` → `request(topic, payload).await` resolves with the response (correlation handled, responses bypass the inbound sink, `ResponseTimeout`); `Publish::reply_to(&request, payload)` on the answering side. Opt-in `request_response_information(true)` asks the broker for a response topic prefix (`SessionParams::response_information`) |
| Will message (`CONNECT`) | ✅ | `.will(WillMessage::new(topic, payload).qos(..).retain(..))`; QoS 0\|1 |
| Socket buffers (`SO_SNDBUF` / `SO_RCVBUF`) | ✅ opt-in | `ConnectOptions::tcp_send_buffer_size` / `tcp_recv_buffer_size`, set before the TCP handshake; unset, the OS default (with its autotuning) applies |
| TCP keepalive | ✅ opt-in | `ConnectOptions::tcp_keepalive(Some(TcpKeepalive::new(idle, interval, retries)))`; on Linux also `TCP_USER_TIMEOUT` for the same total. For connections with MQTT Keep Alive off |
| Broker diagnostics (Reason String, User Properties) | ✅ | Passed through on `PUBACK` rejections (`PublishRejection`), `SUBACK` / `UNSUBACK` (`SubscribeResponse` / `UnsubscribeResponse`), and in the outcome of a broker `DISCONNECT` / refused `CONNACK`. The client's own outbound `DISCONNECT` carries no reason string |
| Client counters (`MqttClient::stats`) | ✅ opt-in | `stats` feature; see [Metrics](#metrics). No dependencies, no metrics system chosen for you |
| Test helpers (`TestBroker`, `FaultProxy`) | ✅ opt-in | `testing` feature; see [Testing your application](#testing-your-application) |
| HTTP proxy (`CONNECT` tunnel) | ✅ opt-in | `ConnectOptions::http_proxy(Some(HttpProxy::parse("http://user:pass@proxy:3128")?))`; TLS / WebSocket run end to end through the tunnel; Basic auth optional. A refusal is `TransportError::ProxyRefused { status, .. }`; the default policy stops after three 407s in a row. Not read from `HTTP(S)_PROXY`. SOCKS not supported |
| Server redirection (§4.11) | ✅ opt-in | `follow_server_redirects(true)`: CONNACK / DISCONNECT 0x9C (Use another server, next connection only) or 0x9D (Server moved, for good) with a Server Reference reconnects there at once; scheme, TLS and WebSocket path stay, at most five redirects in a row. Off: reported in the outcome |
| Enhanced AUTH (`AUTH` packets, re-authentication) | ✅ opt-in | `Authenticator` / `AuthExchange` run the challenge / response exchange in CONNECT; `client.reauthenticate()` on the open connection. The mechanism (SCRAM, Kerberos, …) is the application's; SCRAM-SHA-256 tested against EMQX |
| WebSockets | ✅ opt-in | `websocket` feature: `ws://host[:port]/path` / `wss://…` (subprotocol `mqtt`, binary frames, §6). `wss` uses the same rustls setup as `mqtts`. Without the feature such URLs fail to parse |
| Topic Alias | ✅ opt-in | Inbound: `topic_alias_maximum(n)`, resolved before delivery. Outbound: `outbound_topic_aliases(n)`, capped by the broker's maximum, LRU rebinding. Per connection, reset on reconnect |
| QoS 2 | ❌ | Rejected at the API (no 4-way handshake / store-and-forward) |
| Persistent sessions / DUP redelivery | ✅ in process | Resumed sessions resend unacknowledged QoS 1 with `DUP` and original ids ([MQTT-4.4.0-1]); state is in memory, not persisted across restarts. Needs a stable client ID (`.client_id("…")?` / `ClientId::try_new`; `ClientId::from_prefix` always mints a fresh UUID), `clean_start(false)` and a non-zero `session_expiry`. A restarted process resumes the broker's session (queued messages arrive, old subscriptions stay); the old process's unacknowledged publishes are gone |

Broker-dependent: Message Expiry *drop after interval* (property round-trip is tested), shared-sub rebalancing under handoff stall, redelivery after unclean disconnect (client guarantees enqueue-before-ack only).

## Performance

All results and the reading guide: [`BENCHMARKS.md`](BENCHMARKS.md). How to run them yourself: [`benches/README.md`](benches/README.md).

Mosquitto `2.1.2-alpine` with its default flow control, 256 B, QoS 1. Linux in a Podman VM on Apple M5 Max, client on 4 pinned vCPUs, broker and publisher on their own. Median of 5 runs, clients taking turns (msg/s · CPU ns/msg; **bold** = best in row):

| Scenario | glide | rumqttc-v5-next 0.34.0 | mqtt5 0.50.0 |
|----------|------:|--------:|------:|
| 8 callers sharing one client | **148 635** · **7 429** | 137 952 · 7 727 | 83 025 · 13 476 |
| 64 callers sharing one client | **245 808** · **5 970** | 162 071 · 9 578 | 114 131 · 14 295 |
| 512 callers sharing one client | **245 557** · **6 006** | 162 979 · 9 483 | 114 442 · 14 324 |
| 50 000 msg/s offered, p50 / p99 | **642 / 1 624 µs** · **18 619** | 832 / 1 870 µs · 21 993 | 826 / 1 879 µs · 27 229 |
| Receiving, PUBACK after the app queue | **102 461** · **3 550** | 102 166 · 4 698 | n/a |

- glide publishes fastest and cheapest at every caller count and has the lowest latency at a fixed load. Against a broker that is never the bottleneck (mock), its pipelined publishing is 5 to 22× the peers'.
- Receiving, all three reach Mosquitto's ceiling (about 100k msg/s at QoS 1); glide at the least CPU per message.

[`BENCHMARKS.md`](BENCHMARKS.md) also has the mock-broker ceiling, Mosquitto without flow control, a broker with its own in-flight cap, payload sizes up to 16 KiB, the fairness rules and an x86 cross-check; [which inbound sink](benches/results/inbound-sinks.md) to use with several brokers has its own page.

The wire codec alone, without broker or client, is measured by `cargo bench --bench codec_throughput` ([`benches/README.md`](benches/README.md)).

Throughput knobs live under [Flow control](#flow-control); the `MQTT_COMPARE_*` variables configure the bench harness and have no effect on the library.

## License

Licensed under either of

- Apache License, Version 2.0 ([`LICENSE-APACHE`](LICENSE-APACHE) or https://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([`LICENSE-MIT`](LICENSE-MIT) or https://opensource.org/licenses/MIT)

at your option.
