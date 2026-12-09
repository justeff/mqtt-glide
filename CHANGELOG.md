# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- `ConnectOptions` fields are private, so the client can change how it keeps them: set them with the setters; `Debug` still shows them. Migration: `options.tcp_nodelay = false` → `options.tcp_nodelay(false)`. Settings that are off by default (Will, HTTP proxy, authenticator, TLS, TCP keepalive) cannot be unset on existing options: build the options without them
- MQTT intervals are whole seconds in their wire type: `keep_alive(u16)` (was `Duration`; `0` turns it off) and `session_expiry(u32)` (was `Option<Duration>`; `0` ends the session with the connection, `u32::MAX` keeps it), as `message_expiry` and `will_delay_interval` already were; `will_delay_interval(0)` now leaves the property out, which means the same. `SessionParams::keep_alive` is `u16` (was `Duration`). Timeouts the client measures itself stay `Duration`. `WillMessage::payload_format_indicator` is a `bool` like the one in `PublishProperties`. Migration: `.keep_alive(Duration::from_secs(30))` → `.keep_alive(30)`, `.session_expiry(Some(Duration::from_secs(3600)))` → `.session_expiry(3600)`, `.session_expiry(None)` → `.session_expiry(0)`, `Some(true)` → `true` for the Will's indicator
- The Will is set in one place: `ConnectOptions::will` and `ClientBuilder::will` take a `WillMessage`; `will_qos`, `will_retain`, `will_delay_interval` and `ConnectOptions::will_message` are gone (the first three did nothing when called before `will`). Migration: `.will(topic, payload).will_qos(q).will_retain(r)` → `.will(WillMessage::new(topic, payload).qos(q).retain(r))`
- `ClientError::Backpressure` names what is full with a `BackpressureKind` (`CommandQueue`, `PacketIdentifiers`, `Reauthentication`) instead of a text. `TransportError::Connection` holds an `ErrorDetail`: its text, and the `std::io::ErrorKind` when an I/O error caused it (`TimedOut` for a TCP, proxy, WebSocket or CONNACK step, or a re-authentication, that ran out of time; TLS failures stay `TransportError::Tls`). Migration: match `Backpressure(_)` as before or on the kind; read `failure.message()` / `failure.kind()`; `Connection("text".into())` still builds one
- Error details are an `ErrorDetail` instead of a `String` in `AuthError::Provider`, `TransportError::Tls`, `ProtocolError::Decode` and `Violation`, and `TlsConfigError::InvalidPem` and `Rejected`: it displays the same text, and keeps the error that caused it (`get_ref()`, for example the `rustls::Error` behind a refused certificate) and the `std::io::ErrorKind` of an I/O cause (`kind()`), so a program can tell a missing certificate file from a refused one. Migration: read `detail.message()` where a `String` was matched; `Provider("text".into())` still builds one, and `ErrorDetail::from_error(error)` wraps a provider's own error
- Call errors and the reasons a connection ended are separate types. `AppError` is `ClientError`, with only what a call can return: the four acknowledgement timeouts are one `Timeout(Duration)`, `InvalidRequest(String)` is `Invalid(ErrorDetail)`, `CommandChannelClosed` is `Stopped`, and `SendFailed` is `ConnectionLost` (the session phase says why the connection broke). Why the client itself stopped is `ConnectionOutcome::Fatal(FatalError)` (was `Application(AppError)`): `InboundSinkClosed`, `InvalidOptions`, `SessionPresentInconsistent` (no longer carries a text) and `Internal` (an `ErrorDetail`), which also takes a failed driver task (was `TaskJoin`); its `category()` stays `"app"`. `ConnectError` no longer mirrors `ConnectionOutcome`: `InvalidOptions(ErrorDetail)` for options or a sink that cannot work, `Failed(ConnectionOutcome)` when `ClientBuilder::connect` saw the first connection fail. Migration: rename `AppError` to `ClientError`; match `Timeout(_)` for the timeouts; `ConnectionOutcome::Application(_)` becomes `Fatal(_)`; `ConnectError::Transport(e)` becomes `ConnectError::Failed(ConnectionOutcome::Transport(e))` (likewise `Auth`, `Protocol` and `Shutdown`). `?` and `.into()` from the five error types into `ConnectError`, and from `ConnectError` into `ConnectionOutcome`, are gone: wrap them in `ConnectError::Failed(ConnectionOutcome::…)`, and match `Failed(outcome)` and `InvalidOptions(_)` to unpack. `PublishWindow::wait_one` on an empty window fails with `ClientError::Invalid` (was `AppError::Internal`)
- `MqttClient::shutdown()` returns nothing instead of a `Result` that was always `Ok(())`, and only once the driver has finished: drain done, DISCONNECT sent, connection closed (at most `graceful_disconnect_timeout` plus 1 s). Before, it returned as soon as shutdown was requested, and a program that ended right after it cut the drain short: no DISCONNECT, and the broker published the Will. Migration: drop the `?` or `.expect(..)` after `shutdown().await`; code that waited for the driver itself can stop doing so
- `DisconnectReasonCode` is `DisconnectReason`, like the other reason codes, and every reason code has `is_success()` (`SubscribeAckReason::is_granted` is gone; use `is_success()`). `ConnectAckReason` keeps its `Unknown(u8)`: a refusal with a code newer than the client stays a refusal
- `InboundMessage` and `WillMessage` are `#[non_exhaustive]`, so they can carry more later. Migration: build them with `InboundMessage::new(topic, payload)` (new) or `WillMessage::new`, then set fields or call setters, instead of a struct literal
- `COMMAND_CHANNEL_CAPACITY` is `DEFAULT_COMMAND_CHANNEL_CAPACITY`, and it and `DEFAULT_MAX_PACKET_SIZE` have the types of the options they default (`NonZeroUsize`, `NonZeroU32`). Migration: rename, and `.get()` where a plain number is needed
- `ReconnectPolicy::delay_after` takes a `ReconnectContext` (the attempt in a row, how long the session lasted), and `stable_after` says when a session ends the streak. Migration: add `_ctx: &ReconnectContext`
- `StandardReconnectPolicy` holds no state and is `Copy`: `new(delay, max_auth_backoff)` is now `backoff(first, max)`, whose delays grow (`backoff(delay, delay)` comes closest to the old fixed delay); `DEFAULT_RECONNECT_DELAY` is `DEFAULT_FIRST_DELAY`, plus `DEFAULT_MAX_DELAY`
- `MqttClient::requester` reports a refused response topic as `ClientError::SubscribeRefused` instead of `InvalidRequest` (now `ClientError::Invalid`)
- An HTTP proxy that refuses the tunnel is `TransportError::ProxyRefused { status, .. }` instead of a `TransportError::Connection` text. `StandardReconnectPolicy` tries a 407 three times, 15 to 30 s apart, then stops: the proxy credentials are fixed, and repeating them can lock the account. The driver logs a warning whenever its policy gives up
- `InboundTrySendError` is `#[non_exhaustive]`, as the other error enums are, so a later variant does not break a sink's callers. Migration: add a `_` arm where one is matched outside the crate
- `AuthError::NotAuthorized` and `BadAuthenticationMethod` carry the broker's Reason String (`reason_string`), which was only logged. Migration: match `NotAuthorized { .. }`; an `Authenticator` returns `AuthError::not_authorized()`
- 0x8C Bad authentication method is `AuthError::BadAuthenticationMethod` in a CONNACK (was `TransportError::ConnectRefused`) and in a DISCONNECT (was `AuthError::NotAuthorized`), and no longer calls `invalidate()`; a CONNECT refused with it is retried after 15 to 30 s
- Reconnects back off: `StandardReconnectPolicy::default()` waits about 1, 2, 4, 8 and 16 s, then 15 to 30 s, instead of 1 s each time, so a fleet no longer redials a recovering broker in lockstep. A session that stayed up 30 s starts over. Rate limits, quotas and bans (CONNACK 0x8A, 0x97, 0x9F; DISCONNECT 0x9F) and a session takeover wait 15 to 30 s at once
- Auth failures no longer add up over the life of the process: a broker that ends every long session with 0x87 (an expired token) is redialled within a second each time, not after 30 s from the tenth time on
- A broker that does not answer ends the connection as `TransportError::Unresponsive` (with `Awaited::PingResp` or `Awaited::WriteProgress`) instead of a `TransportError::Connection` text
- A broker that leaves the oldest QoS 1 publish in flight, or a SUBSCRIBE or UNSUBSCRIBE, unanswered for `ack_stall_timeout` (default 30 s) now ends the connection as `TransportError::Unresponsive`, and the client reconnects; before, each dropped publish kept a slot of the window until the client stopped sending. A resumed session resends the publish and gives it up with `ClientError::PublishUnanswered` after three such connections in a row (refusing DISCONNECTs count too). `ack_stall_timeout(None)` turns this off. With Keep Alive off the same timeout bounds a write the broker stopped reading
- Dropping the last `MqttClient` (clones and `Requester`s count) shuts the connection down like `shutdown()`, except that the broker still publishes the Will (DISCONNECT 0x04); before, the connection stayed open and reconnected for good. Keep a handle as long as you read the inbound sink. `MqttClient` is `#[must_use]`
- A request waiting for its response ends as soon as the driver stops for good, with `ClientError::ShuttingDown` after `shutdown()` or `ClientError::ConnectionLost` when the reconnect policy gave up, instead of `ClientError::ResponseTimeout` once its timeout ran out
- A QoS 1 resend (DUP) after a reconnect that the broker refuses fails as `Delivery::Unknown`, not `Delivery::Rejected`: the first transmission may have been delivered
- Control characters (U+0001 to U+001F, U+007F to U+009F) and Unicode non-characters are refused in every string the client sends (`ClientError::Invalid`, `ClientIdError::DisallowedCharacter`, `AuthError::Provider` for a user name; `ClientId::from_prefix` panics on them, so validate a dynamic prefix with `ClientId::try_new`), as U+0000 already was: Mosquitto and HiveMQ close the connection over them (§1.5.4). Inbound strings with them are still delivered
- A broker that sends a QoS 1 PUBLISH while it is owed the client's Receive Maximum of PUBACKs is disconnected with 0x93 (`ProtocolError::ReceiveMaximumExceeded`); the message is not delivered. Before, the client took every message. A PUBACK still waiting in the client's write buffer counts as sent, so on a stalled uplink the check can let such a message through
- The Session Expiry Interval a broker answers in CONNACK is applied: with 0, unacknowledged QoS 1 publishes fail as `ConnectionLost` when the connection is lost instead of after the reconnect; above 0 with Clean Start 0 they are resent, though the client asked for no session
- `publish().await`, `subscribe` and `unsubscribe` are bounded by one `ack_timeout` for the wait for room in the command channel and the wait for the acknowledgement together, instead of up to twice it; a publish's own `ack_timeout` (also `None`) now bounds its wait for room too
- TLS without certificate files keeps its configuration across reconnects: the OS trust store is loaded once (and again after a failed handshake), and reconnects resume the TLS session. Certificate files are still read on every connect, now once more after a short pause on any read error, not only for a key that does not fit its chain
- A client without a Client Identifier keeps the one the broker assigned for its reconnects instead of asking for a new one each time, and after a redirect asks the other server; `connect` accepts `clean_start(false)` without a client id, so such a session is resumed on reconnects
- Subscriptions are restored after a reconnect by the running session: inbound messages, publishes and requests flow while the SUBSCRIBEs wait for their answers, and `Connected` follows once the broker answered all of them. Before, everything waited for the restore, and an application that took the next message only after its own publish completed stalled it until the reconnect. A session that ends before the restore was answered counts as a failed connect, as before. `fail_fast_when_disconnected` takes commands from the CONNACK on, also while `is_connected()` is still `false` during the restore
- Restore SUBSCRIBEs are split to the broker's Maximum Packet Size in linear time, without encoding each part again per filter
- A publish's `ack_timeout` may end up to about 20 ms late instead of about one millisecond: the deadline task takes in new deadlines every 10 ms and reads the clock once per batch instead of once per publish, which takes up to a fifth off the CPU time per QoS 1 publish with two runtime workers on the mock broker
- The read task hands the PUBACKs it reads in one go to the write task as one message instead of one each, which takes a tenth off the CPU time per QoS 1 publish on the mock broker

### Removed

- `StandardReconnectPolicy::mark_live` (the driver now sees how long a session lasted), `record_subscribe_auth_failure`, `consecutive_auth_failures`, `with_auth_failure_threshold`, `auth_failure_threshold`, `DEFAULT_AUTH_FAILURE_THRESHOLD` and `DEFAULT_MAX_AUTH_BACKOFF`
- `SessionParams::from_connack`: it was `true` on every session, so it told nothing. Migration: drop `from_connack: true` from `SessionParams` patterns
- The module paths `mqtt_glide::shared_filter::…` (and the other helper modules) that leaked next to the crate-root items: `mqtt_glide::shared_filter::ShareNameError` is `mqtt_glide::ShareNameError`

### Added

- `mqtt_glide::bytes` and `mqtt_glide::bytestring`: the crates behind `Bytes` payloads and `ByteString` topics, at the versions the API uses
- `ConnectionOutcome` implements `std::error::Error` (so `run()`'s error goes into `Box<dyn Error>` with `?`); `ConnectError` is `Clone`, `PartialEq` and `Eq`; the builder state `InboundSinkReady` is `Debug`
- `ReconnectContext` (with `same_in_row`), `StandardReconnectPolicy::backoff`, `DEFAULT_FIRST_DELAY`, `DEFAULT_MAX_DELAY`
- `TransportError::Unresponsive` with `Awaited`
- `ConnectOptions::ack_stall_timeout` and `DEFAULT_ACK_STALL_TIMEOUT`, `ClientError::PublishUnanswered`
- `ShutdownError::ClientDropped`
- `ClientError::SubscribeRefused` (a `RefusedSubscription`: filter, reason code, Reason String) and `ClientError::UnsubscribeRefused { reason, reason_string }`
- `TransportError::ProxyRefused`, `AuthError::BadAuthenticationMethod`, `ProtocolError::ReceiveMaximumExceeded`, `ClientIdError::DisallowedCharacter`
- `SessionParams::client_id`, `SessionParams::session_expiry`
- `TestBroker::refuse_unsubscribe`, `TestBroker::session_expiry` (`Option<u32>` seconds)
- `ConnectOptions::tcp_keepalive` with `TcpKeepalive` (idle, interval, retries; on Linux also `TCP_USER_TIMEOUT`), so a connection with MQTT Keep Alive off still notices a dead network path

### Fixed

- A slow uplink with a backlog longer than Keep Alive no longer ends the connection as a missing PINGRESP while the broker keeps reading
- `shutdown()`: a PUBACK, SUBACK or UNSUBACK that arrives while it drains completes its request instead of failing as `ConnectionLost`, and a SUBSCRIBE or UNSUBSCRIBE already sent waits for its acknowledgement before the DISCONNECT
- `Requester::close` reports an unsubscribe the broker refused (`ClientError::UnsubscribeRefused`) instead of `Ok(())`; the subscription remains and its messages reach the inbound sink
- A decoder without a Maximum Packet Size (`testing::TestBroker`) reserves memory as a packet's bytes arrive, not the up to 256 MiB its header announces
- Broker text in error messages (Reason String, Server Reference) has its control characters escaped
- `connect` refuses a host given to `HttpProxy::new` that is no host name or address, such as `proxy:3128` (`ConnectError::InvalidOptions`), instead of failing the name lookup on every attempt
- `testing::TestBroker` honours Retain Handling (no retained messages with 2, or with 1 for a subscription that exists) and Retain As Published (forwarded messages keep RETAIN)
- `testing::TestBroker` keeps to the client's Receive Maximum: further QoS 1 deliveries wait for a PUBACK ([MQTT-3.3.4-9])
- An inbound PUBLISH (or a Will) whose Response Topic is empty or has a wildcard is a malformed packet (DISCONNECT 0x81) instead of reaching the application ([MQTT-3.3.2-14])
- A successful CONNACK with Authentication Data to a client that sent no Authentication Method is a protocol error (DISCONNECT 0x82), like one naming a method ([MQTT-4.12.0-6])
- `connect` refuses a Will whose User Properties make it longer than a CONNECT can carry (`ConnectError::InvalidOptions`) instead of failing every attempt with a protocol error; a CONNECT that cannot be encoded stops the driver instead of being retried
- A `reauthenticate()` call queued just as its connection ended fails as `ClientError::ConnectionLost` instead of running an exchange on the next connection
- At most one DISCONNECT goes out, also when the `shutdown()` budget runs out while the drain's DISCONNECT waits for the socket ([MQTT-3.14.4-1]); a `shutdown()` that cuts short the flush in front of a protocol-error DISCONNECT still sends it with its reason (so the broker publishes the Will) instead of none or a Normal Disconnection
- A broker DISCONNECT that the client read before its own write failed on the closing socket decides the outcome (a session takeover backs off longer, 0x87 drops the cached credentials) instead of the write error
- A refused subscription is not asked for again while an UNSUBSCRIBE or SUBSCRIBE of the application for the same filter waits for its answer: sent behind it, the retry undid the application's request on the broker. Retries go out at most ten at a time
- A retry whose SUBACK waits unread behind messages the application is slow to take no longer ends the connection after `ack_timeout`: as for the ack watchdog, time in which the client held the answer up does not count
- A connection lost while it restored subscriptions no longer loses the filters the broker had not answered yet: the next connection asks for them also when it resumes the session the restore created (Session Present = 1), and `Connected` waits for their answer
- Publishes parked behind the broker's Receive Maximum go out in writes of at most about 1 MiB when a large window frees at once, as a burst of new publishes does, instead of all in one buffer
- An outbound Topic Alias holds its own copy of the topic: a bridge that republishes inbound messages no longer keeps each inbound PUBLISH (payload included) in memory for as long as its topic stays bound
- Over WebSocket a large packet goes out in frames of at most 64 KiB, as the burst limit already promised, instead of one frame as large as the packet that a server's frame limit could refuse
- With one runtime worker, publishes awaited by many tasks at once share a write instead of taking one (and one system call) each; on the mock broker that is up to four times the throughput and a p99 of 0.4 ms instead of 50 ms
- A wait on a full inbound handoff that ended just before a keep-alive tick no longer ends the connection as a missing PINGRESP; a busy read task now also gives the broker another interval, as it already did for acknowledgements
- The first PINGREQ of a connection is due one Keep Alive after the CONNECT (or the last AUTH answer), not after the CONNACK, so a slow CONNACK no longer stretches the first interval past what the broker allows
- A `LifecycleHook` that panics no longer aborts the process: the hook is not called a second time while the driver unwinds
- A `command_channel_capacity` larger than Tokio's channel can hold fails `connect` with `ConnectError::InvalidOptions` instead of panicking, and `publish_window` with a huge limit no longer tries to allocate it up front
- A Will whose Payload Format Indicator says UTF-8 but whose payload is not fails `connect` with `ConnectError::InvalidOptions`, instead of being refused by the broker (CONNACK 0x99) on every attempt
- A `subscribe` or `unsubscribe` queued right behind publishes whose write failed fails with `ClientError::ConnectionLost` (`ShuttingDown` when a shutdown cut the write short) instead of `Stopped`, which read as a client that had shut down
- `ClientStats::inbound` no longer counts a QoS 2 PUBLISH, which the client refuses as a protocol error, as a QoS 1 publish or a duplicate
- When a write failed on the closing socket, a closed inbound sink, a refused re-authentication or a protocol violation of the broker the read task saw is the reason the connection ended: the client stops (`FatalError::InboundSinkClosed`), applies its auth handling or reports `ConnectionOutcome::Protocol`, instead of reconnecting after a transport error
- An `invalidate()` of a `CredentialsProvider` or `Authenticator` that does not return no longer stops the reconnects: the client waits for it at most `connect_timeout`
- A `shutdown()` drain that waits for acknowledgements longer than the Keep Alive sends PINGREQs, so the broker does not close the connection for silence (and publish the Will) before the DISCONNECT
- `reauthenticate()` counts the broker's `ack_timeout` from when its AUTH was written, not from when it was queued: an AUTH that waited behind a large publish or a slow socket no longer fails with `ClientError::Timeout` and closes the connection
- A connection the broker refused (or whose handshake failed) is closed at once instead of being held open through the reconnect delay
- An HTTP proxy that sends interim 1xx responses before its `200` no longer fails the connection (RFC 9110 §15.2)
- A `Requester` whose last clone is dropped without `close()` unsubscribes from its response topic in the background (best effort; `close().await` confirms it), so messages on it are no longer swallowed and the subscription is not restored on every reconnect. A `close()` and a new requester for the same topic no longer race to leave the new one unsubscribed, and a response counts only on the topic its request named
- `TestBroker` follows the spec more closely: it publishes the Will of a connection taken over by another with the same Client Identifier or ended with a DISCONNECT other than 0x00, holds a Will back for its Will Delay Interval (cancelled when the client resumes its session), never sends a client a packet above its Maximum Packet Size, records and routes a publish before acknowledging it, no longer offers Subscription Identifiers it never delivers, and `drop_client` cuts the connection without sending what was still queued. `FaultProxy` passes a broker's close on as a close instead of a reset (so a refusal arrives whole), and `reset_all` also ends connections still being dialled upstream
- `TestBroker` refuses a SUBSCRIBE with No Local on a shared subscription, a Protocol Error ([MQTT-3.8.3-4])
- `TestBroker` answers a SUBSCRIBE or UNSUBSCRIBE without a Topic Filter, or with a Subscription Identifier twice or of 0, with 0x82 Protocol Error instead of 0x81 ([MQTT-3.8.3-2], [MQTT-3.10.3-2], §3.8.2.1.2)
- A protocol-error DISCONNECT goes out with its reason also when the connection ends during the flush in front of it, or when the `shutdown()` budget runs out while the read task's request for it still waits, so the broker logs the error (and publishes the Will) instead of seeing an abrupt close or a Normal Disconnection. A SUBACK or UNSUBACK the client cannot accept no longer drops the PUBACKs queued behind it, which left an acknowledged publish to be resent or failed
- Publishes the previous connection never sent go out in writes of at most about 1 MiB when the new broker's window takes them all, instead of all in one buffer; and a `shutdown()` that cuts their resend short fails those the new broker's Maximum QoS or Retain Available rule out, instead of sending them in the drain ([MQTT-3.2.2-11], [MQTT-3.2.2-14])
- With outbound Topic Aliases, a publish to a topic of one or two bytes that fits the broker's Maximum Packet Size only without its bound alias goes out with the topic instead of failing as `ClientError::Invalid`
- A `subscribe()` or `unsubscribe()` already in the write buffer when `shutdown()` cut its flush short goes out in the drain and gets its answer, instead of failing as `ConnectionLost` while its Packet Identifier was handed to a publish of the drain ([MQTT-2.2.1-3])
- An `AuthExchange` that refuses the broker during the CONNECT exchange sends its DISCONNECT before the credentials are invalidated, instead of holding it back while a slow `invalidate()` runs
- A re-authentication answer (AUTH) that `shutdown()` caught waiting for a full socket goes out in the drain, so the broker's next challenge can still come, instead of being dropped and leaving `reauthenticate()` to wait out the drain
- `reauthenticate()` reports the broker's refusal also when the connection's end is seen in the same moment, instead of `ClientError::ConnectionLost`
- The HTTP proxy's Basic credentials no longer stay behind in freed memory when the request buffer grows, as `Password` promises
- A CONNACK with Authentication Data but no Authentication Method is a protocol error also when it refuses the client, instead of being reported as the refusal
- A broker that keeps sending AUTH challenges during the CONNECT gets 16 answers, as in a re-authentication, then DISCONNECT 0x80 and `AuthError::Provider`, instead of answers until the connect timeout
- A WebSocket Close from the broker or a proxy is answered with a Close before the connection ends, completing the closing handshake instead of leaving the peer a dropped connection
- `TestBroker` stops reading a connection it sent a DISCONNECT, as `disconnect_all` and a takeover do, instead of serving it until the client closes: the connection ends at once and the Will is published; the session is kept until it expires
- `TestBroker` answers a Topic Filter that breaks the rules (a `#` not at the end, a wildcard inside a level, a bad share name) with 0x8F Topic Filter invalid, as a real broker does, instead of granting it
- `TestBroker` assigns a Client Identifier no other client uses, also when a test chose one like `test-broker-5` itself
- `TestBroker` sends a new subscription's retained messages before any message published after its SUBACK, and has a publish at the subscribers once `received()` lists it
- `FaultProxy` holds back a close while stalled, as it holds back data, so a dead-link test is not ended by the close it should not see yet; and it passes an upstream reset on as a reset
- A `TestBroker` or `FaultProxy` dropped while a client connects no longer serves that one connection on
- A `testing::PubAck` text with U+0000 is left out of the PUBACK instead of making it malformed
- A connection outcome, the session parameters and a subscription the broker refused to restore keep a copy of the broker's texts (Reason String, Server Reference, Assigned Client Identifier, Response Information) instead of holding on to the read buffer their CONNACK, DISCONNECT or SUBACK came in, for as long as they are kept
- A `PublishWindow::push` or `wait_one` that is cancelled (a timeout, a `select!`) while it waits keeps the publish it waited on in the window, instead of dropping it so that `drain()` reported success without it

## [0.5.3] - 2026-11-30

### Added

- `BrokerUrlError::InvalidProxyUrl`

### Fixed

- Closing a TLS or WebSocket transport after a protocol DISCONNECT is bounded, so a peer that stopped reading no longer keeps the driver from ending (after `shutdown()` too)
- `subscribe()` answers a wildcard or shared filter the broker's CONNACK does not offer (Wildcard or Shared Subscription Available 0) with the reason code the broker would give (0xA2, 0x9E) in its place in the list and sends only the other filters, as the restore after a reconnect already did; before, the broker ended the whole connection over it. When no filter is left to send, there is no SUBACK, so the response has no Reason String or User Properties. A filter longer than 65 535 bytes still fails the whole call with `InvalidRequest`, even when it is one of those

### Security

- `HttpProxy::parse` refuses a path, query or fragment (`BrokerUrlError::InvalidProxyUrl`; trailing `/`s are still ignored): it took the last `@` anywhere in the URL, so `http://user:pw@proxy/x@evil` made `evil` the proxy and sent it the Basic credentials. A `/`, `?`, `#` or `\` in the user or password must be percent-encoded

## [0.5.2] - 2026-11-13

### Added

- `BrokerUrlError::UnsupportedScheme`

### Fixed

- A CONNACK with an undefined Reason Code below 0x80 is a malformed packet, not a refused connection; one that refuses with Session Present set is a protocol error ([MQTT-3.2.2-6])
- On 32-bit targets, many User Properties or filters sharing one buffer can no longer wrap the size sum past the packet size checks
- Credentials the CONNECT cannot carry (over 65 535 bytes, U+0000 in the user name) fail as `AuthError::Provider` instead of a protocol error retried on every reconnect
- No PUBACK follows the DISCONNECT for a broker packet the client could not accept ([MQTT-3.14.4-1])
- A `shutdown()` that meets that DISCONNECT still waiting for a full socket no longer sends PUBACKs and a second DISCONNECT behind it ([MQTT-3.14.4-1])
- While subscriptions are restored after a reconnect, PINGREQs keep going out even when a slow consumer is taking QoS 0 messages ([MQTT-3.1.2-22])
- While subscriptions are restored after a reconnect, writing a PUBACK or DISCONNECT the broker does not read times out like the SUBSCRIBE instead of holding the connection forever
- A connection reset while `shutdown()` drains ends as a shutdown, not as a loss counted in `ConnectionStats::connection_losses`
- `MqttClient::requester` refuses a `$share/` response topic, whose responses could never arrive
- A request through a clone of a closed `Requester` fails at once with `InvalidRequest` instead of timing out
- WebSocket over TLS: the upgrade's `Host` header carries `TlsConfig::server_name` when set, like the SNI
- `ClientBuilder::connect()` names the connect step that ran out of `connect_timeout` instead of "timed out waiting for Connected"; it may return up to 500 ms after `connect_timeout` to let that error arrive
- `BrokerUrl::parse` and `HttpProxy::parse` accept schemes in any letter case; `BrokerUrl::parse` reports an unsupported one as `UnsupportedScheme`, not as a host or port error
- `validate_share_name` and `shared_filter` refuse U+0000 in the share name ([MQTT-1.5.4-2])
- `connect` refuses a proxy user name with `:` given to `HttpProxy::basic_auth` (`InvalidRequest`) instead of sending other credentials on every attempt
- `StandardReconnectPolicy`: the auth failure streak saturates instead of overflowing
- `testing::TestBroker`: the `wait_for_*` helpers take `Duration::MAX` without panicking
- The published crate ships its unit tests and their certificates, so `cargo test` runs on it; one doc example used a private path

## [0.5.1] - 2026-11-11

### Security

- A malformed PEM private key no longer ends up in error messages. With lost line breaks (environment variable, JSON) the parser quoted the whole key
- HTTP proxy: copies of the proxy credentials are wiped after use, and the proxy's status line is shortened and escaped before it goes into an error

### Added

- `AppError::PublishRefusedByDisconnect`: a QoS 1 publish given up after the broker disconnected on it three times in a row (see Fixed)
- `BrokerUrlError::InvalidWebSocketPath` and `BrokerUrlError::InvalidProxyCredentials`
- `SessionParams::wildcard_subscription_available`, from the CONNACK like `shared_subscription_available`

### Fixed

- Inbound PUBACKs go out in PUBLISH order again while the client publishes too ([MQTT-4.6.0-2]); broken since 0.5.0
- A QoS 1 publish the broker refuses with a DISCONNECT every time (an ACL refusal, say) no longer makes a resumed session reconnect for ever: after three connections in a row it fails with `PublishRefusedByDisconnect`, a deliberate exception to [MQTT-4.4.0-1]
- Restoring subscriptions after a reconnect: a broker DISCONNECT keeps its reason (session takeover, auth refusal, redirect), a slow consumer of retained messages no longer causes a reconnect loop, and a filter the broker's CONNACK says it does not accept (no Wildcard or Shared Subscriptions), or one too long for its Maximum Packet Size, is listed as refused and restored by a later connection that takes it, instead of ending the connection on every reconnect or being forgotten
- A large PUBLISH on a slow link, over TCP, TLS or WebSocket, is no longer taken for a dead broker
- A PINGREQ, SUBSCRIBE or AUTH behind PUBACKs the socket could not take yet no longer waits in a flush that neither a cancel nor the stall limit ends
- Acknowledgements that arrive right before a connection ends are no longer lost
- A connection lost while the inbound sink is full no longer stops the driver as if the application had closed the sink; it reconnects
- Unacknowledged publishes waiting to be resent keep their Packet Identifiers ([MQTT-2.2.1-3])
- Publishes parked behind the Receive Maximum whose callers gave up no longer keep other commands out
- `Duration::MAX` as `ack_timeout` or `connect_timeout` no longer panics
- `ClientBuilder::connect()` follows a redirecting CONNACK with `follow_server_redirects(true)`
- Every connect step, the credentials provider and the CONNECT / AUTH writes included, is bounded by `connect_timeout`
- With several resolved addresses, one that never answers no longer uses up the whole connect budget
- `shutdown()` sends DISCONNECT while the CONNACK is due or subscriptions are restored, so the broker no longer publishes the Will, and closes TLS (close_notify) and WebSocket (Close frame) properly
- Dropping the `Connection::run()` future ends the session instead of leaving its tasks running
- A `ClientBuilder::connect()` the caller gives up on (a timeout around it) no longer leaves the driver connecting and reconnecting on its own
- No PUBACK is written after the client's last DISCONNECT ([MQTT-3.14.4-1])
- A publish that fits the broker's Maximum Packet Size only without a Topic Alias is sent without one
- An inbound Topic Alias no longer keeps the PUBLISH that bound it in memory
- Re-authentication: ends after 16 broker challenges, fails the call instead of closing the connection when an AUTH does not fit the broker's Maximum Packet Size, invalidates credentials on DISCONNECT 0x87 / 0x8C during the subscription restore too, no longer times out on an answer that arrived while the client was busy, and `reauthenticate()` calls that gave up no longer hold up later ones with `Backpressure`
- DISCONNECT reason codes follow the spec: 0x82 instead of 0x94 for an unbound Topic Alias, 0x82 instead of 0x81 for an AUTH without method, a flag property other than 0 or 1, and Maximum QoS 3 to 255
- An undefined failure code in a broker DISCONNECT (EMQX sends CONNACK codes), PUBACK, SUBACK or UNSUBACK is read as the nearest defined code instead of a malformed packet
- A packet above 16 MiB that `max_packet_size` allows also arrives over WebSocket: the frame and message limits grow with it past tungstenite's 16 / 64 MiB
- A WebSocket path an HTTP request cannot carry is refused by `BrokerUrl::parse`
- An unparsable certificate in the system trust store is skipped instead of failing every TLS connect
- TLS certificate files and the system trust store are read off the runtime thread and within `connect_timeout`, and a client certificate and key replaced one after the other are read again instead of failing the connect
- `HttpProxy::parse` decodes credentials exactly and refuses a user name with `:`
- A `requester()` call dropped before its SUBACK no longer leaves the response topic routed
- Closing several clones of one `Requester` no longer takes the response topic away from another requester on the same topic
- `testing::TestBroker` delivers to each shared subscription, a share name with two filters being two of them; `testing::FaultProxy` resets connections still dialing upstream
- `topic_matches` returns `false` for wildcard share names, empty topics and NUL

### Performance

- Concurrent QoS 1 publishing: about 12 % more throughput with 512 callers on one client
- QoS 1 through `publish_window`: about 15 % more throughput and a quarter less CPU per message with a window of 64
- The write buffer of an idle connection is actually released after a burst of large publishes
- Resending a resumed session's publishes flushes as it goes instead of buffering them all first
- An answered publish no longer keeps its caller's waker in the ack-deadline sweeper

### Documentation

- `reauthenticate()` has no wall-clock bound while the inbound sink is full; wrap it in your own timeout
- When the `invalidate` hooks run, including a broker DISCONNECT 0x87 for an ACL violation
- A kept `InboundMessage` holds the read buffer it came from, and with it neighbouring messages
- CONFORMANCE.md marks the two deliberate spec deviations as such

## [0.5.0] - 2026-11-02

### Changed (breaking)

- `DEFAULT_RECEIVE_MAXIMUM` is 256 instead of 32. Inbound QoS 1 throughput is at most this window per round trip to the broker, so 32 capped it at 32 000 msg/s at 1 ms and 1 600 msg/s at 20 ms; at high rates the small window also cost several times the CPU per message. Set `receive_maximum(NonZeroU16::new(32).unwrap())` to keep the old value, e.g. for shared subscriptions with slow members
- `ConnectOptions` (and so `ClientBuilder`) is no longer `UnwindSafe` / `RefUnwindSafe`: it can hold an `Authenticator` now, which these auto traits do not cover. Code that moves it into `std::panic::catch_unwind` wraps it in `AssertUnwindSafe`
- `Subscription` is `#[non_exhaustive]`, so later per-filter settings are not breaking changes. Build it with `Subscription::new(filter, qos)` (plus `.no_local(..)`, `.retain_as_published(..)`, `.retain_handling(..)`) or from `(filter, qos)` instead of a struct literal; the fields stay public

### Added

- `ConnectOptions::tcp_send_buffer_size` / `tcp_recv_buffer_size` set `SO_SNDBUF` / `SO_RCVBUF` before the TCP handshake, for links where the operating system's default limits throughput (a long round trip, say). Unset, nothing changes
- `ConnectOptions::request_response_information` asks the broker for Response Information (§3.1.2.11.6), a prefix for response topics that the broker allows this client; the answer is `SessionParams::response_information`. `TestBroker` answers with `responses/<client id>`
- Enhanced authentication (§4.12): an `Authenticator` (`ConnectOptions::authenticator`, `ClientBuilder::authenticator`) runs a challenge / response exchange in AUTH packets for brokers that use SCRAM, Kerberos or a scheme of their own; `AuthExchange::finish` sees the broker's final data, so a method can check the broker too. `MqttClient::reauthenticate` runs a fresh exchange on the open connection while traffic continues (§4.12.1). New errors `AppError::Auth` and `AppError::ReauthenticationTimeout`. `TestBroker::enhanced_auth` scripts the broker side
- `async-channel` feature: `InboundSink` for `async_channel::Sender<InboundMessage>`, for several consumer tasks draining one queue. Ties the API to async-channel 2, like `flume` does to flume 0.12

### Changed

- Publishes waiting for room in the broker's Receive Maximum go out in one write when several PUBACKs arrive together, instead of one write per PUBACK. Matters against brokers with a small window, such as Mosquitto's default of 20
- Ack timeouts of waiting publishes are tracked by one deadline task per connection instead of a Tokio timer per publish. Many concurrent publishes no longer contend on the runtime's timer lock. A timeout can fire up to about one millisecond late
- Outbound publish coalescing is capped at a fixed 64 publishes per write instead of a share of the client's inbound Receive Maximum, so small inbound windows no longer split publish bursts into many small writes
- Inbound frames read in one burst and inbound PUBACKs sent in one write are likewise capped at a fixed 64 instead of an eighth of the client's Receive Maximum. At the old default of 32 every burst of ready PUBACKs went out four per write
- Inbound PUBACKs are written by the read task itself, all of one read burst together, when the write task is not writing. Handing each one to the write task woke a second worker thread per message. Inbound QoS 1 costs about half the CPU per message against Mosquitto and reaches about 35% more msg/s under load; PUBACKs leave no later than before. Against a broker that is itself the limit and delivers one message at a time, fewer PUBACKs share a write than before, which cost about 4% of Mosquitto's peak delivery rate
- Large publishes queued together share a write. A burst is flushed mid-way only once it holds 16 KiB and 16 publishes (or 1 MiB); the byte threshold alone flushed after every publish of 16 KiB or more. Publishing 16 KiB at QoS 1 reaches about twice the msg/s against a broker that keeps up; small publishes are written as before
- An idle connection gives back the write buffer memory a burst of large publishes left behind: at the keep-alive tick, an empty buffer above 64 KiB returns to 8 KiB. The buffer keeps its largest size after a write, up to about 1 MiB with bursts of large publishes. Shrinking once a second, 60 times the default rate, cost nothing measurable

### Fixed

- A QoS 0 PUBLISH with the DUP flag set is delivered with the flag cleared instead of ending the connection as a malformed packet. [MQTT-3.3.1-2] forbids the flag to the sender, but some brokers set it on messages they forward at QoS 0, which disconnected the client on every such message
- Enabling both `tls-rustls-aws-lc` and `tls-rustls-ring` no longer fails to compile; ring is used. Cargo merges the features every crate in a build asks for, so a dependency that left mqtt-glide's default on broke the build of an application that chose ring

## [0.4.0] - 2026-10-19

### Changed (breaking)

- A publish reports what the broker answered and, when it fails, whether the broker can have the message. Every awaited publish (`publish(..).await`, `send`, `PublishBuilder::send`, `PublishCompletion::wait`) returns `Result<PublishResponse, PublishError>` instead of `Result<(), AppError>`; `PublishWindow::push` / `drain` and `publish_batch` return `Result<(), PublishError>`, `PublishWindow::wait_one` returns `Result<PublishResponse, PublishError>`, and the enqueue-only `start_publish` / `try_start_publish` (`PublishBuilder::start` / `try_start`) return `Result<PublishCompletion, PublishError>`, always with `Delivery::NotSent`. `PublishError` converts into `AppError`, so `publish(..).await?` in a function returning `AppError` compiles unchanged. Migration:

  | 0.3 | 0.4 |
  |---|---|
  | `client.publish(t, p).await?` (`AppError`) | unchanged |
  | `Ok(())` | `Ok(response)`: `response.reason()` (`Success` / `NoMatchingSubscribers`, `None` for QoS 0), `reason_string()`, `user_properties()`, `resent()` |
  | `Err(AppError::PublishTimeout(_))` | `Err(PublishError { error: AppError::PublishTimeout(_), delivery, .. })`, or `err.error` |
- A broker DISCONNECT that is neither an authentication failure nor a protocol error is now `TransportError::BrokerDisconnect { reason, reason_string, server_reference }` instead of `TransportError::Connection(String)` with the reason in the text, so a `ReconnectPolicy` can match the reason code (0x8E Session taken over, 0x8B Server shutting down, ...)
- `PublishMessage::properties` and `InboundMessage::properties` are a `Properties`: it derefs to `PublishProperties` and allocates only when a message has properties, so the common message without them stays small on its way through the client's queues. Reading and changing them works as before (`message.properties.content_type`, `message.properties.user_properties.push(..)`); a struct literal takes `properties: props.into()` or `Default::default()`, and `into_inner()` (or `.into()`) gives the `PublishProperties` back
- A CONNACK refusal other than an authentication failure is now `TransportError::ConnectRefused { reason, reason_string, server_reference }` instead of `ProtocolError::Violation(String)` (0x8A Banned, 0x89 Server busy, 0x9F Connection rate exceeded, ...); `ConnectError::Transport` at the first connect. The standard policy treats it as before (the reconnect delay)
- `TlsConfig` is a struct instead of an enum, to carry a CA, a client certificate and ALPN: `TlsConfig::SystemRoots` becomes `TlsConfig::system_roots()` (also the `Default`), and it no longer implements `PartialEq`. Any `TlsConfig` set through `ConnectOptions::tls` turns TLS on, as `SystemRoots` did
- `ClientBuilder` reconnects by default with `StandardReconnectPolicy::default()` (1 s between attempts, 30 s after repeated auth failures or a session takeover) instead of `NoReconnect`. A dropped connection used to stay dropped unless the application chose a policy, which broke resend, resubscribe and session resume for anyone who missed it. The first connect still returns `Err` at once, so a wrong URL, certificate or password is not retried behind the caller's back. `.reconnect(NoReconnect)` keeps the old behaviour; the low-level `connect` still takes the policy explicitly
- `StandardReconnectPolicy` waits its long delay (`max_auth_backoff`, at least the reconnect delay) after 0x8E Session taken over instead of reconnecting at once. Two clients with the same Client Identifier, as during a rolling update, used to take the session from each other in turns

### Changed

- Requires rustls 0.23.27 and tokio-rustls 0.26.4 or newer (was 0.23.5 and 0.26.0): the PEM parser needs a newer rustls, and the old bounds had never been built against
- A QoS 1 publish resent after a reconnect carries what is left of its Message Expiry Interval, counted from the first transmission (at least 1 s), as a broker does when it forwards a message. It used to carry the full interval again, so a message could outlive its lifetime by however long the reconnect took

### Added

- TLS to brokers on a private PKI and with client certificates: `TlsConfig::ca_pem` / `ca_pem_file` trust a custom CA (`with_system_roots` adds the OS roots), `client_auth_pem` / `client_auth_pem_files` present a client certificate for mutual TLS (PKCS#8, PKCS#1 or SEC1 key; the configuration's copy is wiped on drop and never shows in `Debug`), `alpn` offers ALPN protocols (AWS IoT Core's `x-amzn-mqtt-ca` on port 443) and `server_name` verifies the broker and sends SNI under another name than the URL's host. The file variants read the files on every connect, so certificates rotated on disk are picked up at the next reconnect. Applies to `mqtts://` and `wss://`. PEM passed as bytes is checked up front and refused with `TlsConfigError`; the broker certificate is always verified
- `impl Default for StandardReconnectPolicy` with `DEFAULT_RECONNECT_DELAY` (1 s) and `DEFAULT_MAX_AUTH_BACKOFF` (30 s)
- `PublishResponse`: the PUBACK of a QoS 1 publish, also when it succeeds. 0x00 Success and 0x10 No Matching Subscribers are told apart, and the Reason String and User Properties come along; they used to be dropped unless the broker rejected the message. `resent` is set when the PUBACK answers a DUP resend after a reconnect, so the message may have reached subscribers twice
- `PublishError` with `Delivery`: `NotSent` (never written, publishing again cannot duplicate it), `Unknown` (written but not acknowledged: connection lost, session ended, or timed out after the write) or `Rejected` (PUBACK 0x80 or above); `PublishError::may_have_been_delivered`. A QoS 1 publish whose caller timed out before it was written is never written afterwards, and its timeout says `NotSent`; the decision is atomic between the caller and the write task, so it cannot race the write. QoS 0 keeps no such state, to keep its throughput: its timeout says `Unknown`
- Per-publish acknowledgement timeout: `PublishBuilder::ack_timeout(Option<Duration>)` and `PublishCompletion::wait_for(Option<Duration>)`; `None` waits until the PUBACK arrives or the publish fails for good
- `topic_matches(filter, topic)`: the MQTT Topic Filter matching rules (§4.7: `+`, `#` including the parent level, no wildcard match for `$` topics, `$share/<group>/` filters), for applications that route inbound messages by filter
- `ClientStats::outbound.late_acks` (`stats` feature): PUBACKs that arrived after the caller had stopped waiting, i.e. publishes reported as `Delivery::Unknown` that the broker answered after all. A steady count means the acknowledgement timeout is too short for the broker
- `testing::TestBroker` keeps sessions: a client that connects with a Session Expiry Interval resumes its subscriptions with Session Present 1, gets its unacknowledged QoS 1 deliveries again with DUP and their Packet Identifiers, and receives the QoS 1 messages that arrived while it was away; Clean Start and an expired interval discard the session. `withhold_pubacks` loses the PUBACKs for QoS 1 publishes so a test can watch the client resend them, `ReceivedPublish::dup` shows a resend, and `has_session` whether a session is kept. Crash and reconnect tests of persistent sessions run in-process
- `testing::TestBroker::ack_publishes` answers QoS 1 publishes with a chosen PUBACK (`testing::PubAck`: reason code, Reason String, User Properties), per message through a closure

## [0.3.0] - 2026-10-17

### Changed (breaking)

- New publish API. `Publish` is an owned value carrying topic, payload, QoS, retain and properties (`Publish::new(topic, payload).qos(..).retain(..)`; `From<PublishMessage>` as QoS 0). Migration:

  | 0.2 | 0.3 |
  |---|---|
  | `client.publish_with().topic(t).payload(p).qos(q).send().await` | `client.publish(t, p).qos(q).await` |
  | `client.publish(msg, qos, retain).await` | `client.send(Publish::from(msg).qos(qos).retain(retain)).await` |
  | `client.start_publish(msg, qos, retain)` (fails on a full channel) | `client.try_start_publish(Publish::from(msg).qos(qos).retain(retain))`, or `client.start_publish(publish).await` to wait for room |
  | `pipe.publish_with().topic(t).payload(p).push_retry().await` | `pipe.push(Publish::new(t, p)).await` |
  | `pipe.push(msg, qos, retain)` / `pipe.push_retry(..)` | `pipe.push(Publish::from(msg).qos(qos).retain(retain))` |
  | `client.publish_batch(msgs, qos, retain, n)` | `client.publish_batch(publishes, n)` (QoS / retain per message) |
  | loop of `.user_property(k, v)` | `.user_properties(iter)` |

  Removed: `MqttClient::publish_with`, `PublishWith`, `WindowPublishWith`, `PublishWindow::push_retry`, the type-state markers and the `publish_builder` module
- Awaited publishes (`publish(..).await`, `send`, `PublishWindow::push`, `publish_batch`) and `subscribe` / `unsubscribe` now wait for room in the command channel (bounded by `ack_timeout`, then `AppError::Backpressure`) instead of failing at once on a full channel. The non-blocking enqueue is renamed `try_start_publish` (`PublishBuilder::try_start`); `start_publish` (`PublishBuilder::start`) now waits for room, following `try_send` / `send` on a channel. A sender swapped by a reconnect while waiting is retried on the new session channel

- Publishes that were never sent (parked behind the broker's Receive Maximum, or still in the command channel) no longer fail when the connection drops; they go out on the next connection, as publishes issued during the reconnect backoff already did. The command channel now lives as long as the client, so the same holds for subscribe / unsubscribe still queued, and for everything issued while disconnected, however many reconnect attempts fail before a session is up (each failed attempt used to drop the queue, failing it with `AppError::CommandChannelClosed`)
- `shutdown()` drains before it disconnects, bounded by `graceful_disconnect_timeout`: commands already queued are sent, outbound QoS 1 publishes get their `PUBACK`s instead of failing at once, and the read task keeps delivering and acknowledging inbound messages meanwhile, so they are no longer dropped with the socket buffer. Only what is still unacknowledged when the budget runs out fails with `AppError::ConnectionLost`. Every command issued after `shutdown()` fails with the new `AppError::ShuttingDown`
- `AppError` is `#[non_exhaustive]`, and so are `SessionPhase`, `ConnectionOutcome`, `ConnectError`, `AuthError`, `TransportError`, `ProtocolError`, `ShutdownError`, `ShareNameError`, `TlsConfig`, `DecodeError`, `EncodeError`, `PublishRejection`, `SubscribeResponse` and `UnsubscribeResponse`: a `match` on them needs a wildcard arm, and the structs are only built by the client. New variants and fields are then no longer breaking changes
- `ConnectOptions` can no longer be written as a struct literal (it gained a private field when the bench-only `bench_inbound_publish_ack_counter` hook left the public API); build it with `ConnectOptions::new(url)` and its setters
- `PublishPacket` gained the public field `subscription_ids`, so a struct literal needs it
- `AppError::PublishAckTimeout` is renamed `AppError::PublishTimeout`: it is also what a QoS 0 publish gets that was not written in time, while the connection was down, and QoS 0 has no acknowledgement.
- `InboundSinkClosed` and `InboundTrySendError` implement `Display` and `std::error::Error`; `ClientBuilder` and `OnInboundSink` implement `Debug`

- Removed from the public API: `Connection::state` / `Connection::generation` (`run` consumes the `Connection`, so they could only ever report the initial state) together with the `ConnectionState` / `Generation` re-exports, and the test-only `TlsMode` / `resolve_tls_mode`. Observe the session through `SessionPhase`, a `LifecycleHook` or `MqttClient::is_connected`
- `Connection::run()` returns `Ok(())` after `MqttClient::shutdown()` in every phase. It used to return `Err(Shutdown(Requested))` when a session was up, `Ok(())` while connecting, and `Err(Shutdown(Cancelled))` before the first attempt or while waiting to reconnect. `Err` now only means the driver stopped on its own
- Passwords are the new `Password` type instead of `secrecy::SecretString`, and `secrecy` is no longer a dependency: `CredentialsProvider::credentials` returns `(String, Password)`, and `StaticCredentials::new` and `HttpProxy::basic_auth` take `impl Into<Password>` (string literals and `String`s work unchanged). `Password` holds bytes, since the MQTT Password is Binary Data, so it also takes a `Vec<u8>` or `&[u8]` that is not UTF-8. It is wiped on drop and redacted in `Debug`
- flume is no longer part of the public API by default: the `InboundSink` impl for `flume::Sender<InboundMessage>` moved behind the new `flume` feature (which pins the API to flume 0.12), and the default type parameter of `Connection<H>` is now `tokio::sync::mpsc::Sender<InboundMessage>`. A plain build no longer links flume
- Removed `PublishAckReason::should_disconnect`, `PubRelCompReason::should_disconnect` and their `ToReasonCode` impls. They were unused and encoded a disconnect policy the spec does not prescribe: a PUBACK refusal or PUBCOMP 0x92 does not end the connection

- The wire layer is no longer public: the `codec` and `connection` modules are private, so packet types (`Connect`, `ConnectAck`, `Disconnect`, `Packet`, `DecodedFrame`, `PublishPacket`, …), `V5Codec`, `encode_publish`, `DecodeError` / `EncodeError` and `RECEIVE_MAX_DEFAULT` cannot be imported any more, and `ensure_publish_wire_fits` and the `PubRel` / `PubComp` aliases are gone. This keeps tokio-util and bitflags out of the public API and lets the codec change without a breaking release. Message, option and reason code types stay at the root (`mqtt_glide::DEFAULT_MAX_PACKET_SIZE` instead of `mqtt_glide::codec::DEFAULT_MAX_PACKET_SIZE`)
- The facade modules `ack`, `client`, `error`, `inbound_sink`, `options`, `policies`, `publish`, `publish_window`, `request` and `util` are private; every item they defined stays available at the crate root (`mqtt_glide::ClientId` instead of `mqtt_glide::util::ClientId`, `mqtt_glide::ConnectOptions` instead of `mqtt_glide::options::ConnectOptions`), so there is one path per item. Only `builder` and `testing` remain public modules
- `TryFrom<u8>` for `QoS`, `RetainHandling` and the reason code enums fails with the new `UnknownCode` (the refused byte via `UnknownCode::code`) instead of the codec's `DecodeError`

- Inbound messages are delivered as the new `InboundMessage` (topic, payload, properties plus `retain`, `dup`, `qos`) instead of `PublishMessage`, so applications can tell retained messages from live ones and see redeliveries. `InboundSink`, `on_inbound` and the inbound channel types change accordingly (`flume::Sender<InboundMessage>`, `tokio::sync::mpsc::Sender<InboundMessage>`); field access (`msg.topic`, `msg.payload`) is unchanged. `Publish::from(InboundMessage)` republishes one. `InboundSink::try_send` / `send` take an `InboundMessage`, `InboundTrySendError::{Full, Closed}` carry one, and the default type parameter of `Connection<H>` is the sender of an `InboundMessage` channel

- Requests that were waiting when the connection broke (QoS 1 publishes in flight or parked, subscribe / unsubscribe awaiting their ack) now always fail with `AppError::ConnectionLost`. Before, a write-side failure reported `SendFailed` and a read-side one `ConnectionLost` for the same situation, depending on which side noticed first. `SendFailed` remains for the one command whose own write failed

- Broker diagnostics are passed through instead of dropped: `AppError::PublishRejected` now carries a `Box<PublishRejection>` (PUBACK reason code, Reason String, User Properties) instead of a formatted string, so a pattern match derefs the box; `subscribe` / `unsubscribe` return `SubscribeResponse` / `UnsubscribeResponse` (per-filter reason codes plus Reason String and User Properties; they deref to the reason list, compare equal to a `Vec` of reasons and offer `as_slice`, so most callers compile unchanged); the Reason String and Server Reference of a broker DISCONNECT and the Reason String of a refused CONNACK appear in the connection outcome

### Changed

- Raised the declared minimum versions of `thiserror` (2.0.7), `rustls` (0.23.5) and `tracing` (0.1.6) to what actually builds; the old `rustls` floor also admitted releases with a known infinite-loop bug. `tokio-util` no longer needs its `rt` feature. Nothing is capped, so dependents still get newer compatible releases
- `ConnectAckReason::reason()` names every code by its spec name in lower case (`"server busy"`, `"banned"`, …) instead of folding most refusals into `"Connection Refused"`
- Restoring subscriptions after a reconnect splits a SUBSCRIBE that no longer fits the broker's Maximum Packet Size instead of failing the connection (and reconnecting into the same failure). A filter too long to fit even alone is dropped from the restore with a warning
- A Session Expiry Interval in a broker DISCONNECT, which servers must not send, is ignored and logged at `debug`

### Added

- `examples/graceful_shutdown.rs`: leaving on SIGTERM without losing acknowledged messages (unsubscribe a shared group, `shutdown()`, drain the inbound channel until it ends), and a written MSRV policy in the README
- The builder's states `builder::InboundSinkUnset`, `InboundSinkReady<S>` and `InboundSinkDiscard` are documented API, so a function can return a partly configured `ClientBuilder`
- `CredentialsProvider` for `Arc<T>`, so several clients can share one provider (a token cache, say), as `ReconnectPolicy` already allowed
- `stats` feature: `MqttClient::stats()` returns a `ClientStats` snapshot of what the connection did since `connect`, across reconnects (sessions, failed attempts and losses, publishes per QoS in and out, PUBACKs accepted and rejected, publishes waiting for an ack or a Receive Maximum slot, queued commands, duplicates received, inbound sink stalls and their duration, bytes each way), for the application to export to whatever metrics system it uses. No dependencies; without the feature the counting compiles away
- `testing` feature with test helpers for applications: `testing::TestBroker`, an in-process MQTT 5 broker (routing with wildcards, retained messages, Wills, shared subscriptions, No Local; records publishes; waits for connects and subscriptions; injects messages; drops, disconnects, refuses connections or subscriptions or rejects publishes on demand), and `testing::FaultProxy`, a TCP proxy that injects latency, stalls, split packets, resets and refused connects
- HTTP proxy support: `ConnectOptions::http_proxy(HttpProxy)` tunnels the broker connection through an HTTP proxy with `CONNECT` (optional Basic auth via `HttpProxy::basic_auth` or `http://user:pass@host:port`); TLS and WebSocket run end to end through the tunnel. `HttpProxy::parse` rejects other schemes with the new `BrokerUrlError::UnsupportedProxyScheme`
- Server redirection, opt-in: with `ConnectOptions::follow_server_redirects(true)` a CONNACK or DISCONNECT with Reason Code 0x9C (Use another server) or 0x9D (Server moved) and a Server Reference makes the client connect there at once, regardless of the reconnect policy (0x9C for the next connection only, 0x9D for good; host and port from the reference, scheme / TLS / WebSocket path unchanged; at most five redirects in a row, where a session that ran for a minute ends the streak; an IPv6 reference may come without brackets). A refused CONNACK's Server Reference is now also part of the outcome text
- Request / response: `MqttClient::requester(response_topic)` returns a `Requester`; `requester.request(topic, payload)` publishes with Response Topic and fresh Correlation Data and resolves with the matching response (`AppError::ResponseTimeout` after `DEFAULT_REQUEST_TIMEOUT` or `.timeout(..)`); responses are routed to the waiting request and never reach the inbound sink. `Publish::reply_to(&request, payload)` builds the answer; `Requester::response_topic`, `Requester::close` (the topic stays routed and subscribed while another requester of the client uses it); `RequestBuilder` sets QoS, User Properties, Content Type, Message Expiry and the timeout; `SubscribeAckReason::is_granted`
- Subscription Identifiers: `MqttClient::subscribe_with_id(id, filters)` tags subscriptions, inbound messages report every matching id in `InboundMessage::subscription_ids` (also `PublishPacket::subscription_ids`), and restored subscriptions keep their id across reconnects. `SessionParams::subscription_identifiers_available`; a broker without support gets `AppError::InvalidRequest` instead of a protocol error
- MQTT over WebSocket behind the optional `websocket` feature: `ws://` / `wss://` broker URLs (`BrokerUrl::websocket_path`), `mqtt` subprotocol, binary frames per §6, `wss` on the client's own rustls configuration. Without the feature such URLs fail with `BrokerUrlError::WebSocketUnsupported`
- Topic Aliases, opt-in: `ConnectOptions::topic_alias_maximum` accepts aliases from the broker (resolved before delivery), `ConnectOptions::outbound_topic_aliases` uses them when publishing (capped by the broker's CONNACK maximum, least recently used topic rebound when full, reset on every new connection). `SessionParams::server_topic_alias_maximum`; codec: `encode_publish_with_alias` / `OutboundTopicAlias`
- `MqttClient::session_phase`: the session-phase watch, now also reachable for clients made with `ClientBuilder` (which only returns the `MqttClient`)
- `MqttClient::is_connected` and `ConnectOptions::fail_fast_when_disconnected`: with it, publish / subscribe / unsubscribe fail at once with the new `AppError::NotConnected` while no connection is up, instead of queueing for the next connection (the default, still bounded by `ack_timeout`)
- `Publish` setters for Content Type, Response Topic and Correlation Data; read accessors (`topic`, `payload`, `qos_level`, `is_retained`, `publish_properties`, `into_parts`)
- `PublishBuilder::start` (enqueue, waiting for room in the command channel), `PublishBuilder::try_start` (without waiting) and `PublishBuilder::into_publish`
- `MqttClient::refused_subscriptions()`: a watch of the subscriptions the broker refused to restore after a reconnect (`RefusedSubscription`: filter, SUBACK reason code, Reason String), for health checks and alerts
- `InboundMessage::into_message`: topic, payload and properties as a `PublishMessage`

### Fixed

- A subscription the broker refuses to restore after a reconnect (an ACL revoked meanwhile, a quota) no longer ends the connection. It used to count as a protocol error, so the client reconnected over and over, with publishing down too, until the broker allowed the filter again. Now the other subscriptions and publishing keep running, the filter is listed in `MqttClient::refused_subscriptions()` and logged at `warn`, and the client asks for it again on the same connection with backoff (about 5 s, doubling up to 5 min) until the broker grants it or the application unsubscribes. A SUBSCRIBE the broker does not answer within `ack_timeout` still ends the connection
- Subscriptions are restored after a reconnect as the SUBSCRIBEs the application sent, one per `subscribe` call, up to ten waiting for their SUBACK at once. All filters went into one SUBSCRIBE before (one per Subscription Identifier), which a broker capping the filters per SUBSCRIBE (AWS IoT Core: 8, Azure Event Grid: 10) can refuse, and every restore waited a round trip for the previous one.
- A publish with a field too long to encode (a topic or string property over 65 535 bytes, a packet over the Remaining Length limit) fails with `AppError::InvalidRequest` and the connection stays up. It used to end the session as a protocol error and reconnect
- A SUBSCRIBE or UNSUBSCRIBE the broker could not take (a topic filter over 65 535 bytes, a packet over the broker's Maximum Packet Size) fails with `AppError::InvalidRequest` and the connection stays up. It used to end the session, and every request in flight failed with it.
- A SUBACK or UNSUBACK that does not carry one reason code per topic filter ends the connection with DISCONNECT 0x82, and the request fails with `AppError::ConnectionLost` ([MQTT-3.9.3-2], [MQTT-3.11.3-2]). It was handed to the application as an answer, with reasons missing or extra, and the registry of subscriptions to restore after a reconnect matched filters and reasons up to the shorter list.
- An `unsubscribe` the broker answers with 0x11 No subscription existed (a repeated unsubscribe, or one after the broker lost its sessions) forgets the filter. It was kept, and the client subscribed to it again after the next reconnect.
- `StandardReconnectPolicy`: the immediate reconnect armed by `mark_live` only happens if the session lasted at least the reconnect delay. Against a broker that drops every connection right after CONNACK, an application calling `mark_live` on each `Connected` made the client reconnect in a tight loop.
- A Will the encoder cannot send (U+0000 in its Content Type or User Properties, a topic, payload or Correlation Data over 65 535 bytes) is refused up front with `AppError::InvalidRequest`, like an invalid Will topic. It used to fail every CONNECT, so a retrying reconnect policy kept trying for good
- The client pings on the Keep Alive it sent in CONNECT. A `keep_alive` with a fraction of a second (1.9 s went out as 1 s) or above 65 535 s made an idle client ping later than the broker expected, and the broker dropped it
- `BrokerUrl::parse` (and so `ClientBuilder::new`) rejects a host with whitespace, control characters, `@`, `/`, `\`, `?`, `#` or stray brackets, and an IPv6 address without brackets (`mqtt://2001:db8::1` was read as host `2001:db8:` with port 1). Such a host reached DNS, the TLS server name and an HTTP proxy's `CONNECT` line, where CR/LF could add header lines
- An inbound PUBLISH with Message Expiry Interval 0 (a broker forwarding a message whose lifetime is used up) is accepted. It was decoded as a Malformed Packet, so the client disconnected, and with a resumed session the broker redelivered the same message into a disconnect loop. `PublishProperties::message_expiry_interval` and `WillMessage::message_expiry_interval` are now `Option<u32>` (breaking); the `message_expiry(0)` setters still mean "no expiry"
- A broker that stops reading while keeping the connection open now ends the session: once the socket is full, a write that stays blocked for 1.5 x Keep Alive is a transport error and the client reconnects. Keep-alive pings come from the blocked write task, so before this the session stayed "connected" for good and publishes timed out one by one
- A SUBSCRIBE or UNSUBSCRIBE waiting for its ack no longer takes one of the broker's Receive Maximum slots. Its packet id came from the same low range as publish ids, so with the window nearly full a QoS 1 publish failed with `AppError::Backpressure("no free packet identifiers in publish window")` instead of waiting, and a subscribe that timed out kept the window one slot short for the rest of the connection
- A service restarted with `clean_start(false)` resumes the session the broker kept for it: Session Present = 1 on the first connection of a process is accepted, and the messages the broker queued meanwhile are delivered. Before, the client answered with DISCONNECT 0x82 and stopped for good (`SessionPresentInconsistent`), so a persistent session only survived reconnects within one process. The broker keeps the old session's subscriptions; a service that changes its subscriptions between versions unsubscribes the old ones or connects once with Clean Start
- A packet the client cannot decode is answered with a DISCONNECT carrying the matching reason (0x81 Malformed Packet, 0x95 Packet too large, ...) before the connection closes, instead of closing silently ([MQTT-3.14.1-1]), also when it arrives instead of the CONNACK or while subscriptions are restored; an invalid inbound Topic Alias gets 0x94, and a packet a client must never receive (QoS 2 acknowledgements, server-only packets) 0x82 Protocol Error. Well-formed packets the spec calls a Protocol Error (a property included twice, a CONNACK Receive Maximum of 0 or Maximum QoS of 2, a PUBLISH with an empty topic and no Topic Alias) now get 0x82 instead of 0x81 through the new `DecodeError::ProtocolViolation`, and a PUBLISH with Topic Alias 0 gets 0x94 (`DecodeError::TopicAliasInvalid`). `DecodeError::to_reason_code` maps set reserved bits and the forbidden packet type 0 to Malformed Packet
- QoS 1 publishes beyond the broker's CONNACK Receive Maximum now wait for a free slot (FIFO, sent as `PUBACK`s arrive) instead of failing with `AppError::Backpressure("publish inflight at capacity")`. A `publish_window` / `publish_batch` wider than the broker window (e.g. 64 against a default mosquitto, which allows 20) used to fail in `drain()`. SUBSCRIBE / UNSUBSCRIBE still pass parked publishes; a parked publish whose caller gave up (ack timeout / drop) is never sent
- Resumed sessions resend unacknowledged QoS 1 publishes ([MQTT-4.4.0-1]). With `clean_start(false)` and a non-zero `session_expiry`, a connection loss no longer fails in-flight QoS 1 publishes: after reconnect with Session Present they are resent in the original order with their original packet ids and DUP set, and the caller's completion resolves on the new PUBACK. If the broker reports no session, they fail with `AppError::ConnectionLost` ([MQTT-3.2.2-5]), as do all of them on shutdown or when the driver stops reconnecting. More than the new connection's Receive Maximum allows wait and are resent as PUBACKs free slots ([MQTT-4.9.0-2]), still before anything new. Clean Start sessions are unchanged
- A resumed session whose CONNACK lowers Maximum QoS to 0 or withdraws Retain Available no longer gets the unacknowledged QoS 1 publishes it does not allow resent ([MQTT-3.2.2-11], [MQTT-3.2.2-14]); they fail with `AppError::InvalidRequest`, like new ones.
- `subscribe` rejects QoS 2 filters with `AppError::InvalidRequest` before any wire bytes. Inbound QoS 2 is not supported, so a granted QoS 2 subscription disconnected the session on the first matching message, and the resubscribe registry restored it after every reconnect (disconnect loop)

## [0.2.0] - 2026-08-06

### Added

- Stable Client Identifiers: `ClientId::try_new` / `FromStr` / `TryFrom` (plus `ClientIdError`); `ClientBuilder::client_id` takes `impl AsRef<str>` and returns `Result`
- Default builder client ID prefix is `glide-` (was `mqtt5-`) so random IDs are not confused with LabOverWire `mqtt5` in broker logs
- Will Message (LWT) on CONNECT: `ClientBuilder` / `ConnectOptions` `.will(topic, payload)` (+ `.will_qos` / `.will_retain`)
- Fluent codec helpers: `PublishMessage::new` / `.properties`, `PublishProperties` setters, `Connect::username` / `password`
- `BrokerUrlError::InvalidHost` for malformed bracketed IPv6 hosts (breaking: enum is now `#[non_exhaustive]`)
- `AppError::SessionPresentInconsistent` when CONNACK Session Present disagrees with Clean Start / process-local session affinity
- `ConnectOptions::max_packet_size` (default `DEFAULT_MAX_PACKET_SIZE` = 1 MiB) advertised on CONNECT and enforced on the inbound decoder

### Fixed

- Reject outbound packets whose body exceeds the Remaining Length ceiling (268,435,455 bytes, §2.1.4) with `EncodeError::InvalidLength` before any wire bytes: a multi-GiB PUBLISH payload could previously truncate the internal `u32` size cast when no Maximum Packet Size was negotiated (corrupt frame), and an oversize control body could leave a partial fixed header in the write buffer
- Reject CONNACK `Maximum Packet Size` of `0` on decode (§3.2.2.3.6, Protocol Error → `DecodeError::InvalidProtocol`); it was accepted and, because the codec treats limit `0` as unbounded, silently disabled outbound size enforcement
- Validate outbound Response Topics before wire bytes: PUBLISH `response_topic` ([MQTT-3.3.2-13/14], empty via [MQTT-4.7.3-1]) and Will Topic / Will Response Topic at codec encode ([MQTT-3.1.3-11]) reject empty / wildcard / U+0000
- Enforce [MQTT-1.5.4-2] on the client send paths: CONNECT (including Will properties and `auth_method`) and PUBLISH properties reject U+0000 at plan time, keeping the hot encode loop single-pass; SUBSCRIBE/UNSUBSCRIBE filters were already rejected by write-task validation. Server-shaped packets (CONNACK/SUBACK) with reason strings are never emitted by the client; outbound DISCONNECT uses the minimal form without UTF-8 diagnostic fields
- `Packet::encode_wire` rolls back the fixed header when body encoding fails, so a rejected packet leaves no stray header bytes in a batched buffer (same contract as `encode_publish`)
- Harden ACK property budgeting: no u32 wrap below the header budget, and the Reason String trim check now mirrors the size path
- `BrokerUrl` parses bracketed IPv6 literals (`mqtt://[::1]:1883`, `mqtts://[2001:db8::1]`)
- Inbound decoder is no longer capped by the broker's CONNACK `Maximum Packet Size`; that limit constrains client→server packets only ([MQTT-3.2.2-15]). The client advertises its own limit in CONNECT ([MQTT-3.1.2-24]) via `ConnectOptions::max_packet_size` (default `DEFAULT_MAX_PACKET_SIZE` = 1 MiB) and enforces it on the inbound decoder
- Session Present consistency: stop (no reconnect loop) when Clean Start = 1 but Session Present = 1 ([MQTT-3.2.2-2]), or when a resume CONNECT gets Session Present = 1 while this process has no local session affinity ([MQTT-3.2.2-4]); affinity is process-local and independent of an empty subscription registry after unsubscribe-all. `clean_start = false` with `session_present = false` re-SUBSCRIBEs; `SessionParams` exposes `session_present`
- Auto-resubscribe validates the SUBACK reason-code count against the sent filters ([MQTT-3.8.4-6]); empty or short status lists are protocol violations
- Command channel stays open while credentials are invalidated on an auth-failure reconnect (invalidation now runs after the channels are replenished, and also when the backoff is cancelled by shutdown)
- `connect` / `connect_with_shared` reject `clean_start = false` with an empty / missing client ID ([MQTT-3.1.3-7])

### Changed

- Breaking: remove unused `AppError::NotImplemented` (test stub exits map to `AppError::Internal`)
- Breaking: codec fields renamed to MQTT 5 terms: `session_expiry_interval_secs` → `session_expiry_interval`, will `message` → `payload`, `is_utf8_payload` → `payload_format_indicator`, `will_delay_interval_sec` → `will_delay_interval`, `server_keepalive_sec` → `server_keep_alive`
- Breaking: `UserProperty` is a struct (`name` / `value`) with `From<(K, V)>` instead of a `(ByteString, ByteString)` alias
- perf(codec): Topic Name validation (`NUL`/`+`/`#`) scans with SIMD `memchr3` for topics ≥ 32 bytes on encode and decode (~20–25 % faster PUBLISH encode/decode with long topics; short topics keep the branch-free loop), and the Remaining Length minimality check ([MQTT-1.5.5-1]) is a single last-byte test instead of a recomputed width; wire behavior is unchanged
- `codec_throughput` bench now also measures the decode path (PUBLISH shapes + minimal PUBACK) and property-block encode
- Trim crates.io package: exclude `benches/`, `tests/`, `BENCHMARKS.md`, and `CONTRIBUTING.md` (still in git)

## [0.1.1] - 2026-07-27

### Fixed

- Inbound PUBLISH `Subscription Identifier` (including illegal `0`) is parsed and discarded instead of disconnecting; `0` is logged at `debug`
- `DecodeError::MalformedPacket` now carries an ops-facing reason (`decode error: Malformed packet: …`)

## [0.1.0] - 2026-07-24

### Added

- Initial public release of the MQTT 5 Tokio client (MQTT 3.1.1 out of scope)
- Dual-path read/write connection driver with keepalive, reconnect hooks, and graceful `DISCONNECT`
- Enqueue-before-ack ingress via injectable `InboundSink` (`flume` / `mpsc` / `.on_inbound` / `.discard_inbound`)
- `ClientBuilder` connect path and power `connect` API
- Outbound publish: `publish` / `publish_with`, `start_publish` + `PublishCompletion`, `publish_window`, and `publish_batch` for same-QoS bursts
- QoS 0 and 1 only (QoS 2 rejected at the API); shared subscription helpers; MQTT 5 publish property builders
- Injectable `CredentialsProvider` / `ReconnectPolicy` (no OAuth/token manager in-crate)
- rustls TLS with exactly one crypto feature: `tls-rustls-aws-lc` (default) or `tls-rustls-ring`
- Absolute multi-client bench matrix (`mqtt_compare`) vs `rumqttc-next` / LabOverWire `mqtt5`; Mosquitto cutover baseline and mock ceiling in `BENCHMARKS.md`
