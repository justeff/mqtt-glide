# Benchmarks

mqtt-glide against rumqttc-v5-next and LabOverWire mqtt5: same broker, payload, harness and pinning, every client with its default settings apart from the [shared knobs](#fairness-rules), clients taking turns run by run. Numbers are absolute and only hold under the conditions in [Setup](#setup).

Detail pages with every scenario and level: [stock Mosquitto](benches/results/mosquitto-stock.md), [Mosquitto without flow control](benches/results/mosquitto.md), [mock broker](benches/results/mock.md). Running the harness and its env knobs: [`benches/README.md`](benches/README.md).

## Verdict

- **Publishing (Mosquitto, QoS 1):** glide leads at every caller count with the lowest CPU and latency: 332k / 363k / 361k msg/s at 8 / 64 / 512 callers, rumqttc 219k to 237k, mqtt5 168k to 179k.
- **Publishing at 50 000 msg/s offered:** all three keep up; glide 4.9 µs CPU per publish, p50 / p99 0.13 / 0.23 ms; rumqttc 6.9 µs, 0.21 / 0.35 ms; mqtt5 9.2 µs, 0.26 / 0.48 ms.
- **Receiving from Mosquitto:** the broker is the limit, all three get about 190k msg/s at QoS 1 and 385k at QoS 0. glide at the lowest CPU: 3.0 µs per QoS 1 message (PUBACK after the app queue), rumqttc 3.9 µs with the same policy and 3.6 µs with PUBACK on decode, mqtt5 3.5 µs.
- **Mosquitto without flow control** (Receive Maximum 65 535, a separate run): glide about the same at 372k / 396k msg/s with 64 / 512 callers; mqtt5 156k / 157k, rumqttc 4.6k / 4.7k.
- **Client ceiling (mock):** publishing QoS 0 pipelined 2.60M msg/s against 282k and 229k; QoS 1 1.49M against 226k and 201k. Receiving QoS 0 4.80M against 2.26M and 1.71M; QoS 1 3.98M, 13× rumqttc with the same ack policy.
- **QoS 0 publish latency:** rumqttc's `publish().await` returns sooner (p50 32 vs 54 µs at 50 000 msg/s on the mock); the return points differ, see [Fairness rules](#fairness-rules).
- **Broker capping deliveries at 32:** glide receives 1.41M msg/s, rumqttc 320k with the same policy and 1.17M with PUBACK on decode, mqtt5 329k.
- **Payload size:** glide leads at every size, closest receiving 16 KiB at QoS 0 (250k vs 236k); publishing 16 KiB at QoS 1 it reaches 422k msg/s against 168k and 132k.

## Summary

<!-- bench:summary:start -->

**Real broker**: stock Mosquitto (its default flow control), QoS 1 unless noted, 256 B.

| Scenario | glide | rumqttc | mqtt5 |
|---|---:|---:|---:|
| Outbound concurrent, 8 callers | **331 667** ±2% · **4 047** · **23.3** / **40.6** / **48.1** µs | 219 416 ±3% · 5 539 · 36.2 / 54.0 / 64.5 µs | 167 515 ±1% · 8 567 · 50.4 / 67.0 / 77.9 µs |
| Outbound concurrent, 64 callers | **362 616** ±0% · **3 961** · **175** / **205** / **217** µs | 234 304 ±1% · 6 310 · 269 / 304 / 546 µs | 179 111 ±0% · 8 657 · 356 / 453 / 739 µs |
| Outbound concurrent, 512 callers | **360 898** ±1% · **3 945** · **1 411** / **1 481** / **2 955** µs | 236 607 ±2% · 6 212 · 2 160 / 2 270 / 3 895 µs | 179 145 ±1% · 8 613 · 2 846 / 3 224 / 4 733 µs |
| Outbound pipelined | **417 767** ±1% · **2 030** | 305 853 ±4% · 2 628 | 191 190 ±1% · 8 783 |
| Outbound rate, 50 000 msg/s offered | **49 612** ±0% · **4 884** · **133** / **232** / **266** µs | 49 581 ±0% · 6 914 · 208 / 354 / 420 µs | 49 541 ±0% · 9 153 · 259 / 475 / 1 238 µs |
| Ingress load, QoS 0 | 374 278 ±2% · **1 748** | **388 609** ±2% · 2 186 | 382 722 ±1% · 2 020 |
| Ingress load, QoS 1, PUBACK after the app queue | 184 746 ±1% · **2 959** | **197 721** ±2% · 3 861 | n/a (`no_manual_ack`) |
| Ingress load, QoS 1, PUBACK on decode | n/a (`no_auto_ack`) | 184 889 ±4% · 3 569 | **184 980** ±1% · **3 535** |
| Ingress rate 50 000 msg/s, QoS 1, PUBACK after the app queue | **49 929** ±0% · **2 979** · **106** / 144 / **162** µs | 49 923 ±0% · 3 878 · 106 / **143** / 163 µs | n/a (`no_manual_ack`) |
| Ingress rate 50 000 msg/s, QoS 1, PUBACK on decode | n/a (`no_auto_ack`) | **49 934** ±0% · **3 582** · **104** / **140** / **161** µs | 49 929 ±0% · 3 584 · 106 / 143 / 175 µs |

**Client ceiling**: mock broker, 256 B.

| Scenario | glide | rumqttc | mqtt5 |
|---|---:|---:|---:|
| Outbound concurrent 512, QoS 0 | **1 794 386** ±8% · **1 027** · **239** / **1 020** / **1 655** µs | 261 636 ±6% · 5 717 · 1 971 / 2 261 / 3 203 µs | 317 270 ±5% · 2 765 · 1 600 / 1 788 / 1 934 µs |
| Outbound concurrent 512, QoS 1 | **1 608 153** ±5% · **1 156** · **289** / **703** / **925** µs | 183 060 ±2% · 6 728 · 2 764 / 3 226 / 4 840 µs | 148 886 ±1% · 8 427 · 3 512 / 3 781 / 5 076 µs |
| Outbound pipelined, QoS 0 | **2 602 495** ±1% · **392** | 281 714 ±1% · 5 244 | 228 703 ±3% · 5 783 |
| Outbound pipelined, QoS 1 | **1 487 189** ±0% · **485** | 225 536 ±1% · 4 774 | 201 115 ±1% · 8 340 |
| Ingress load, QoS 0 | **4 802 065** ±1% · **198** | 2 263 956 ±1% · 433 | 1 708 187 ±4% · 910 |
| Ingress load, QoS 1, PUBACK after the app queue | **3 979 295** ±3% · **254** | 303 602 ±0% · 3 388 | n/a (`no_manual_ack`) |
| Ingress load, QoS 1, PUBACK on decode | n/a (`no_auto_ack`) | **1 563 372** ±2% · **608** | 347 416 ±6% · 2 917 |

Units: msg/s ±spread · CPU ns/msg · p50 / p99 / p99.9 µs where the scenario has latency.
**Bold** = best value in the row (highest msg/s, lowest CPU ns/msg and latency) among clients that ran; `±` = half the min–max range of the runs relative to the median.
Ingress QoS 1 has a row per ack policy: `after_enqueue` sends PUBACK once the message is in the app queue, `before` on decode. Each client runs the policies it has (glide only `after_enqueue`, mqtt5 only `before`); `before` saves the client work and can lose a message the app never saw.

<!-- bench:summary:end -->

## Mosquitto without flow control

A cross-check with Mosquitto's flow control switched off (`max_inflight_messages 0`, `max_queued_messages 0`): CONNACK Receive Maximum 65 535, no queue limit. QoS 1, 256 B.

<!-- bench:tuned:start -->

| Scenario | glide | rumqttc | mqtt5 |
|---|---:|---:|---:|
| Outbound concurrent, 64 callers | **372 215** ±1% · **3 690** · **171** / **201** / **228** µs | 4 570 ±5% · 218 407 · 14 053 / 14 649 / 15 635 µs | 156 073 ±2% · 8 646 · 412 / 480 / 505 µs |
| Outbound concurrent, 512 callers | **395 730** ±4% · **3 864** · **1 293** / **1 398** / **1 438** µs | 4 675 ±1% · 213 994 · 110 075 / 111 187 / 115 200 µs | 157 103 ±1% · 8 467 · 3 289 / 3 785 / 4 836 µs |
| Outbound pipelined | **396 174** ±1% · **2 297** | 4 886 ±1% · 203 159 | 203 897 ±1% · 8 316 |
| Ingress load, QoS 1, PUBACK after the app queue | **201 160** ±1% · **2 903** | 9 864 ±3% · 100 443 | n/a (`no_manual_ack`) |
| Ingress load, QoS 1, PUBACK on decode | n/a (`no_auto_ack`) | **238 711** ±4% · 4 066 | 200 047 ±2% · **3 432** |

Units: msg/s ±spread · CPU ns/msg · p50 / p99 / p99.9 µs per publish.

<!-- bench:tuned:end -->

## Broker with its own in-flight cap

Some brokers deliver fewer unacknowledged QoS 1 messages than the client's Receive Maximum allows (EMQX `max_inflight` defaults to 32). The mock with deliveries capped at 32 (`MQTT_COMPARE_MOCK_DELIVERY_INFLIGHT=32`), QoS 1, 256 B:

<!-- bench:capped:start -->

| Scenario | glide | rumqttc | mqtt5 |
|---|---:|---:|---:|
| Ingress load, QoS 1, PUBACK after the app queue | **1 408 473** ±7% · **285** | 320 125 ±1% · 2 409 | n/a (`no_manual_ack`) |
| Ingress load, QoS 1, PUBACK on decode | n/a (`no_auto_ack`) | **1 169 973** ±1% · **632** | 328 852 ±1% · 3 008 |
| Ingress rate 10 000 msg/s, QoS 1, PUBACK after the app queue | 9 985 ±0% · **2 113** · **84.4** / **111** / 553 µs | **9 987** ±0% · 4 421 · 114 / 143 / **258** µs | n/a (`no_manual_ack`) |
| Ingress rate 10 000 msg/s, QoS 1, PUBACK on decode | n/a (`no_auto_ack`) | **9 987** ±0% · **2 601** · **90.2** / **118** / 276 µs | 9 986 ±0% · 3 741 · 105 / 132 / **230** µs |
| Ingress rate 50 000 msg/s, QoS 1, PUBACK after the app queue | 49 929 ±0% · **765** · **116** / **168** / **258** µs | **49 936** ±0% · 2 994 · 214 / 315 / 451 µs | n/a (`no_manual_ack`) |
| Ingress rate 50 000 msg/s, QoS 1, PUBACK on decode | n/a (`no_auto_ack`) | **49 939** ±0% · **1 138** · **129** / **175** / **252** µs | 49 929 ±0% · 3 241 · 176 / 283 / 557 µs |
| Ingress rate 200 000 msg/s, QoS 1, PUBACK after the app queue | 199 720 ±0% · **328** · **103** / **165** / **396** µs | **199 725** ±0% · 2 645 · 489 / 834 / 1 189 µs | n/a (`no_manual_ack`) |
| Ingress rate 200 000 msg/s, QoS 1, PUBACK on decode | n/a (`no_auto_ack`) | **199 750** ±0% · **775** · **163** / **256** / **720** µs | 199 678 ±0% · 3 043 · 431 / 760 / 1 601 µs |

Units: msg/s ±spread · CPU ns/msg · p50 / p99 / p99.9 µs. Ingress QoS 1 has a row per ack policy: `after_enqueue` sends PUBACK once the message is in the app queue, `before` on decode. Each client runs the policies it has (glide only `after_enqueue`, mqtt5 only `before`); `before` saves the client work and can lose a message the app never saw.

<!-- bench:capped:end -->

## Payload size

Mock broker, the [matrix](#matrix) otherwise unchanged; 256 B is the peer run.

<!-- bench:payload:start -->

**Ingress load, QoS 0**:

| Payload | glide | rumqttc | mqtt5 |
|---|---:|---:|---:|
| 16 B | **5 592 610** ±2% · **173** · 89 MB/s | 2 573 944 ±2% · 395 · 41 MB/s | 2 216 556 ±1% · 738 · 35 MB/s |
| 256 B | **4 802 065** ±1% · **198** · 1 229 MB/s | 2 263 956 ±1% · 433 · 580 MB/s | 1 708 187 ±4% · 910 · 437 MB/s |
| 1 024 B | **2 637 947** ±0% · **300** · 2 701 MB/s | 1 921 404 ±3% · 495 · 1 968 MB/s | 1 163 749 ±4% · 1 279 · 1 192 MB/s |
| 16 384 B | **249 884** ±1% · **1 675** · 4 094 MB/s | 234 511 ±17% · 2 312 · 3 842 MB/s | 236 437 ±12% · 3 185 · 3 874 MB/s |

**Ingress load, QoS 1, PUBACK after the app queue (`after_enqueue`)**:

| Payload | glide | rumqttc | mqtt5 |
|---|---:|---:|---:|
| 16 B | **2 779 812** ±2% · **218** · 44 MB/s | 305 098 ±1% · 3 471 · 5 MB/s | n/a (`no_manual_ack`) |
| 256 B | **3 979 295** ±3% · **254** · 1 019 MB/s | 303 602 ±0% · 3 388 · 78 MB/s | n/a (`no_manual_ack`) |
| 1 024 B | **2 537 934** ±2% · **298** · 2 599 MB/s | 319 222 ±1% · 2 577 · 327 MB/s | n/a (`no_manual_ack`) |
| 16 384 B | **238 627** ±7% · **1 731** · 3 910 MB/s | 215 295 ±2% · 4 229 · 3 527 MB/s | n/a (`no_manual_ack`) |

**Outbound pipelined, QoS 0**:

| Payload | glide | rumqttc | mqtt5 |
|---|---:|---:|---:|
| 16 B | **2 824 580** ±2% · **645** · 45 MB/s | 287 607 ±1% · 5 163 · 5 MB/s | 237 118 ±2% · 5 740 · 4 MB/s |
| 256 B | **2 602 495** ±1% · **392** · 666 MB/s | 281 714 ±1% · 5 244 · 72 MB/s | 228 703 ±3% · 5 783 · 59 MB/s |
| 1 024 B | **1 953 652** ±1% · **484** · 2 001 MB/s | 268 372 ±1% · 5 400 · 275 MB/s | 199 722 ±5% · 5 765 · 205 MB/s |
| 16 384 B | **513 155** ±1% · **1 742** · 8 408 MB/s | 192 056 ±1% · 7 569 · 3 147 MB/s | 121 748 ±7% · 9 698 · 1 995 MB/s |

**Outbound pipelined, QoS 1**:

| Payload | glide | rumqttc | mqtt5 |
|---|---:|---:|---:|
| 16 B | **1 614 944** ±1% · **452** · 26 MB/s | 230 306 ±0% · 4 731 · 4 MB/s | 209 639 ±0% · 8 024 · 3 MB/s |
| 256 B | **1 487 189** ±0% · **485** · 381 MB/s | 225 536 ±1% · 4 774 · 58 MB/s | 201 115 ±1% · 8 340 · 51 MB/s |
| 1 024 B | **1 272 492** ±2% · **1 154** · 1 303 MB/s | 216 270 ±1% · 5 072 · 221 MB/s | 185 798 ±0% · 9 061 · 190 MB/s |
| 16 384 B | **421 872** ±0% · **3 048** · 6 912 MB/s | 167 801 ±1% · 6 093 · 2 749 MB/s | 131 536 ±7% · 12 815 · 2 155 MB/s |

Units: msg/s ±spread · CPU ns/msg · payload MB/s. 256 B comes from the peer run.

<!-- bench:payload:end -->

## How to read this page

A cell is one client in one scenario (and level), at one QoS, one ack policy, one payload, against one broker. Compare cells along the client columns of one table; tables were measured at different times.

### Scenarios

| Scenario | Models | What it measures |
|----------|--------|------------------|
| `outbound_concurrent` | A service: one shared client, many request tasks | 8 / 64 / 512 long-lived caller tasks, each awaiting every `publish`. msg/s, CPU ns/msg, per-publish p50 / p99 / p99.9 |
| `outbound_pipelined` | Bulk export | One task keeps a window of 64 in flight through each client's idiomatic pipeline. msg/s, CPU ns/msg |
| `outbound_rate` | A service at a given load | Open loop at 10 000 and 50 000 msg/s offered (1 ms ticks, 2 s), each publish in its own task. The generator never waits on the client, so falling behind shows as latency and a lower achieved rate. CPU ns/msg and latency at a fixed load |
| `ingress_load` | A subscriber under burst | A publisher process bursts at the client: decode, bounded app queue, consumer task. msg/s, CPU ns/msg |
| `ingress_rate` | A subscriber at a given load | The publisher sends at 10 000 / 50 000 / 200 000 msg/s offered; latency from the publisher's write to the consumer taking the message off the app queue. msg/s, CPU ns/msg, p50 / p99 / p99.9 |

### Units and markers

- Cells: `msg/s ±spread · CPU ns/msg`, plus `· p50 / p99 / p99.9 µs` where the scenario records latency. Every cell is the **median of 5 runs**; `±` is half the min–max range of those runs relative to the median.
- **CPU ns/msg** is `getrusage` of the whole bench process: the client, its runtime threads and the harness tasks (callers, ticker, consumer). Harness work is the same for every client but not free. Broker and publisher are separate processes and not counted.
- **Bold** marks, per metric and row, the best client (highest msg/s, lowest CPU and latency); ties are all bold. Bold is not a significance test: a lead inside the spread is not a lead.
- `n/a (no_manual_ack)`: mqtt5 cannot acknowledge after the app queue. `n/a (no_auto_ack)`: glide does not acknowledge before it. `n/a (qos0_no_wire_counter)`: outbound QoS 0 on Mosquitto, see [Fairness rules](#fairness-rules).

### Ack policies (ingress QoS 1)

Both policies go through the same app queue; they only decide when PUBACK is sent. Ingress QoS 1 has one row per policy, and each client runs the policies it has.

| Policy | PUBACK is sent | Clients |
|--------|----------------|---------|
| `after_enqueue` | after the app queue accepted the message (no loss on a crash between decode and queue) | mqtt-glide (only mode), rumqttc via `manual_acks` |
| `before` | on decode, before the app sees the message | rumqttc auto-ack, mqtt5 (only mode) |

## Setup

### Host

| | |
|--|--|
| Machine | Laptop, Intel Core Ultra 7 258V (4 P-cores, 4 E-cores), 32 GB, on AC power, power profile `performance` |
| Linux | Fedora 44, kernel 7.3.7 x86_64, Podman 5.8.9 (native, no VM) |
| Bench container | `rust:1-trixie` (Debian 13), `--cap-add SYS_NICE` for `taskset` |
| Broker | eclipse-mosquitto `2.1.2-alpine` containers in the same Podman pod (loopback) |
| Build | Cargo's `bench` profile with its defaults (no LTO, 16 codegen units), one binary for all three clients |

Linux, because that is where MQTT clients run in production and the only place all three processes can be pinned. Two cores for the client, as an application gets on a small VM or edge box.

### CPU pinning

| Process | CPUs |
|---------|------|
| Client under test (whole bench process, Tokio multi-thread runtime with 2 workers) | P-cores 0-1 |
| Broker (mock child or Mosquitto) | P-core 2 |
| Ingress publisher child | P-core 3 |

### Matrix

| Knob | Value |
|------|-------|
| Runs | median of 5 per cell, clients taking turns |
| Payload | 256 B (the [payload table](#payload-size) varies it) |
| Burst | mock 1 000 000 messages, Mosquitto 200 000 |
| Client Receive Maximum | 1024 for every client |
| Mock broker Receive Maximum | 1024 |
| Ingress publisher window | 1024 QoS 1 PUBLISHes in flight, up to 64 per write |
| App queue (ingress handoff) | `tokio::sync::mpsc`, capacity 10 000, drained by a consumer task |
| QoS | 0 and 1 (outbound QoS 0 only on the mock) |

Client versions: each detail page (`meta.json` of the run).

### Brokers

| Broker | Config |
|--------|--------|
| Stock Mosquitto | Mosquitto's default flow control (CONNACK Receive Maximum 20, 1000 queued), `set_tcp_nodelay true`, no persistence, `$SYS` or logs |
| Mosquitto without flow control | The same plus `max_inflight_messages 0` (CONNACK Receive Maximum 65 535) and `max_queued_messages 0` |
| Mock | Out-of-process MQTT 5 broker built for the bench: one worker thread, `TCP_NODELAY`, honours the client's Receive Maximum, one write per batch of PUBACKs or deliveries, forwards a PUBLISH without properties without decoding it, counts PUBLISH frames. Faster than every client, so it shows each client's ceiling. Not a broker claim |

## Fairness rules

- **Same knobs, otherwise defaults.** Every client announces Receive Maximum 1024 (the defaults differ: glide 256, the others 65 535) and uses `TCP_NODELAY` (the default of glide and mqtt5, set for rumqttc). rumqttc also gets a 1 MiB packet limit, because its 10 KiB default rejects the 16 KiB payloads. Nothing else is tuned for any client.
- **The harness runs where application code runs:** callers, rate generator and consumer are tasks on the client's Tokio runtime, the same code for every client.
- **Load generator and mock are not the limit.** Both are separate pinned processes; the mock forwards a PUBLISH without properties without decoding it and runs one worker, so on the mock the client sets the ceiling. On Mosquitto the broker limits ingress.
- **Ingress is always a handoff:** decode → bounded app queue → consumer task, for every client. The consumer takes up to 64 messages per `recv_many`, as a high-rate application would.
- **Both ack policies are shown;** a client is compared only with clients running the same policy.
- **Outbound ends on the wire.** On the mock a burst ends when the mock has read all N PUBLISH frames; on Mosquitto only QoS 1 runs outbound (PUBACK proves delivery).
- **Idiomatic APIs.** Pipelined uses `publish_window` (glide), the notice future (rumqttc), spawned publishes (mqtt5). Unsupported capabilities are `n/a`, never emulated.
- **QoS 0 `publish().await` returns at different points:** glide once its write task has encoded the message, rumqttc when the request is on its event-loop channel, mqtt5 after encode and write on the caller. QoS 0 latency measures that point; throughput is always wire-complete.
- **Clients take turns.** Each run of a cell measures every client once, the first client rotating, so host drift hits all clients alike.

## Reproduce

All published numbers come from [`benches/run_all.sh`](benches/run_all.sh) on the [host above](#host). It starts a Podman pod with tuned (1883) and stock (1884) Mosquitto and a Rust container that shares the pod's network and PID namespaces, so the bench can pin the broker with `taskset` and connect over loopback. It pins as [above](#cpu-pinning); on another machine `CLIENT_CPUS`, `BROKER_CPUS` and `PUBLISHER_CPUS` pick the CPUs (performance cores, a separate set per role; the client gets one Tokio worker per CPU). Next to the results it writes `host.txt` (commit, toolchain, kernel, CPUs) and `run.log`, and packs them into `target/bench-results.tar.gz`.

```shell
benches/run_all.sh                    # every run below; or name some: benches/run_all.sh peers-mock payload
python3 benches/render_benchmarks.py  # rewrites the blocks above and benches/results/*.md
```

Every run uses one Tokio worker per client CPU, QoS 0 and 1 and 1 000 000 messages unless noted:

| Run (`target/bench-results/…`) | Settings |
|---|---|
| `peers-mock` | mock broker |
| `peers-mosquitto` | tuned Mosquitto (`MQTT_COMPARE_BROKER=external MQTT_COMPARE_BROKER_PORT=1883`), 200 000 messages |
| `peers-mosquitto-stock` | stock Mosquitto (port 1884), 200 000 messages |
| `capped-mock` | QoS 1, `MQTT_COMPARE_MOCK_DELIVERY_INFLIGHT=32`, `MQTT_COMPARE_SCENARIOS=ingress_load,ingress_rate` |
| `payload` | 500 000 messages, `MQTT_COMPARE_SCENARIOS=ingress_load,outbound_pipelined`, `MQTT_COMPARE_PAYLOADS=16,1024,16384` |

The Mosquitto configs are [`benches/mosquitto/tuned.conf`](benches/mosquitto/tuned.conf) and [`benches/mosquitto/stock.conf`](benches/mosquitto/stock.conf); the stock one only drops the two flow-control lines, so it falls back to Mosquitto's defaults (inflight 20, 1000 queued).
