#!/bin/sh
# Every run BENCHMARKS.md publishes, as published: a Podman pod with tuned (1883) and stock (1884)
# Mosquitto and a Rust container sharing its network and PIDs, so the bench pins the broker with
# taskset and connects over loopback. Client on CPUs 0-3, broker 4-7, publisher 8-11 (12 CPUs).
#
#   benches/run_all.sh                  # all runs: peers-mock peers-mosquitto peers-mosquitto-stock
#                                       #           capped-mock payload fanin
#   benches/run_all.sh peers-mock fanin # only these
#
# Run from the repository root. Results land in target/bench-results/<run>/, next to host.txt
# (commit, toolchain, kernel, CPUs) and run.log, all packed into target/bench-results.tar.gz to
# send back; `python3 benches/render_benchmarks.py` then rewrites BENCHMARKS.md and benches/results/.
set -eu

RUNS="${*:-peers-mock peers-mosquitto peers-mosquitto-stock capped-mock payload fanin}"
for run in $RUNS; do
  case $run in
    peers-mock | peers-mosquitto | peers-mosquitto-stock | capped-mock | payload | fanin) ;;
    *) echo "unknown run: $run" >&2; exit 2 ;;
  esac
done
[ -f benches/run_all.sh ] || { echo "run from the repository root" >&2; exit 2; }
out=target/bench-results
mkdir -p $out
{
  echo "date: $(date -u +%FT%TZ)"
  echo "commit: $(git rev-parse --short HEAD 2>/dev/null)$(git diff --quiet 2>/dev/null || echo ' (dirty)')"
  echo "host: $(uname -srm)"
  sysctl -n machdep.cpu.brand_string 2>/dev/null | sed 's/^/cpu: /' || true
  podman version --format 'podman: {{.Client.Version}} / {{.Server.Version}}' 2>/dev/null || true
} > $out/host.txt

podman pod rm -f glidebench 2>/dev/null || true
trap 'podman pod rm -f glidebench >/dev/null 2>&1 || true' EXIT
podman pod create --name glidebench --share net,ipc,uts,pid
podman run -d --pod glidebench --name mosq \
  -v ./benches/mosquitto/tuned.conf:/mosquitto/config/mosquitto.conf:ro eclipse-mosquitto:2.1.2-alpine
podman run -d --pod glidebench --name mosqstock \
  -v ./benches/mosquitto/stock.conf:/mosquitto/config/mosquitto.conf:ro eclipse-mosquitto:2.1.2-alpine

{ rc=0; podman run --rm --pod glidebench --cap-add SYS_NICE -e RUNS="$RUNS" -v "$PWD":/src -w /src \
  docker.io/library/rust:1-trixie sh -euc '
  [ "$(nproc)" -ge 12 ] || { echo "needs 12 CPUs (client 0-3, broker 4-7, publisher 8-11), has $(nproc)" >&2; exit 2; }
  apt-get update -qq && apt-get install -y -qq procps util-linux python3 git >/dev/null
  {
    echo "linux: $(uname -srm), $(nproc) CPUs"
    rustc -V
    grep -m1 "^PRETTY_NAME" /etc/os-release
  } >> target/bench-results/host.txt
  for pid in $(pgrep -x mosquitto); do taskset -a -p -c 4-7 "$pid" >/dev/null; done
  git config --global --add safe.directory "*"
  echo "commit $(git rev-parse --short HEAD)"
  cargo bench --no-run --features __bench,stats,flume,async-channel --bench mqtt_compare --bench ingress_fanin

  base="TOKIO_WORKER_THREADS=4 MQTT_COMPARE_QOS=0,1 MQTT_COMPARE_LOAD_MSGS=1000000 MQTT_COMPARE_BROKER_CPUS=4-7 MQTT_COMPARE_PUBLISHER_CPUS=8-11"
  bench() {
    out=$1; target=$2; shift 2
    echo "== $out $(date +%T)"
    rm -rf "target/bench-results/$out"
    env $base "$@" MQTT_COMPARE_OUT="target/bench-results/$out" \
      taskset -c 0-3 cargo bench --features __bench,stats,flume,async-channel --bench "$target"
  }

  for run in $RUNS; do
    case $run in
      peers-mock) bench $run mqtt_compare MQTT_COMPARE_BROKER=mock ;;
      peers-mosquitto) bench $run mqtt_compare MQTT_COMPARE_BROKER=external MQTT_COMPARE_BROKER_PORT=1883 \
        MQTT_COMPARE_LOAD_MSGS=200000 ;;
      peers-mosquitto-stock) bench $run mqtt_compare MQTT_COMPARE_BROKER=external MQTT_COMPARE_BROKER_PORT=1884 \
        MQTT_COMPARE_LOAD_MSGS=200000 ;;
      capped-mock) bench $run mqtt_compare MQTT_COMPARE_BROKER=mock MQTT_COMPARE_QOS=1 \
        MQTT_COMPARE_MOCK_DELIVERY_INFLIGHT=32 MQTT_COMPARE_SCENARIOS=ingress_load,ingress_rate ;;
      payload) bench $run mqtt_compare MQTT_COMPARE_BROKER=mock MQTT_COMPARE_LOAD_MSGS=500000 \
        MQTT_COMPARE_SCENARIOS=ingress_load,outbound_pipelined MQTT_COMPARE_PAYLOADS=16,1024,16384 ;;
      fanin) bench $run ingress_fanin ;;
    esac
  done
  echo "== done $(date +%T)"
' || rc=$?; echo $rc > $out/.status; } 2>&1 | tee $out/run.log
status=$(cat $out/.status); rm -f $out/.status
[ "$status" -eq 0 ] || { echo "failed ($status), see $out/run.log" >&2; exit "$status"; }
tar -czf $out.tar.gz -C target $(for run in $RUNS; do echo "bench-results/$run"; done) bench-results/host.txt bench-results/run.log
echo "done: send back $out.tar.gz"
