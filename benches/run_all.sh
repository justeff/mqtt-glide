#!/bin/sh
# Every run BENCHMARKS.md publishes, as published: a Podman pod with tuned (1883) and stock (1884)
# Mosquitto and a Rust container sharing its network and PIDs, so the bench pins the broker with
# taskset and connects over loopback.
#
#   benches/run_all.sh                    # all runs: peers-mock peers-mosquitto peers-mosquitto-stock
#                                         #           capped-mock payload
#   benches/run_all.sh peers-mock payload # only these
#
# Each role gets its own CPUs, by default those of the published host: the client (whole bench
# process, one Tokio worker per CPU) on 0-1, the broker (mock or Mosquitto) on 2, the publisher on
# 3. Elsewhere pick performance cores, a separate set per role, e.g.
#   CLIENT_CPUS=0-1 BROKER_CPUS=4 PUBLISHER_CPUS=6 benches/run_all.sh
# (on a hybrid Intel CPU under Linux the performance cores are in /sys/devices/cpu_core/cpus).
#
# Run from the repository root. Results land in target/bench-results/<run>/, next to host.txt
# (commit, toolchain, kernel, CPUs) and run.log, all packed into target/bench-results.tar.gz;
# `python3 benches/render_benchmarks.py` then rewrites BENCHMARKS.md and benches/results/.
set -eu

CLIENT_CPUS="${CLIENT_CPUS:-0-1}"
BROKER_CPUS="${BROKER_CPUS:-2}"
PUBLISHER_CPUS="${PUBLISHER_CPUS:-3}"
# CPUs in a taskset list such as 0-1,4.
cpu_count() { echo "$1" | tr ',' '\n' | awk -F- '{ n += ($2 == "" ? 1 : $2 - $1 + 1) } END { print n }'; }
WORKERS=$(cpu_count "$CLIENT_CPUS")

RUNS="${*:-peers-mock peers-mosquitto peers-mosquitto-stock capped-mock payload}"
for run in $RUNS; do
  case $run in
    peers-mock | peers-mosquitto | peers-mosquitto-stock | capped-mock | payload) ;;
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
  lscpu 2>/dev/null | sed -n 's/^Model name: *\(.*\)/cpu: \1/p' || true
  cat /sys/firmware/acpi/platform_profile 2>/dev/null | sed 's/^/platform profile: /' || true
  echo "cpus: client $CLIENT_CPUS ($WORKERS Tokio workers), broker $BROKER_CPUS, publisher $PUBLISHER_CPUS"
  echo "podman: $(podman version --format '{{.Client.Version}}' 2>/dev/null)"
} > $out/host.txt

podman pod rm -f glidebench 2>/dev/null || true
trap 'podman pod rm -f glidebench >/dev/null 2>&1 || true' EXIT
podman pod create --name glidebench --share net,ipc,uts,pid
# No SELinux relabel of the repository: the containers only read the configs and the sources.
podman run -d --pod glidebench --name mosq --security-opt label=disable \
  -v ./benches/mosquitto/tuned.conf:/mosquitto/config/mosquitto.conf:ro eclipse-mosquitto:2.1.2-alpine
podman run -d --pod glidebench --name mosqstock --security-opt label=disable \
  -v ./benches/mosquitto/stock.conf:/mosquitto/config/mosquitto.conf:ro eclipse-mosquitto:2.1.2-alpine

{ rc=0; podman run --rm --pod glidebench --cap-add SYS_NICE --security-opt label=disable \
  -e RUNS="$RUNS" -e CLIENT_CPUS="$CLIENT_CPUS" -e BROKER_CPUS="$BROKER_CPUS" -e PUBLISHER_CPUS="$PUBLISHER_CPUS" \
  -e WORKERS="$WORKERS" -v "$PWD":/src -w /src docker.io/library/rust:1-trixie sh -euc '
  taskset -c "$CLIENT_CPUS,$BROKER_CPUS,$PUBLISHER_CPUS" true 2>/dev/null \
    || { echo "CPUs $CLIENT_CPUS / $BROKER_CPUS / $PUBLISHER_CPUS not all available (has $(nproc))" >&2; exit 2; }
  apt-get update -qq && apt-get install -y -qq procps util-linux python3 git >/dev/null
  {
    echo "linux: $(uname -srm), $(nproc) CPUs"
    rustc -V
    grep -m1 "^PRETTY_NAME" /etc/os-release
  } >> target/bench-results/host.txt
  for pid in $(pgrep -x mosquitto); do taskset -a -p -c "$BROKER_CPUS" "$pid" >/dev/null; done
  git config --global --add safe.directory "*"
  echo "commit $(git rev-parse --short HEAD)"
  cargo bench --no-run --features __bench --bench mqtt_compare

  base="TOKIO_WORKER_THREADS=$WORKERS MQTT_COMPARE_QOS=0,1 MQTT_COMPARE_LOAD_MSGS=1000000 MQTT_COMPARE_BROKER_CPUS=$BROKER_CPUS MQTT_COMPARE_PUBLISHER_CPUS=$PUBLISHER_CPUS"
  bench() {
    out=$1; target=$2; shift 2
    echo "== $out $(date +%T)"
    rm -rf "target/bench-results/$out"
    env $base "$@" MQTT_COMPARE_OUT="target/bench-results/$out" \
      taskset -c "$CLIENT_CPUS" cargo bench --features __bench --bench "$target"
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
    esac
  done
  echo "== done $(date +%T)"
' || rc=$?; echo $rc > $out/.status; } 2>&1 | tee $out/run.log
status=$(cat $out/.status); rm -f $out/.status
[ "$status" -eq 0 ] || { echo "failed ($status), see $out/run.log" >&2; exit "$status"; }
tar -czf $out.tar.gz -C target $(for run in $RUNS; do echo "bench-results/$run"; done) bench-results/host.txt bench-results/run.log
echo "done: $out.tar.gz"
