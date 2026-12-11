//! Absolute multi-client MQTT compare harness (no paired deltas).
//!
//! Runs a scenario matrix for each selected client and writes JSONL under
//! `target/mqtt_compare/<run_id>/` (override with `MQTT_COMPARE_OUT`).
//!
//! See `benches/README.md`.

mod compare;
mod support;

use compare::fixtures::{
    GLIDE_VERSION, bench_runs, child_cpus, client_receive_maximum, ingress_window, load_messages, load_window,
    mock_receive_maximum, parse_clients, parse_concurrency, parse_ingress_rates, parse_rates, peer_mqtt5_version,
    peer_rumqttc_version, rate_secs,
};
use compare::report::{ResultWriter, RunMeta, output_dir};
use compare::run::MatrixCtx;
use compare::{build_matrix, execute_matrix};
use support::broker::{BenchBrokerBackend, bench_broker_backend};
use tokio::runtime::Runtime;

fn host_label() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| "unknown-host".to_owned())
}

/// `Cpus_allowed_list` of this process (e.g. `0-3` under `taskset -c 0-3`).
fn own_cpu_affinity() -> String {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find_map(|line| line.strip_prefix("Cpus_allowed_list:").map(|v| v.trim().to_owned()))
        })
        .unwrap_or_else(|| "unknown".to_owned())
}

fn main() {
    match std::env::var("MQTT_COMPARE_ROLE").as_deref() {
        Ok("publisher") => {
            support::publisher::run_publisher_process();
            return;
        }
        Ok("mock_broker") => {
            support::mock_broker::run_mock_broker_process();
            return;
        }
        _ => {}
    }
    // `cargo test --all-targets` starts benches too; only `cargo bench` passes `--bench`.
    if !std::env::args().any(|arg| arg == "--bench") {
        return;
    }

    let rt = Runtime::new().expect("tokio runtime");
    let broker = rt.block_on(support::broker::start_bench_broker());
    let clients = parse_clients();
    let cells = build_matrix();
    let out = output_dir();
    let run_id = out.file_name().and_then(|s| s.to_str()).unwrap_or("run").to_owned();
    let writer = ResultWriter::create(out.clone(), &clients);
    let client_labels: Vec<&str> = clients.iter().map(|c| c.as_str()).collect();
    writer.write_meta(&RunMeta {
        run_id: &run_id,
        host: &host_label(),
        broker: broker.label(),
        runs: bench_runs(),
        load_messages: load_messages(),
        load_window: load_window(),
        ingress_window: ingress_window(),
        client_receive_max: client_receive_maximum().get(),
        mock_receive_max: (bench_broker_backend() == BenchBrokerBackend::Mock).then(|| mock_receive_maximum().get()),
        worker_threads: std::env::var("TOKIO_WORKER_THREADS").ok(),
        ingress_rates: parse_ingress_rates(),
        concurrency: parse_concurrency(),
        rates: parse_rates(),
        rate_secs: rate_secs(),
        client_cpus: own_cpu_affinity(),
        broker_cpus: child_cpus("MQTT_COMPARE_BROKER_CPUS"),
        publisher_cpus: child_cpus("MQTT_COMPARE_PUBLISHER_CPUS"),
        clients: client_labels,
        glide_version: GLIDE_VERSION,
        rumqttc_version: peer_rumqttc_version(),
        mqtt5_version: peer_mqtt5_version(),
    });

    eprintln!("mqtt_compare absolute matrix");
    eprintln!("  out: {}", writer.dir().display());
    eprintln!("  broker: {}", broker.label());
    eprintln!(
        "  clients: {:?}",
        clients.iter().map(|c| c.as_str()).collect::<Vec<_>>()
    );
    eprintln!(
        "  versions: mqtt-glide {GLIDE_VERSION}, rumqttc-v5-next {}, mqtt5 {}",
        peer_rumqttc_version(),
        peer_mqtt5_version()
    );
    eprintln!("  cells: {}", cells.len());
    eprintln!("  runs (median-of): {}", bench_runs());
    eprintln!(
        "  client RM {}, ingress window {}",
        client_receive_maximum(),
        ingress_window()
    );

    let ctx = MatrixCtx {
        port: broker.port(),
        backend: bench_broker_backend(),
        mock_stats: broker.mock_stats(),
    };
    let dir = writer.dir().to_path_buf();
    // On a worker, like an application's own tasks: `block_on` would run the harness (the
    // ingress consumer, the outbound drivers) on this non-worker thread, and every message it
    // waits for would cost the client a futex wake-up that no real consumer task causes.
    rt.block_on(async move {
        tokio::spawn(async move { execute_matrix(ctx, &clients, &cells, &writer).await })
            .await
            .expect("matrix task");
    });
    eprintln!("done — results in {}", dir.display());
}
