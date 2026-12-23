//! Report a few demo metrics to a remote collector over HTTP or framed TCP.
//!
//! The recorder collects once per second by default. This example emits a
//! counter, a gauge and a histogram every 200 ms for five seconds, so it
//! delivers several batches before the final shutdown flush.
//!
//! ```sh
//! METRICS_COLLECTOR_URL=http://collector.example.com:10000/v1/batches \
//! METRICS_COLLECTOR_TOKEN=... \
//! cargo run -p metrics-summary-sink-remote --example collector_demo
//! ```
//!
//! Use `METRICS_COLLECTOR_URL=tcp://collector.example.com:10000` to send the
//! same batches over the collector's framed TCP transport.
//!
//! Optional environment:
//! - `METRICS_INSTANCE`: instance label (default `pid-<pid>`)
//! - `METRICS_DURATION_MS`: demo duration in milliseconds (default `5000`)
//!
//! The example uses [`AckPolicy::Enqueued`]. A collector configured with
//! `wait_for_async_insert = false` rejects `ClickHouseConfirmed` requests, while
//! `Enqueued` is accepted in both modes. An Enqueued ACK means the collector has
//! accepted the batch in memory, not that ClickHouse has stored it.
//!
//! Custom label keys must match columns provisioned in both ClickHouse tables.
//! The tables created by `deploy/clickhouse/schema.sql` include `tag`, so this
//! example uses that column for its label.

use metrics_exporter_summary::{metrics, Builder};
use metrics_summary_sink_remote::{AckPolicy, Endpoint, RemoteConfig, RemoteSink};
use std::{thread, time::Duration};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address = std::env::var("METRICS_COLLECTOR_URL")?;
    let endpoint = match address.strip_prefix("tcp://") {
        Some(socket) => Endpoint::Tcp(socket.parse()?),
        None => Endpoint::Http(address),
    };
    let token = std::env::var("METRICS_COLLECTOR_TOKEN")?;
    let mut remote = RemoteConfig::new(endpoint);
    remote.bearer_token = Some(token);
    remote.ack_policy = AckPolicy::Enqueued;
    let sink = RemoteSink::new(remote)?;

    let instance =
        std::env::var("METRICS_INSTANCE").unwrap_or_else(|_| format!("pid-{}", std::process::id()));
    let duration_ms = std::env::var("METRICS_DURATION_MS")
        .ok()
        .map(|value| value.parse::<u64>())
        .transpose()?
        .unwrap_or(5_000);

    let (recorder, control) = Builder::for_service("collector-demo", instance)?.build(sink)?;
    recorder.install()?;

    let requests = metrics::counter!("demo.requests.total", "tag" => "read");
    let inflight = metrics::gauge!("demo.requests.inflight");
    let latency = metrics::histogram!("demo.request.latency_ns", "tag" => "read");

    for i in 0..(duration_ms / 200).max(1) {
        inflight.increment(1.0);
        requests.increment(1);
        latency.record((i + 1) as f64 * 1_000_000.0); // 1 ms, 2 ms, ...
        thread::sleep(Duration::from_millis(150));
        inflight.decrement(1.0);
        thread::sleep(Duration::from_millis(50));
    }

    // The collector only accepts new batches until shutdown starts. Stop all
    // producer work first, then let shutdown collect and deliver the final window.
    let report = control.shutdown(Duration::from_secs(30))?;
    println!("shutdown report: {report:?}");
    if let Some(error) = control.last_write_error() {
        eprintln!("last write error: {error:?}");
    }
    if !report.is_success() {
        return Err("metrics delivery did not complete successfully".into());
    }
    Ok(())
}
