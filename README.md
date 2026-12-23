# metrics-exporter-summary

[![CI](https://github.com/SF-Zhou/metrics-exporter-summary/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/SF-Zhou/metrics-exporter-summary/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/metrics-exporter-summary)](https://crates.io/crates/metrics-exporter-summary)
[![API documentation](https://docs.rs/metrics-exporter-summary/badge.svg)](https://docs.rs/metrics-exporter-summary)
[![Minimum Rust version](https://img.shields.io/crates/msrv/metrics-exporter-summary)](Cargo.toml)
[![License](https://img.shields.io/crates/l/metrics-exporter-summary)](#license)

A Rust [`metrics`](https://docs.rs/metrics/0.25) recorder that summarizes counters,
gauges and histograms in one-second windows by default. Keep snapshots in memory,
write directly to ClickHouse, or send batches to a shared collector over HTTP or TCP.

For example, **10,000 latency samples become one row** when they share a metric
name, label set and collection window. The recorder merges per-thread histograms
and exports the count, sum, exact minimum and maximum, and estimates of p50,
p90, p95 and p99.

[Quick start](#quick-start) · [HTTP example](#instrument-an-http-service) ·
[Choose a sink](#choose-a-sink) · [File configuration](#configure-the-exporter-from-a-file) ·
[Deployment](#deploy-with-clickhouse) ·
[Benchmarks](docs/BENCHMARKS.md) · [Changelog](CHANGELOG.md)

## Quick start

With Rust 1.100 or newer, add these dependencies to your application's `Cargo.toml`.
The memory sink needs no database or async runtime.

```toml
[dependencies]
metrics-exporter-summary = "=0.1.0-rc.3"
metrics-summary-sink-memory = "=0.1.0-rc.3"
```

Save this as `src/main.rs` and run `cargo run`. The example uses a local recorder
and closes a single window at shutdown so the result is independent of timing.

```rust
use metrics_exporter_summary::{metrics, Builder, Config};
use metrics_summary_sink_memory::{MemorySink, Retention};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (sink, reader) = MemorySink::new(Retention::default())?;
    let (recorder, control) = Builder::for_service("checkout", "worker-1")?
        .config(Config {
            collect_interval: None,
            ..Config::default()
        })
        .build(sink)?;

    let latency = metrics::with_local_recorder(&recorder, || {
        metrics::histogram!("db.query_ms", "tag" => "read")
    });
    for ms in [2.0, 4.0, 9.0] {
        latency.record(ms);
    }

    let report = control.shutdown_default()?;
    assert!(report.is_success());
    let batch = reader.get(report.target)?;
    assert_eq!(batch.rows.len(), 1);
    println!("{:?}", batch.rows[0].value);
    Ok(())
}
```

The three queries produce one row. All times here are in milliseconds.

```text
HistogramSummary { count: 3, sum: 15.0, min: 2.0, p50: 4.0, p90: 9.0, p95: 9.0, p99: 9.0, max: 9.0 }
```

Use the recorder's `metrics` re-export or depend on `metrics` 0.25 directly.
Versions 0.24 and 0.25 have separate global recorders.

## Instrument an HTTP service

Bind one operation per route at startup, before `install()` consumes the recorder.
Share the operation through application state and call `start()` in the handler.

```rust
let requests = recorder.operation("server.requests", [("tag", "work")])?;
recorder.install()?;

{
    let _request = requests.start();
    // Handle GET /work here.
}
```

Starting the operation increments `server.requests.total` and `server.requests.in_flight`.
Dropping the guard decrements the gauge and records `server.requests.duration`
in nanoseconds, even if the request was cancelled. If you also use global
`metrics` macros, cache their handles after installation.

Try the [Axum example](crates/metrics-exporter-summary/examples/server.rs) from
the repository root.

```sh
cargo run -p metrics-exporter-summary --example server
```

In another terminal, send a request and wait for the next collection.

```sh
curl -fsS http://127.0.0.1:3000/work
sleep 1
curl -fsS http://127.0.0.1:3000/metrics
curl -fsS http://127.0.0.1:3000/diagnostics
```

`/metrics` reads the latest **JSON snapshot** without triggering collection.
It returns HTTP 503 until the first snapshot is ready. `/diagnostics` reports
exporter health and the last write error. Press Ctrl-C to drain active requests
and print the final snapshot.

## Read a collection window

By default, the recorder aims to collect at each whole second and skips missed
boundaries. Calling `control.flush(timeout)` closes the current window without
moving the next scheduled boundary. Set `collect_interval: None` to collect
only on flush and shutdown.

| Instrument | Value in the batch | Window with no updates |
| --- | --- | --- |
| Counter | Increments during the window. `absolute(v)` contributes only new increases. | Zero |
| Gauge | Current signed 64-bit integer. Fractional updates are rejected. | Last value, once initialized |
| Histogram | Count, sum, min, max and four percentile estimates | No row |

Each [batch](https://docs.rs/metrics-summary-core) carries a source session and
sequence number. `timestamp` is the collection finish time in Unix nanoseconds.
`duration_ns` measures elapsed time on a monotonic clock, starting at recorder
creation for the first window and at the previous collection's finish thereafter.
For the cost of collection itself, read `control.diagnostics().last_collection_ns`.

## Choose a sink

Select a destination in [one configuration file](#configure-the-exporter-from-a-file)
or pass a sink to `Builder::build`. The same instrumentation works with all three.

| Sink | When delivery succeeds | Example |
| --- | --- | --- |
| [`MemorySink`](https://docs.rs/metrics-summary-sink-memory) | The snapshot is available in a bounded in-process history. | [Read individual batches](crates/metrics-exporter-summary/examples/memory.rs) |
| [`ClickHouseSink`](https://docs.rs/metrics-summary-sink-clickhouse) | ClickHouse has confirmed all inserts (default) or [accepted them into its async buffer](deploy/collector/README.md#clickhouse-async-inserts) when waiting is disabled. | [Write directly](crates/metrics-exporter-summary/examples/direct.rs) |
| [`RemoteSink`](https://docs.rs/metrics-summary-sink-remote) | The collector has accepted the batch in memory (`Enqueued`, default) or confirmed all inserts (`ClickHouseConfirmed`). | [Send to a collector](crates/metrics-exporter-summary/examples/remote.rs), [demo service](crates/metrics-exporter-summary/examples/collector_demo.rs) |

Stop producers before calling `control.shutdown_default()`. It collects the final
window and waits for delivery. Both shutdown and flush block, so run them off
async worker threads. **Check `report.is_success()`** for cumulative losses even
when the call returns `Ok(report)`. Use `report.target_succeeded` to check just
the requested collection and its sink flush.

Queues are bounded and have no write-ahead log. A full recorder queue drops the
new batch. Crashes and exhausted retries can lose data. A timeout can leave the
write outcome unknown, so retries can duplicate rows. Inserts into the two
ClickHouse tables can succeed independently.

## Configure the exporter from a file

`ExporterConfig` is available in this checkout and will ship after rc.3.
Deserialize it with your application's Serde format, or embed it as a field
in a larger config. For TOML, add `toml` to the application.

The exporter enables only `memory` by default. Enable the `collector` or
`clickhouse` Cargo feature for the corresponding network sink. Enable `sinks`
to switch among all three by editing `sink.type` without recompiling.
Deserialization rejects a destination that the binary does not include.

```toml
application = "checkout"
instance = "worker-1"

[recorder]
collect_interval = "1s"

[sink]
type = "memory"
max_snapshots = 60
```

```rust
use metrics_exporter_summary::{metrics, ExporterConfig, SinkHandle};

let config: ExporterConfig = toml::from_str(&std::fs::read_to_string("exporter.toml")?)
    .map_err(|_| "invalid exporter configuration")?;
let exporter = config.build()?;
exporter.recorder.install()?;
metrics::counter!("orders").increment(1);
// Stop producers before shutdown.
let report = exporter.control.shutdown_default()?;
assert!(report.is_success());
if let SinkHandle::Memory(reader) = exporter.sink_handle {
    let batch = reader.get(report.target)?;
    println!("{:?}", batch.rows);
}
```

To send to a collector, replace the entire `[sink]` section. For framed TCP,
use a numeric address such as `tcp://127.0.0.1:9091`. Use `clickhouse_confirmed`
only when the collector supports confirmed writes.

```toml
[sink]
type = "collector"
endpoint = "http://127.0.0.1:9091/v1/batches"
bearer_token = "replace-with-collector-token"
ack_policy = "enqueued"
```

For direct inserts, use the ClickHouse HTTP(S) endpoint. Set
`wait_for_async_insert = false` only if you accept the risk of silent loss
after ClickHouse queues an async insert.

```toml
[sink]
type = "clickhouse"
endpoint = "http://127.0.0.1:8123"
database = "metrics_summary"
async_insert = true
wait_for_async_insert = true
```

Omit `hostname` to discover it at startup. Omit `[recorder]` for the defaults,
or set `collect_interval = "off"` for manual collection. Both network sinks
accept `connect_timeout`, `request_timeout`, `max_encoded_bytes` and an HTTPS
`ca_file`. The recorder's write deadline still caps each attempt.
The exporter uses the credentials supplied in its configuration. Serialization
includes those values, so protect files and avoid logging raw parser errors.

Run the [example](crates/metrics-exporter-summary/examples/configured.rs)
with the [sample file](crates/metrics-exporter-summary/examples/exporter.toml)
from the workspace root.

```sh
cargo run -p metrics-exporter-summary --features sinks --example configured -- \
  crates/metrics-exporter-summary/examples/exporter.toml
```

If the destination is fixed, use its configuration type directly. For example,
`ExporterConfig<Retention>` takes a `[sink]` table without `type` and returns
a `SnapshotReader` in `exporter.sink_handle`.

For a custom destination, implement `SinkFactory` on a Serde configuration
type and deserialize `ExporterConfig<MyConfig>`. The
[channel sink test](crates/metrics-exporter-summary/tests/custom_sink.rs)
shows how to define the `[sink]` fields and return a typed handle through
the same `config.build()?` call. Use `default-features = false` to omit
all built-in sinks.

## Deploy with ClickHouse

1. Apply the [schema](deploy/clickhouse/schema.sql) using the
   [ClickHouse guide](deploy/clickhouse/README.md). Both the direct sink and
   collector use the ClickHouse HTTP(S) endpoint, typically port 8123 for HTTP.
2. For multiple services, the [collector](https://docs.rs/metrics-summary-collector)
   can group their batches into larger inserts. Configure the
   [collector service](deploy/collector/README.md) and use the same
   [MessagePack protocol](https://docs.rs/metrics-summary-protocol) version on
   both ends. Direct writers can skip this step.
3. Connect [Grafana](deploy/grafana/README.md) or run the
   [example queries](deploy/clickhouse/queries.sql) against `metrics_summary`.

### Labels and queries

`Builder::for_service` discovers the OS hostname. The source supplies `host` and
`instance` unless a metric overrides them. For each custom label, provision a
matching `String` or `LowCardinality(String)` column in every table that receives it.

- **`counters`** stores both counter deltas and gauge snapshots in `val`. Give
  them distinct names. Sum counter deltas over a time range. Gauge samples within
  the same second have no guaranteed order.
- **`distributions`** stores the mean and count for each window. Combine means
  with `sum(mean * count) / sum(count)`. Averaging or taking the maximum of
  per-window p99 values cannot recover a global p99.

### Collector configuration

Install the release candidate and validate the
[sample configuration](deploy/collector/collector.toml) from the workspace root.
The check runs without opening a listener or writing to ClickHouse.

```sh
cargo install metrics-summary-collector --version '=0.1.0-rc.3' --locked
metrics-summary-collector --config deploy/collector/collector.toml --check-config
```

The collector accepts HTTP and framed TCP on **one port**. The template sets
`listen = "0.0.0.0:9091"`. Clients can use `http://127.0.0.1:9091/v1/batches`
or `tcp://127.0.0.1:9091` on the same host. When upgrading from rc.1, replace
`http_listen` and `tcp_listen` with `listen` and update clients and proxies to
use the shared address. See the [deployment guide](deploy/collector/README.md).

Set `METRICS_COLLECTOR_TOKEN` and any required `CLICKHOUSE_PASSWORD` in the
environment, or use a top-level `bearer_token` and a `password` under
`[clickhouse]` in a private TOML file. Each environment variable overrides
its corresponding setting. The collector logs overrides without printing values.
For encrypted transport, terminate TLS at an HTTPS proxy or a TCP tunnel.

To send sample metrics to a running collector, export `METRICS_COLLECTOR_TOKEN`
in the client shell and run the [demo](crates/metrics-exporter-summary/examples/collector_demo.rs)
from the workspace root. It uses `AckPolicy::Enqueued` and the sample ClickHouse schema.

```sh
METRICS_COLLECTOR_URL=http://127.0.0.1:9091/v1/batches \
  cargo run -p metrics-exporter-summary --features collector --example collector_demo
```

The default `foldhash` feature assumes trusted batch producers. For untrusted
senders, add `--no-default-features --features self-metrics` to the build command.
Library users must disable `metrics-summary-core/foldhash` on every dependency path.
The recorder always uses foldhash for local instrumentation.

## Monitor and tune

- **Series count** — Use route templates instead of raw paths. Registered series
  live until shutdown. Both `max_series` and the batch byte budget limit admission.
  Check `registered_series` and `registrations_rejected` in `control.diagnostics()`.
- **Delivery** — Track dropped samples, dropped batches and write failures.
  `control.last_write_error()` retains the latest error even after a successful
  retry. Set `enabled = true` under `[self_metrics]` to export the collector's
  backlog and `dropped_after_acceptance` directly to ClickHouse.
  See [collector metrics and queries](deploy/collector/README.md#collector-self-monitoring).
- **Recording cost** — Histogram compression runs inline by default. Set
  `Config::compression_blocks` above zero to offload full buffers to a worker.
  When no spare buffer is available, the recording thread compresses inline.
  Watch `compression_fallbacks` and [benchmark both modes](docs/BENCHMARKS.md#recording-cost).

## Development

The workspace leaves `Cargo.lock` untracked. Generate it once before running
the checks with `--locked`.

```sh
cargo +1.100.0 generate-lockfile
cargo fmt --all -- --check
cargo test --workspace --all-features --locked
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
```

For the opt-in integration tests, use a [disposable ClickHouse instance](deploy/clickhouse/README.md).

[Design notes (Chinese)](DESIGN.md) · [CI workflow](.github/workflows/ci.yml) ·
[Release guide](docs/RELEASING.md)

## License

Choose either the [MIT License](LICENSE-MIT) or the [Apache License 2.0](LICENSE-APACHE).
