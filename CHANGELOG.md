# Changelog

All seven crates in this workspace share a release version.

## Unreleased

### Added

- Deserialize one `ExporterConfig` to select memory, collector or direct
  ClickHouse delivery. The [TOML example](crates/metrics-exporter-summary/examples/exporter.toml)
  covers all three. Recorder `Config` also supports Serde on its own.
- Implement `SinkFactory` on a custom configuration type to use
  `ExporterConfig<MyConfig>` and return a typed handle in `exporter.sink_handle`.

### Changed

- The exporter now includes the `memory` sink by default. Enable `collector`
  or `clickhouse` individually, or `sinks` for all three. Disable default
  features to build without any built-in sink dependencies.
- Add `ca_file: None` to complete `RemoteConfig` and `ClickHouseConfig`
  struct literals. Use `ca_file` for a PEM bundle on disk or `tls_ca_pem`
  for bytes supplied from Rust. Only the file path is serialized.
- The network examples moved to `metrics-exporter-summary`. Run
  `cargo run -p metrics-exporter-summary --features clickhouse --example direct`
  for direct inserts. Use `--features collector` for `remote` and `collector_demo`.

## 0.1.0-rc.3

### Upgrading from 0.1.0-rc.2

- Explicit collector limits still apply. Check that `[collector].dedup_capacity`
  is at least `max_pending_batches`. If you set only `dedup_capacity = 4096`,
  restore `max_pending_batches = 1024` or raise the capacity to at least 8192
  to pass startup validation. Review memory and file descriptor limits. The
  updated systemd unit raises `LimitNOFILE` from 4096 to 65536.
- Building the collector on non-MSVC targets now requires a C compiler and Make.
- For complete `ClickHouseConfig` literals, add `wait_for_async_insert: true`,
  `async_insert_busy_timeout_ms: None` and `wait_for_async_insert_timeout: None`
  or use `..Default::default()`. Account for `clickhouse_enqueued_batches`
  when constructing or destructuring collector `Diagnostics`.
- Custom `GroupWriter` implementations that return before storage confirmation
  should return `false` from `confirms_storage()`. Switch clients to
  `AckPolicy::Enqueued` before opting out of confirmation.

The minimum Rust version remains 1.100. The supplied ClickHouse tables and
MessagePack wire version 1 are unchanged.

### Added

- The [collector demo](crates/metrics-exporter-summary/examples/collector_demo.rs)
  sends a counter, a gauge and a histogram over HTTP or framed TCP.
- With `async_insert = true`, set `[clickhouse].wait_for_async_insert = false` to
  return after ClickHouse accepts each INSERT into its buffer. This disables
  confirmed ACKs and exposes `clickhouse_enqueued_batches` separately. Later
  flush errors can cause silent loss. Waiting remains the default.
- The ClickHouse sink and collector accept optional `async_insert_busy_timeout_ms`
  (milliseconds) and `wait_for_async_insert_timeout` (seconds) settings for
  asynchronous inserts. Business writes and self-metrics use the same settings.
- The collector accepts a top-level `bearer_token` and `[clickhouse].password`
  in TOML. `METRICS_COLLECTOR_TOKEN` and `CLICKHOUSE_PASSWORD` override the
  corresponding settings independently. Startup logs identify the source
  without printing credential values.

### Changed

- The collector binary now uses TiKV jemalloc on non-MSVC targets.
  Applications embedding the collector library keep their own allocator.
- The collector binary accepts a top-level `network_threads` setting.
  The defaults follow the available CPU count, capped at 16 for
  `network_threads` and 8 for `write_concurrency`. Both can be set independently.
- Collector defaults now allow 8,192 connections, 256 concurrent requests,
  8,192 pending batches within 2 GiB, 256 batches per write group and 262,144
  deduplication entries. Review memory and open-file limits when upgrading.

### Fixed

- Collector self-metrics now honor `[clickhouse].async_insert`. This restores
  self-monitoring histograms on ClickHouse 22.8.4.7 when asynchronous inserts
  are enabled.

## 0.1.0-rc.2

### Upgrading from 0.1.0-rc.1

- The collector now accepts HTTP and framed TCP on one port.
  Replace `http_listen` and `tcp_listen` with one top-level `listen` address
  in [collector.toml](deploy/collector/collector.toml). Point both clients
  and any proxy backends at that address. The MessagePack wire format and
  ACK policies are unchanged.
- Remove `http` and `tcp` from Cargo features for `metrics-summary-collector`
  and `metrics-summary-sink-remote`. HTTP and TCP remain available even
  with `--no-default-features`. Review access to the shared port if you
  previously exposed a single protocol. The shared port also serves the
  public HTTP probes `/healthz` and `/readyz`.
- In embedded collectors, replace `serve_http` and `serve_tcp` with
  `Collector::serve(listener, shutdown)`. Both protocols share the configured
  connection and request limits.
- Match both `Endpoint::Http` and `Endpoint::Tcp` in remote clients. If you
  previously built with TCP alone, use `RemoteConfig::new(endpoint)` or add
  `tls_ca_pem: None` to complete struct literals.

The minimum Rust version remains 1.100. The supplied ClickHouse tables and
MessagePack wire version 1 are unchanged.

### Fixed

- The collector isolates source batches with missing or mistyped ClickHouse
  label columns before the first INSERT. Other batches in the group can still
  reach storage. An uncertain previous write keeps the group together.
- A collector writer waiting to retry can no longer consume the notification
  for a newly filled group. Recorder retries now include the source session
  in their jitter and stay staggered at the backoff cap.

### Performance

- The sampler reserves rows for scalars and active histograms. Idle histogram
  series no longer consume spare row capacity in retained snapshots.
- Decoding row labels skips the intermediate tree map. The new
  `Labels::try_from(Vec<(String, String)>)` accepts unordered pairs and
  rejects duplicate keys.
- Framed TCP avoids redundant socket timeout updates while preserving the
  total deadline across partial reads and writes.

## 0.1.0-rc.1

### Upgrading from 0.1.0-alpha

- **Rust 1.100 or newer is required**, up from 1.95.
- The recorder now implements `metrics` 0.25. Use
  `metrics_exporter_summary::metrics` or update direct dependencies to 0.25.
  The 0.24 and 0.25 facades use separate global recorders.
- **Automatic collection now defaults to one second**, down from ten.
  Set `Config::collect_interval` to `Some(Duration::from_secs(10))` to keep
  the old frequency. Windows align to multiples of the interval since the
  Unix epoch. The first window can be short, missed boundaries are skipped,
  and a manual flush leaves the next boundary in place.
- Construct immutable batches with `Batch::from(BatchData { ... })` and recover
  the editable payload with `Batch::into_data()`. Convert row names to `Arc<str>`
  and label maps to `Labels` with `.into()`. The `effective_labels()` helper
  now accepts `&Labels` and returns `Labels` on success.
- Add `compression_blocks: 0` to exhaustive recorder `Config` literals to keep
  inline histogram compression.
- Update custom collector implementations of `GroupWriter::write_group()` to
  take `&[PreparedBatch]`. Call `PreparedBatch::batch()` to access the original
  batch. Cached ClickHouse payloads count toward `max_pending_bytes`.

HTTP and TCP retain MessagePack wire version 1. The supplied ClickHouse table
definitions are unchanged.

### Added

- `SummaryRecorder::operation()` binds a counter, an in-flight gauge and a
  duration histogram together. Dropping the guard records elapsed nanoseconds,
  including on cancellation. Use `bind_group()` for other fixed groups.
- `FlushReport::target_succeeded` reports the outcome of the requested window.
  `is_success()` still covers all windows through that target.
- A positive `Config::compression_blocks` enables bounded background histogram
  compression. If the pool is exhausted, recording falls back to inline work.
  Track these events with `DiagnosticsSnapshot::compression_fallbacks`.
- The collector can export its own request, backlog and write metrics directly
  to ClickHouse. The `self-metrics` feature is included by default. Enable it
  at runtime with `enabled = true` under `[self_metrics]` in the
  [collector configuration](deploy/collector/README.md#collector-self-monitoring).

### Performance

- A sharded handle cache avoids allocations on repeated facade lookups for
  registered keys. Common counter and gauge updates use atomic operations.
  Histogram recording batches accounting work in `record_many()`.
- Immutable batches share sorted labels and reuse successful validation under
  identical limits. Strictly increasing metric IDs skip the duplicate ID set.
- Remote retries can reuse encoded bytes for the same immutable batch.
  ClickHouse writes can reuse prepared rows and look up label columns by
  borrowed name. The collector evicts completed batches in completion order.

### Hashing and trusted inputs

The local recorder always uses foldhash for its registry and sampled batches.
Normalize external input before using it in metric names or labels.
The default `foldhash` feature also speeds up general validation and collector
batch ID lookups for trusted senders. For untrusted senders, use the standard
library hasher for ingestion while keeping HTTP, TCP and self-monitoring.
See the [0.1.0-rc.1 collector build instructions](https://github.com/SF-Zhou/metrics-exporter-summary/blob/v0.1.0-rc.1/deploy/collector/README.md).

Cargo combines features across dependencies. Library users should disable
`metrics-summary-core/foldhash` on every dependency path.

## [0.1.0-alpha](https://crates.io/crates/metrics-exporter-summary/0.1.0-alpha) (2026-10-08)

Initial release of the thread-sharded recorder, shared batch model, memory and
ClickHouse sinks, MessagePack protocol, remote sink and HTTP/TCP collector.
