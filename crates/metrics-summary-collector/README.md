# metrics-summary-collector

Authenticated, bounded HTTP/TCP ingestion, source-preserving group writes and graceful shutdown.

Part of the metrics-exporter-summary workspace. Every batch includes a nonempty
hostname, application, instance and a stable source session identity.

Requests and acknowledgments use MessagePack on both transports. HTTP ingestion
uses `POST /v1/batches` with `Content-Type: application/msgpack`; TCP uses the
`MXS1` handshake and big-endian length-prefixed MessagePack frames. Encoded byte
limits and model validation apply before admission.

Set `listen = "127.0.0.1:9091"` in the service configuration or pass a
`TcpListener` to `Collector::serve`. HTTP/1 and framed TCP share that address
in every build. The collector selects the protocol once per connection.

The binary requires bearer authentication for ingestion on both transports.
Library users can configure a token or use `None` to disable authentication.
Plain connections carry the token and metrics without encryption. For TLS,
use an HTTPS proxy or TCP TLS tunnel. HTTPS clients verify the server
certificate and hostname.

Label keys require no allowlist. The collector preserves custom labels, subject
to count, length and text validation. Missing `host` and `instance` inherit the
source hostname and instance for identity and storage; no other labels are added.
ClickHouse stores each supplied label in its matching string column, which must
already exist in the destination table. Conflicts with storage fields are rejected
before the collector accepts ownership.

The built-in writer checks deployed label columns when the group is ready.
If a column is missing or has an incompatible type before the first INSERT,
the collector drops each affected source batch in full and writes the remaining
batches together. An Enqueued ACK still only confirms admission. Monitor
`dropped_after_acceptance` and `last_write_error` for failed batches. A shared
schema failure or an uncertain previous commit keeps the group intact.

Each request streams canonical MessagePack into the deduplication fingerprint.
Terminal entries expire in completion order. Pending entries stay protected
until their worker reports completion, including across retries.

On non-MSVC targets, the collector binary uses TiKV jemalloc even with
`--no-default-features`. Cargo also builds jemalloc for library consumers
on these targets, but the embedding application chooses its own global allocator.

The default `foldhash` feature assumes trusted senders. It speeds up duplicate
checks within batches and batch ID lookups for deduplication and pending work.
For untrusted senders, build with `--no-default-features --features self-metrics`
to keep local self-monitoring while using the standard library hasher
for incoming batches. The content fingerprint stays the same in both builds.

The collector prepares ClickHouse JSONEachRow before acknowledging ownership.
Its optional cache is capped at the batch's estimated model size and charged
by capacity to `max_pending_bytes` through completion. A large expansion or
insufficient remaining cache space falls back to counting bytes and encoding
on the writer. The model and encoded group limits apply in both cases.
Custom `GroupWriter` implementations receive a slice of `PreparedBatch` values
and can read each original model with `PreparedBatch::batch`.

The default `self-metrics` feature lets the service export its own request,
backlog and write metrics directly to ClickHouse through a separate recorder.
Set `enabled = true` in `[self_metrics]` to opt in.
See the [deployment guide](https://github.com/SF-Zhou/metrics-exporter-summary/blob/main/deploy/collector/README.md#collector-self-monitoring)
for metric names, units and queries.

See the crate API documentation for configuration and examples. The repository
README, DESIGN.md and deploy directory describe delivery guarantees, resource
limits, ClickHouse schema, optional TLS termination and operations.

[API documentation](https://docs.rs/metrics-summary-collector).

Rust 1.100 or newer. Licensed under either MIT or Apache-2.0 at your option.
