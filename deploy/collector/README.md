# Collector deployment

## Build and configure

Install rc.2 and download the matching configuration template.

```sh
cargo install metrics-summary-collector --version '=0.1.0-rc.2' --locked
curl -fsSL -o collector-rc.2.toml https://raw.githubusercontent.com/SF-Zhou/metrics-exporter-summary/v0.1.0-rc.2/deploy/collector/collector.toml
metrics-summary-collector --config collector-rc.2.toml --check-config
```

To build from a checkout, run the following commands from the workspace root.
On non-MSVC targets the collector binary uses TiKV jemalloc, which requires
a C compiler and Make at build time. MSVC builds use the system allocator.

```sh
cargo build --release -p metrics-summary-collector
target/release/metrics-summary-collector --config deploy/collector/collector.toml --check-config
```

The collector accepts HTTP/1 and framed TCP on the same socket.
Set one top-level address in [collector.toml](collector.toml).

```toml
listen = "0.0.0.0:9091"
```

Use a private IP or loopback to restrict the bind address. When upgrading
from [rc.1](https://github.com/SF-Zhou/metrics-exporter-summary/blob/v0.1.0-rc.1/deploy/collector/README.md),
replace `http_listen` and `tcp_listen` with `listen` and update clients,
port mappings and proxies to use the chosen port. On the collector host,
the [remote example](../../crates/metrics-summary-sink-remote/examples/remote.rs)
accepts either of these values for `METRICS_COLLECTOR_URL`.

| Protocol | Example URL |
| --- | --- |
| HTTP | `http://127.0.0.1:9091/v1/batches` |
| TCP | `tcp://127.0.0.1:9091` |

The collector identifies the protocol once per connection. Framed TCP starts
with `MXS1`. Both protocols share the connection and request limits, the
ingestion token and the pending batch queue. The collector and remote sink
always include HTTP and TCP. Building the collector with `--no-default-features`
disables `foldhash` and `self-metrics`. The public HTTP probes and authenticated
`/diagnostics` remain available on the shared port.

Default builds assume trusted senders and use `foldhash` for incoming series,
metric IDs and batch IDs. If senders can choose untrusted keys, use the standard
library's randomized hasher for ingestion while keeping both transports and
the local self-monitoring recorder.

```sh
cargo build --release -p metrics-summary-collector --no-default-features --features self-metrics
```

The local recorder always uses foldhash. The SHA-256 content fingerprint,
authentication and validation rules are unchanged.

## Start and stop the service

Apply the [ClickHouse schema](../clickhouse/README.md) first. Supply the
ingestion token and any required database password through the service manager
or a private TOML file. The rc.2 binary only accepts the environment variables.
Build from this checkout before adding either TOML key.

| Credential | TOML setting | Environment variable |
| --- | --- | --- |
| HTTP and TCP ingestion and HTTP diagnostics | Top-level `bearer_token` | `METRICS_COLLECTOR_TOKEN` |
| ClickHouse writes and self-metrics | `password` under `[clickhouse]` | `CLICKHOUSE_PASSWORD` |

Each environment variable takes precedence independently, even when empty.
The collector logs which variable it uses and warns when it overrides a file
setting. The messages omit credential values. The token must contain 1–4096
visible ASCII characters without spaces. A password requires `clickhouse.username`.
`--check-config` validates the effective credentials but allows an absent token
so you can check a template before supplying secrets. Startup requires a token.
Keep files containing credentials out of version control and restrict read
access to the service and its administrators.

Start `metrics-summary-collector --config /etc/metrics-summary/collector.toml`.
SIGINT or SIGTERM stops admission and drains accepted batches within
`shutdown_timeout_ms`. A nonzero exit and structured shutdown report indicate
dropped or still unconfirmed batches.

HTTP ingestion is `POST /v1/batches` with `Content-Type: application/msgpack` and `Authorization: Bearer <token>`. Requests and ACKs use MessagePack with fixed array layouts. Wire v1 rejects compression; histogram fields retain exact `f64` values, and integer fields retain their full signed or unsigned precision. `/healthz` reports process liveness; `/readyz` rejects closing instances. Authenticated `/diagnostics` reports accepted, confirmed, dropped, retries, pending bytes, and oldest pending age. Alert on increasing dropped counts and sustained pending age. Do not interpret Enqueued ACKs as database confirmation.

Each batch carries `timestamp` (signed Unix nanoseconds at collection completion) and `duration_ns` (unsigned monotonic elapsed nanoseconds since the previous collection completed, or since recorder creation for the first collection). A zero duration is valid. The duration describes the statistical interval, not scan, upload, or database execution time. Collector grouping and retries preserve both values; changing either while reusing a batch identity is rejected as conflicting content. Storage maps timestamp to whole-second `TIMESTAMP` and omits duration, batch IDs and source sequence.

Bearer authentication is required for either transport. Plain HTTP and TCP transmit the token and metrics without encryption. TLS is an optional deployment choice: put an HTTPS terminator in front of the collector or use a TCP TLS tunnel when encryption is needed. The collector has no built-in server TLS. HTTPS clients verify the certificate chain and hostname, including when a private CA is configured; HTTP redirect following is disabled.

When using a proxy, forward the Authorization header unchanged and align connection, body-size and timeout limits with the collector. Disable request-body buffering or bound its disk and memory use. A proxy on the same host can forward to a collector bound to loopback; a separate proxy can use the collector's private address. The supplied TCP TLS templates additionally authenticate client certificates and connect the remote sink to a local tunnel socket.

Counter messages carry interval increments, including zero for idle registered counters. Both Counters and Gauges are stored in `metrics_summary.counters` as `metricName`, `TIMESTAMP` and Int64 `val`, with supplied labels as flat columns. Use distinct Counter and Gauge names across producers because storage has no kind marker. Counter increments must fit nonnegative Int64; Gauge values are exact Int64, and fractional, nonfinite or out-of-range facade updates are rejected. Histogram summaries are stored in `distributions` with Float64 count, mean, min, max and p50/p90/p95/p99. Latency observations should be recorded as nanoseconds; unit metadata is not stored and the writer performs no unit conversion. Configure a different database with `[clickhouse] database` if needed.

Retries retain the same protocol batch ID and content, but the ClickHouse tables do not store that identity. The collector's bounded live dedup cache suppresses duplicate submissions while an entry remains. A database retry after an unknown commit, or replay after cache eviction/restart, can insert repeated rows that remain visible and affect aggregation. There are no deduplicating views or `FINAL` guarantees. Counter rates can only be estimated from stored sums over an explicitly chosen time bucket; the per-collection duration is unavailable. Gauge timestamps have second precision, so tied observations cannot identify an exact latest value.

The service assigns its database/table configuration; senders cannot select tables. Application, model version, source attributes, unit, numeric metric IDs, source-session UUID, sequence and duration remain ingestion metadata and are not stored in the ClickHouse tables. `allowed_application` binds the listener's shared token to one application; use separate service instances/tokens for separate trust domains. This is a single-token service, not a multi-tenant authorization server. To rotate the token, update the active credential source and restart gracefully.

The receiver reserves capacity for the entire batch before ACK and retains that reservation while writing/retrying. Queued plus in-flight data are capped by `max_pending_batches/max_pending_bytes`; request and connection limits bound receive/ACK states separately. A batch larger than a group is rejected before admission. Configure sender limits so ordinary batches fit all three budgets. MessagePack decoding bounds bytes, structure, rows, labels and strings before allocating the owned payload, then validates the retained model. Malformed layouts, field types, duplicate keys, unsupported versions and trailing data reject the whole message. Budget process memory for `max_requests × max_encoded_bytes` and temporary decoded structures in addition to pending bytes and the bounded dedup cache. Each writer also needs up to the `group_max_encoded_bytes` storage encoding budget (plus allocator capacity); the flat label columns repeat on every stored row. Exact JSON byte counting before admission and grouping prevents accepting a batch that cannot fit the configured storage encoding limit.

Label keys are an end-to-end application/storage convention, with no allowlist or `extra_labels` setting. `host` defaults from `Source.hostname`, and `instance` from `Source.instance`; explicit row labels override either. All other labels are preserved as supplied. Size, count and content validation still apply. Provision compatible string columns in the tables that receive each label and update dashboard grouping to include those dimensions. The CLI passes its resource validation limits to storage and the library rejects mismatched limits. Storage field collisions fail local encoding preflight; actual column existence and types are checked by the writer, so an Enqueued ACK does not promise that an application's column exists. Omitted columns, including distribution `method` and counter `type` unless supplied explicitly, use database defaults.

### ClickHouse async inserts

By default the collector waits for ClickHouse to confirm each INSERT. To
return from the database write when ClickHouse accepts the data into its
async buffer, build from this checkout and set both keys in the existing
`[clickhouse]` section.

```toml
[clickhouse]
async_insert = true
wait_for_async_insert = false
```

`wait_for_async_insert` is a TOML boolean and defaults to `true`.
Synchronous inserts always wait. With asynchronous inserts and waiting disabled,
the writer checks the HTTP response and reports immediate errors. **Later
flush failures and data loss are invisible to the collector.** Shutdown drains
the collector queue only. It does not force a ClickHouse flush.

Use `AckPolicy::Enqueued` on all clients before switching. This ACK still
means the collector has admitted the batch to memory. The collector requires
`allow_enqueued = true` and rejects `ClickHouseConfirmed` requests before
admission, even if `allow_confirmed = true`. A successful submission to
ClickHouse increments `clickhouse_enqueued_batches` and leaves
`clickhouse_confirmed_batches`, `inserted_groups`, `inserted_rows` and
`last_confirmed_unix_ms` unchanged.

### ClickHouse async insert timeouts

Build from this checkout before adding the timeout keys. The following example
sets an 80 ms buffer timeout and allows ClickHouse up to two seconds to confirm
each asynchronous INSERT.

```toml
[clickhouse]
async_insert = true
async_insert_busy_timeout_ms = 80
wait_for_async_insert_timeout = 2
```

Both timeouts are optional positive integers. Omit either to inherit the
server setting. The collector sends them only on asynchronous INSERTs.

- `async_insert_busy_timeout_ms` controls server-side buffering in **milliseconds**.
  [Adaptive flushing](https://clickhouse.com/blog/clickhouse-release-24-02)
  can flush sooner. [ClickHouse 22.8.4.7](https://github.com/ClickHouse/ClickHouse/blob/v22.8.4.7-lts/programs/server/Server.cpp#L1292)
  reads this timeout when the server initializes the queue. Set it in the
  server's default profile on that version. Per-request overrides have no effect.
- `wait_for_async_insert_timeout` limits the server's confirmation wait in
  **seconds**. The collector omits it when `wait_for_async_insert = false`.
  A timeout can be followed by a successful flush. Retrying
  the batch can then duplicate rows.

The collector groups batches locally for up to `[collector].group_max_delay_ms`
before they become eligible for writing. The separate `[collector].db_write_timeout_ms`
budget covers a business write attempt, including both sequential table INSERTs.
Allow time for both flushes and the HTTP round trips. Self-metrics have their
own one-second budget for both tables.

### Size the collector

Build from this checkout to configure `network_threads`. The rc.2 binary
rejects that key. Set both worker counts at the top level of the TOML, before
any section headers. Each accepts 1–64. The defaults follow the available CPU
count, capped at 16 network threads and 8 writers. If CPU availability is
unknown, both default to 2. The startup log shows both effective values.

- `network_threads` controls the Tokio workers that serve HTTP and TCP,
  decode requests and validate batches. Embedded applications provide their
  own runtime.
- `write_concurrency` controls dedicated writer threads, each with a separate
  ClickHouse client. A group can contain up to 256 batches, 100,000 rows,
  32 MiB of model data and 64 MiB of JSON. After 100 ms the oldest queued
  batch is eligible for the next available writer even if the group is small.

Allow room for idle connections, reconnects and probes within the 8,192
connection limit. By default up to 256 requests can be in progress at once.
Clients waiting for ClickHouse confirmation hold a request slot until the ACK
or timeout. Test synchronized reporting bursts with the intended ACK policy.
By default, the collector allows up to 8,192 pending batches and 2 GiB of
retained data, including in-flight writes. Memory is allocated on demand.
Watch `rejected_requests`, `pending_bytes` and `oldest_pending_age_ms` in
`/diagnostics` before increasing concurrency.

Set confirmation timeouts above the grouping delay and expected database and
retry latency. A timeout leaves the outcome unknown and never cancels accepted
work. The collector has no write-ahead log. Crashes can lose batches
acknowledged as Enqueued and storage retries can insert duplicates.

TCP v1 starts with `MXS1`, a big-endian u16 bearer-token byte length and token bytes (maximum 4096). The server responds `MXS1` or rejects. Each subsequent request and ACK is a big-endian u32 length followed by the same MessagePack payload as HTTP. Frames are bounded before allocation; requests are sequential per connection. Partial frames, deadlines, and EOF discard the connection. Reconnects resend the identical batch ID.

`metrics-summary-collector.service` uses a dynamic unprivileged user and a read-only filesystem. Install the executable under `/usr/local/bin` and the TOML under `/etc/metrics-summary`. The dynamic user must be able to read the TOML. For this setup, prefer the optional root-owned `/etc/metrics-summary/collector.env` (mode 0600) for credentials. Adjust `TimeoutStopSec` if you change the collector shutdown budget. The template sets `LimitNOFILE=65536`. Check the open-file limit on existing installations before increasing `max_connections`.

## TLS and container deployment

The optional [HAProxy server template](haproxy-server.cfg) terminates HTTPS
on 9443 and mutually authenticated TCP TLS on 9444. Both backends forward
plaintext to `listen = "127.0.0.1:9091"` in the same network namespace.
Keep bearer authentication enabled through both frontends.

- HTTP clients use `https://collector.example.internal:9443/v1/batches`.
  For a private CA, set `RemoteConfig.tls_ca_pem` or the remote example's
  `METRICS_COLLECTOR_CA_FILE`. Certificate and hostname verification remain
  enabled. The client ignores environment HTTP proxy settings.
- The [TCP client template](haproxy-tcp-client.cfg) provides a local tunnel on
  `127.0.0.1:19092` on the sending host. It verifies the collector certificate
  chain and hostname and presents a client certificate.

Replace the example DNS names and certificate paths, provision private keys
with mode 0600, and run `haproxy -c -f <config>` before reload. Set proxy
timeouts above the client and collector confirmation budgets.

Readiness returns 503 during shutdown or when the pending batch/byte budget is exhausted; it indicates capacity to accept work, not database durability. Liveness only confirms that the process serves requests. Diagnostics and ingestion require the bearer token; probe liveness without placing secrets in URLs. Keep environment files and proxy keys out of source control, readable only by the service manager or relevant service identity. The proxy must not log Authorization headers.

For direct container access, bind the collector to `0.0.0.0:9091` and publish both protocols with a single Docker port mapping `-p 9091:9091`. Supply the TOML and bearer token to the container. With an optional TLS proxy, either share a network namespace and use loopback backends (for example Kubernetes sidecars or Docker `--network container:<collector>`), or place the containers on a shared network and point the proxy at the collector's container address. In the latter layout, bind the collector to `0.0.0.0` or its container interface. A listener bound to container loopback is reachable only within that network namespace; port publishing does not change that. Publish the proxy's TLS ports when TLS is the chosen client entry point.

`/diagnostics` retains `last_write_error` (wall-clock milliseconds, retry class, commit uncertainty, and a controlled reason limited to 1024 UTF-8 bytes) across later recovery. `last_confirmed_unix_ms` tracks the most recent successful group. These fields help distinguish schema, authentication, timeout, and capacity problems after Enqueued ACKs. Built-in ClickHouse errors never include database response bodies or credential-bearing URLs; the collector additionally redacts its ingestion bearer token. Custom injected writers must return credential-free errors and honor the supplied deadline. Failure diagnostics use independent state, without calling a Recorder or emitting per-request logs.

The proxy templates were checked with HAProxy 2.8.28. Reproduce the isolated check with `python3 deploy/collector/test-tls.py /absolute/path/to/haproxy`. It creates temporary certificates and loopback listeners, checks both configurations with `haproxy -c`, and verifies HTTPS certificate trust, unchanged Bearer and `application/msgpack` forwarding, oversize request rejection, opaque TCP bytes through mutual TLS, and rejection without a client certificate. Both proxy backends forward to one echo server. Rust integration tests cover MessagePack ingestion and ACKs. It does not install certificates or change host services.

For a private ClickHouse HTTPS certificate authority, set `[clickhouse] ca_file` to a PEM bundle and use an `https://` endpoint. The collector validates the bounded bundle before startup, and the writer keeps certificate and hostname verification enabled.

## Collector self-monitoring

Default builds include the `self-metrics` Cargo feature.
To opt in, set `enabled = true` under `[self_metrics]` in [collector.toml](collector.toml)
and restart the service. Omitting the section disables export.
The default `interval_ms` is 1000 (range 1000–86400000). Sampling targets
multiples of this interval since the Unix epoch, just like the recorder.
Each window writes even when the collector is idle. The minimum interval matches the one-second
precision of the existing ClickHouse tables.
The only labels are `host` and `instance`. Set a distinct `instance` for each collector on the
same host (default `"collector"`). Reserve the `collector.` prefix for these metrics.

A dedicated recorder and ClickHouse sink use the same connection settings,
tables and [async insert settings](#clickhouse-async-inserts) as business writes.
When waiting for confirmation, allow for server-side buffering of both tables
within the one-second export budget.
Samples bypass ingestion, deduplication, grouping and ACKs. Export is best
effort. Shutdown waits up to one second for the final export within the existing
`shutdown_timeout_ms` budget. A database outage can leave gaps in these metrics.
The authenticated HTTP `/diagnostics` endpoint remains available independently.

All names below use the `collector.` prefix. Counters store per-window increments
and gauges store snapshots in `counters`. Histograms go to `distributions`.

| Kind | Names | Measurement |
| --- | --- | --- |
| Counter | `requests` | Admission decisions, equal to `accepted_batches + duplicate_requests + rejected_requests`. Includes direct library submissions. |
| Counter | `rejected_requests` | Admission and decode failures, HTTP ingestion rejections including authentication and body errors, and TCP failures after reading a frame length. Excludes handshakes, probes and failures after admission. |
| Counter | `received_bytes` | Complete HTTP ingestion bodies and TCP payloads passed to the decoder, including decode failures. Excludes headers, framing and incomplete reads. |
| Counter | `retries` | Additional writer calls after the initial attempt. A backoff that expires without a new attempt adds zero. |
| Counter | `accepted_batches`, `clickhouse_enqueued_batches`, `clickhouse_confirmed_batches`, `dropped_after_acceptance`, `duplicate_requests`, `inserted_groups`, `inserted_rows` | Changes in the corresponding cumulative diagnostics. |
| Gauge | `pending_batches`, `pending_bytes`, `retrying_batches`, `retrying_bytes`, `oldest_pending_age_ms`, `dedup_entries`, `closing` | Current backlog, retry and deduplication state. `closing` is 1 during shutdown and 0 otherwise. |
| Gauge | `pending_batches_usage_bps`, `pending_bytes_usage_bps` | Share of each pending limit used, in basis points. Divide by 100 for percent. |
| Gauge | `last_confirmed_unix_ms`, `last_write_error_unix_ms` | Time of the latest confirmed group or write error. Zero until the first event. |
| Histogram | `request_duration_ns` | From payload receipt through decoding and ACK generation, including confirmation waits. Excludes network reads and ACK transmission. |
| Histogram | `write_duration_ns` | Time per nonempty group write attempt, including each retry. Zero-row groups complete locally and contribute no write latency. |
| Histogram | `group_batches`, `group_rows`, `group_wait_ns` | Batch count, row count and wait from the oldest batch's admission to dequeue, including queue backlog. Recorded once per group. |

### ClickHouse queries for Grafana

These examples cover the last 15 complete minutes in the default database. Estimate
requests per second and rejection rate from the increments in each minute. Use a wider bucket
if your export interval exceeds one minute.

```sql
WITH toStartOfMinute(now()) AS cutoff
SELECT toStartOfMinute(TIMESTAMP) AS time, host, instance,
       sumIf(val, metricName = 'collector.requests') / 60 AS qps,
       sumIf(val, metricName = 'collector.rejected_requests')
          / nullIf(sumIf(val, metricName = 'collector.requests'), 0) AS rejection_rate
FROM metrics_summary.counters
WHERE metricName IN ('collector.requests', 'collector.rejected_requests')
  AND TIMESTAMP >= cutoff - INTERVAL 15 MINUTE AND TIMESTAMP < cutoff
GROUP BY time, host, instance
ORDER BY time
```

A final flush can share a timestamp with a periodic sample. For `closing`,
give a shutdown observation priority within the latest second. This identifies
a shutdown even if another process starts in that second with the same identity.
For other gauges the table cannot recover the order of tied samples. Choose a
per-second aggregate such as `max(val)` for peak queue pressure.

```sql
SELECT host, instance, max(TIMESTAMP) AS last_seen,
       argMax(val, tuple(TIMESTAMP, val)) AS closing
FROM metrics_summary.counters
WHERE metricName = 'collector.closing'
  AND TIMESTAMP >= now() - INTERVAL 15 MINUTE
GROUP BY host, instance
```

For request latency, weight each mean by sample count. The second value is the
highest window p99 in that minute. Averaging p99 values cannot recover a global p99.

```sql
WITH toStartOfMinute(now()) AS cutoff
SELECT toStartOfMinute(TIMESTAMP) AS time, host, instance,
       sum(mean * count) / sum(count) / 1e6 AS mean_ms,
       max(p99) / 1e6 AS worst_window_p99_ms
FROM metrics_summary.distributions
WHERE metricName = 'collector.request_duration_ns'
  AND TIMESTAMP >= cutoff - INTERVAL 15 MINUTE AND TIMESTAMP < cutoff
GROUP BY time, host, instance
ORDER BY time
```
