//! Bounded ClickHouse HTTP storage for metric collection windows.
//!
//! Use [`ClickHouseSink`] with the recorder's `Builder`, or use
//! [`ClickHouseBatchWriter`] to insert a group of immutable [`Batch`] values.
//! The transport uses HTTP (normally port **8123**) or HTTPS; native protocol
//! port 9000 is not an HTTP endpoint.
//!
//! # Quick start
//!
//! Add `metrics-exporter-summary` and `metrics-summary-sink-clickhouse` to your
//! dependencies. Provision both tables using the repository's
//! [table DDL](https://github.com/SF-Zhou/metrics-exporter-summary/blob/main/deploy/clickhouse/schema.sql),
//! adjusting its database name to match your configuration. The writer reads
//! `system.columns` to check required column types before the first nonempty
//! write; it never creates or alters tables. The database user needs INSERT
//! access and permission to inspect the required metadata.
//!
//! ```no_run
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! use metrics_summary_sink_clickhouse::{ClickHouseConfig, ClickHouseSink};
//!
//! let sink = ClickHouseSink::new(ClickHouseConfig {
//!     endpoint: "http://127.0.0.1:8123".into(),
//!     database: "metrics_summary".into(), // Must match your provisioned tables.
//!     username: std::env::var("METRICS_CLICKHOUSE_USER").ok(),
//!     password: std::env::var("METRICS_CLICKHOUSE_PASSWORD").ok(),
//!     ..ClickHouseConfig::default()
//! })?;
//! # let _ = sink;
//! # Ok(())
//! # }
//! ```
//!
//! Pass the sink to `metrics_exporter_summary::Builder::for_service(application, instance)?.build(sink)`.
//! The recorder discovers the OS hostname and collects every second by default.
//! `with_local_recorder` scopes instrumentation to the calling thread. A server
//! can instead install the recorder globally with `recorder.install()?` before
//! starting its workers. Retain the control handle and inspect its shutdown
//! report to observe delivery failures. See the
//! [complete direct example](https://github.com/SF-Zhou/metrics-exporter-summary/blob/main/crates/metrics-exporter-summary/examples/direct.rs)
//! for environment-based endpoint and private-CA configuration.
//!
//! # Stored values and labels
//!
//! Counter deltas and signed integer gauge snapshots share the `counters` table
//! with `val Int64`. Counter deltas must fit `i64`; the recorder rejects fractional
//! and out-of-range gauge updates. Gauges keep their current value across
//! collections. Counter increments and histogram samples are drained per window.
//! Metric names must distinguish counters from gauges because no instrument-kind
//! field is written.
//!
//! Histogram windows use `distributions`, with `count`, `mean`, `min`, `max`,
//! `p50`, `p90`, `p95`, and `p99` as `Float64`. Counts must be in `1..=2^53`.
//! Record latency in **nanoseconds**, as in the example; this sink performs no
//! unit conversion. Quantiles from different windows cannot be merged into an
//! overall percentile.
//!
//! Both tables store the metric name in `metricName` and the collection-end time
//! in `TIMESTAMP DateTime`. Subsecond fractions are truncated; the seconds must
//! fit `u32`. Source metadata, batch duration and identity, row unit, and internal
//! metric ID are not automatically added as stored columns.
//!
//! Labels are an end-to-end contract between instrumentation and the deployed
//! tables. Every supplied label is preserved as a flat column; there is no label
//! whitelist. Missing `host` and `instance` use the source hostname and instance,
//! and explicit instrument labels override either default. The effective host
//! must be nonempty. Other absent labels are omitted and use database defaults.
//!
//! Each label needs a `String` or `LowCardinality(String)` column on the table
//! receiving that row. Labels cannot overwrite that table's timestamp, metric
//! name, or numeric value columns. Column types are checked before either INSERT;
//! a label absent from the metadata cache triggers a fresh schema read. No label
//! configuration is needed when adding a column. Additional deployed columns are
//! allowed; table engines, sort keys, and TTL are left to the operator. See the
//! [deployment guide](https://github.com/SF-Zhou/metrics-exporter-summary/blob/main/deploy/clickhouse/README.md)
//! for the complete schema and label contract.
//!
//! # Completion, retries, and thread ownership
//!
//! Each call performs one attempt and waits for ClickHouse to confirm storage by
//! default. With `async_insert = true` and `wait_for_async_insert = false`, success
//! means ClickHouse accepted the data into its async buffer. The caller still
//! receives immediate HTTP errors. Subsequent flush failures or a server crash
//! can lose data without reporting an error to the caller.
//!
//! There is no database retry identity or deduplication guarantee. One table
//! may commit before the other fails. Lost replies or partial writes can return
//! [`CommitOutcome::Unknown`]. Retrying the original immutable batches can insert
//! duplicates. The caller owns retry policy. When using [`ClickHouseSink`], the
//! recorder supplies its own bounded retry policy.
//!
//! Constructors perform local validation without initializing the HTTP runtime.
//! After the first schema check or nonempty write initializes the blocking HTTP
//! client, perform I/O and drop the writer on a blocking worker thread, outside
//! an async runtime's task context. Passing a newly constructed sink to the
//! recorder's `Builder` handles this ownership through its dedicated writer
//! thread. For manual async integration, keep the writer and its destruction
//! inside a dedicated thread or a blocking task.

#![warn(missing_docs)]

use metrics_summary_core::{
    Batch, BatchId, BuiltSink, CommitOutcome, CompletionBoundary, ErrorKind, MetricValue, Row,
    Sink, SinkFactory, ValidationLimits, WriteError,
};
use reqwest::blocking::Client;
use serde::{ser::SerializeMap, Deserialize, Serialize, Serializer};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use url::Url;
use uuid::Uuid;

/// The server release used by the real integration suite and deployment example.
pub const TESTED_SERVER_VERSION: &str = "26.8.6.5";
const MAX_RESPONSE_BYTES: usize = 64 * 1024;

/// Distinct table identifiers within [`ClickHouseConfig::database`].
///
/// Each name must start with an ASCII letter or underscore, contain only ASCII
/// letters, digits, or underscores, and be at most 128 bytes long.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TableNames {
    /// Table for counter deltas and gauge snapshots. Defaults to `"counters"`.
    pub counters: String,
    /// Table for histogram summaries. Defaults to `"distributions"`.
    pub distributions: String,
}

impl Default for TableNames {
    fn default() -> Self {
        Self {
            counters: "counters".into(),
            distributions: "distributions".into(),
        }
    }
}

/// Endpoint, credentials, schema contract, and resource bounds for HTTP insertion.
///
/// Source batches and encoded JSON have separate budgets. These are logical
/// payload limits, not an exact process-memory bound: encoding vector capacity
/// and temporary label maps require additional memory. All group and encoding
/// limits must be positive. HTTPS uses the standard trusted roots supplied by
/// rustls; redirects are disabled. Debug output redacts credentials and endpoint.
///
/// Serde uses the same defaults as [`Self::default`] and accepts durations
/// such as `"250ms"` and `"5s"`. Serialized output includes credentials.
/// The exporter uses [`SinkFactory`] to bind the recorder's validation limits
/// and write a single batch per group. Group limits, validation limits and
/// in-memory CA bytes are programmatic settings excluded from Serde.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClickHouseConfig {
    /// Absolute HTTP(S) URL, defaulting to `"http://127.0.0.1:8123"`.
    /// URL credentials, query parameters, and fragments are forbidden.
    pub endpoint: String,
    /// Provisioned database name. Defaults to the database in the supplied
    /// [table DDL](https://github.com/SF-Zhou/metrics-exporter-summary/blob/main/deploy/clickhouse/schema.sql).
    /// The same identifier rules as [`TableNames`] apply.
    pub database: String,
    /// HTTP Basic authentication username. Defaults to `None` (no auth header).
    /// If provided, it must be nonempty and contain no colon, CR, or LF.
    pub username: Option<String>,
    /// HTTP Basic authentication password. Defaults to `None`.
    /// Requires a username and must not contain CR or LF.
    pub password: Option<String>,
    /// Additional PEM roots for HTTPS, loaded during validation or construction.
    /// Relative paths use the working directory. Cannot be combined with
    /// [`Self::tls_ca_pem`]. See [`read_ca_bundle`] for size and certificate limits.
    pub ca_file: Option<PathBuf>,
    /// Additional PEM roots for private PKI, at most 1 MiB and 32 certificates.
    /// Defaults to `None`; a supplied bundle must be nonempty. Server name and
    /// certificate verification always remain enabled. See [`read_ca_bundle`].
    #[serde(skip)]
    pub tls_ca_pem: Option<Vec<u8>>,
    /// Destination tables. Defaults to [`TableNames::default`].
    pub tables: TableNames,
    /// Connection timeout, defaulting to 2 seconds. Must be in `(0, 1 hour]`.
    #[serde(with = "humantime_serde")]
    pub connect_timeout: Duration,
    /// Per-request timeout, defaulting to 10 seconds. Must be in `(0, 1 hour]`.
    /// Each request also uses the remaining caller-supplied operation deadline,
    /// taking whichever timeout is shorter.
    #[serde(with = "humantime_serde")]
    pub request_timeout: Duration,
    /// Enables server-side asynchronous insertion. Defaults to `false`.
    pub async_insert: bool,
    /// Wait for ClickHouse to flush asynchronous inserts. Defaults to `true`.
    /// Set to `false` to return after buffer acceptance. Ignored for synchronous inserts.
    pub wait_for_async_insert: bool,
    /// ClickHouse async buffer flush timeout in milliseconds. With adaptive
    /// flushing this is the upper bound. Omit to keep the server setting.
    pub async_insert_busy_timeout_ms: Option<u32>,
    /// Seconds ClickHouse waits for each async INSERT to flush. Omit to keep
    /// the server setting. Sent only when waiting for an async flush. This
    /// does not extend the caller's write deadline.
    pub wait_for_async_insert_timeout: Option<u32>,
    /// Maximum batches in one write group. Defaults to 256.
    #[serde(skip)]
    pub max_group_batches: usize,
    /// Maximum sum of [`Batch::estimated_bytes`] in one group, in bytes.
    /// Defaults to 32 MiB; HTTP encoding is charged separately.
    #[serde(skip)]
    pub max_group_bytes: usize,
    /// Maximum total rows across all batches in a group. Defaults to 100,000.
    #[serde(skip)]
    pub max_group_rows: usize,
    /// Maximum total JSONEachRow bytes across both INSERT bodies, including
    /// newlines. Defaults to 64 MiB; vector allocation may reserve extra capacity.
    pub max_encoded_bytes: usize,
    /// Per-batch model and label size bounds.
    /// Defaults to [`ValidationLimits::default`]. Provision matching string
    /// columns for every label used by rows sent to each table.
    #[serde(skip)]
    pub validation_limits: ValidationLimits,
}

impl Default for ClickHouseConfig {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:8123".into(),
            database: "metrics_summary".into(),
            username: None,
            password: None,
            ca_file: None,
            tls_ca_pem: None,
            tables: TableNames::default(),
            connect_timeout: Duration::from_secs(2),
            request_timeout: Duration::from_secs(10),
            async_insert: false,
            wait_for_async_insert: true,
            async_insert_busy_timeout_ms: None,
            wait_for_async_insert_timeout: None,
            max_group_batches: 256,
            max_group_bytes: 32 * 1024 * 1024,
            max_group_rows: 100_000,
            max_encoded_bytes: 64 * 1024 * 1024,
            validation_limits: ValidationLimits::default(),
        }
    }
}

impl fmt::Debug for ClickHouseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickHouseConfig")
            .field("endpoint", &"[configured]")
            .field("database", &self.database)
            .field("credentials", &"[redacted]")
            .field(
                "custom_tls_roots",
                &(self.ca_file.is_some() || self.tls_ca_pem.is_some()),
            )
            .field("tables", &self.tables)
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("async_insert", &self.async_insert)
            .field("wait_for_async_insert", &self.wait_for_async_insert)
            .field(
                "async_insert_busy_timeout_ms",
                &self.async_insert_busy_timeout_ms,
            )
            .field(
                "wait_for_async_insert_timeout",
                &self.wait_for_async_insert_timeout,
            )
            .field("max_group_batches", &self.max_group_batches)
            .field("max_group_bytes", &self.max_group_bytes)
            .field("max_group_rows", &self.max_group_rows)
            .field("max_encoded_bytes", &self.max_encoded_bytes)
            .field("validation_limits", &self.validation_limits)
            .finish()
    }
}

/// Invalid local endpoint, credentials, schema names, TLS roots, or limits.
#[derive(Debug, thiserror::Error)]
#[error("invalid ClickHouse configuration: {0}")]
pub struct ConfigError(
    /// Configuration failure description, without credential values.
    pub &'static str,
);

impl ClickHouseConfig {
    /// Whether a successful write waits for ClickHouse to confirm storage.
    pub fn confirms_storage(&self) -> bool {
        !self.async_insert || self.wait_for_async_insert
    }

    /// Checks local configuration without connecting to ClickHouse.
    ///
    /// This validates the endpoint, identifiers, credentials, CA bundle, positive
    /// bounds, and timeouts. It does not check server reachability or deployed
    /// columns; use [`ClickHouseBatchWriter::verify_schema`] for that check.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validated_connection().map(|_| ())
    }

    fn validated_connection(&self) -> Result<(Url, Vec<reqwest::Certificate>), ConfigError> {
        self.validation_limits
            .validate()
            .map_err(|_| ConfigError("invalid validation limits"))?;
        let endpoint = Url::parse(&self.endpoint)
            .map_err(|_| ConfigError("endpoint must be an absolute HTTP(S) URL"))?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(ConfigError(
                "endpoint must use HTTP(S), without URL credentials, query or fragment",
            ));
        }
        for name in [
            &self.database,
            &self.tables.counters,
            &self.tables.distributions,
        ] {
            if !valid_identifier(name) {
                return Err(ConfigError(
                    "database and table names must be SQL identifiers of at most 128 ASCII bytes",
                ));
            }
        }
        if self.tables.counters == self.tables.distributions {
            return Err(ConfigError("instrument tables must be distinct"));
        }
        if self.password.is_some() && self.username.is_none() {
            return Err(ConfigError("password requires username"));
        }
        if self
            .username
            .as_ref()
            .is_some_and(|s| s.is_empty() || s.contains(':') || s.contains(['\r', '\n']))
            || self
                .password
                .as_ref()
                .is_some_and(|s| s.contains(['\r', '\n']))
        {
            return Err(ConfigError("invalid HTTP credentials"));
        }
        if self.connect_timeout.is_zero()
            || self.request_timeout.is_zero()
            || self.connect_timeout > Duration::from_secs(3600)
            || self.request_timeout > Duration::from_secs(3600)
        {
            return Err(ConfigError(
                "timeouts must be positive and at most one hour",
            ));
        }
        if self.async_insert_busy_timeout_ms == Some(0) {
            return Err(ConfigError("async_insert_busy_timeout_ms must be positive"));
        }
        if self.wait_for_async_insert_timeout == Some(0) {
            return Err(ConfigError(
                "wait_for_async_insert_timeout must be positive (seconds)",
            ));
        }
        if self.max_group_batches == 0
            || self.max_group_bytes == 0
            || self.max_group_rows == 0
            || self.max_encoded_bytes == 0
        {
            return Err(ConfigError("group and encoding limits must be positive"));
        }
        let roots = match (&self.ca_file, &self.tls_ca_pem) {
            (Some(_), Some(_)) => return Err(ConfigError("set only one of ca_file or tls_ca_pem")),
            (Some(_), None) if endpoint.scheme() != "https" => {
                return Err(ConfigError("ca_file requires HTTPS"));
            }
            (Some(path), None) => {
                let pem = read_ca_file(path).map_err(|_| ConfigError("cannot read ca_file"))?;
                parse_ca_bundle(&pem)?
            }
            (None, Some(pem)) => parse_ca_bundle(pem)?,
            (None, None) => Vec::new(),
        };
        Ok((endpoint, roots))
    }
}

impl SinkFactory for ClickHouseConfig {
    type Handle = ();
    type Error = ConfigError;

    fn build(
        mut self,
        validation: &ValidationLimits,
    ) -> Result<BuiltSink<Self::Handle>, Self::Error> {
        // The direct sink writes a single recorder batch per group.
        self.max_group_batches = 1;
        self.max_group_rows = validation.max_rows;
        self.max_group_bytes = validation.max_batch_bytes;
        self.validation_limits = validation.clone();
        Ok((Box::new(ClickHouseSink::new(self)?), ()))
    }
}

fn parse_ca_bundle(pem: &[u8]) -> Result<Vec<reqwest::Certificate>, ConfigError> {
    if pem.is_empty() || pem.len() > 1024 * 1024 {
        return Err(ConfigError(
            "TLS CA PEM bundle must contain between 1 byte and 1 MiB",
        ));
    }
    let certificates = reqwest::Certificate::from_pem_bundle(pem)
        .map_err(|_| ConfigError("invalid TLS CA PEM bundle"))?;
    if certificates.is_empty() || certificates.len() > 32 {
        return Err(ConfigError(
            "TLS CA bundle must contain between 1 and 32 certificates",
        ));
    }
    Ok(certificates)
}

/// Reads and validates a private-PKI CA bundle without unbounded file allocation.
///
/// Reads at most 1 MiB plus one byte to detect oversized input. Returns a PEM
/// bundle containing 1 to 32 certificates, suitable for
/// [`ClickHouseConfig::tls_ca_pem`]. File errors are returned unchanged; empty,
/// oversized, or invalid bundles return [`io::ErrorKind::InvalidData`].
pub fn read_ca_bundle(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    let pem = read_ca_file(path.as_ref())?;
    parse_ca_bundle(&pem).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(pem)
}

fn read_ca_file(path: &Path) -> io::Result<Vec<u8>> {
    let mut pem = Vec::new();
    std::fs::File::open(path)?
        .take(1024 * 1024 + 1)
        .read_to_end(&mut pem)?;
    Ok(pem)
}

fn valid_identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.as_bytes()
            .first()
            .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Synchronous, bounded writer for groups of immutable metric batches.
///
/// Both table bodies are validated and encoded before any INSERT. Each nonempty
/// table receives one HTTP INSERT per call; no internal retries or deduplication
/// occur. See the [crate documentation](crate) for partial-commit semantics and
/// blocking-thread ownership requirements.
pub struct ClickHouseBatchWriter {
    config: ClickHouseConfig,
    endpoint: Url,
    roots: Vec<reqwest::Certificate>,
    client: Option<Client>,
    schema_checked: bool,
    schema_columns: [BTreeMap<String, String>; 2],
}

impl fmt::Debug for ClickHouseBatchWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickHouseBatchWriter")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// Failure of a prepared group, with source identities only when label
/// validation isolated the failure before the first INSERT.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct GroupWriteError {
    /// Classification and commit outcome of the entire attempt.
    #[source]
    pub error: WriteError,
    /// Batches with missing or mistyped label columns. Empty for group-wide
    /// failures, timeouts, and all errors after an INSERT was attempted.
    pub incompatible_batches: BTreeSet<BatchId>,
}

impl From<WriteError> for GroupWriteError {
    fn from(error: WriteError) -> Self {
        Self {
            error,
            incompatible_batches: BTreeSet::new(),
        }
    }
}

impl ClickHouseBatchWriter {
    /// Validates configuration and creates an uninitialized writer.
    ///
    /// Performs no network I/O and does not create the blocking HTTP client.
    /// Construction is safe before moving the writer onto its owning worker.
    pub fn new(config: ClickHouseConfig) -> Result<Self, ConfigError> {
        let (endpoint, roots) = config.validated_connection()?;
        Ok(Self {
            config,
            endpoint,
            roots,
            client: None,
            schema_checked: false,
            schema_columns: Default::default(),
        })
    }

    /// Returns the immutable configuration used for all validation and requests.
    pub fn config(&self) -> &ClickHouseConfig {
        &self.config
    }

    /// Prevalidates and encodes the entire group before its first INSERT. A failed
    /// call may have committed either table. Stored rows have no retry identity;
    /// retrying an uncertain result can insert duplicates.
    ///
    /// Uses the supplied absolute monotonic deadline for encoding, schema checks,
    /// and HTTP requests. Empty groups or groups containing no rows need no I/O.
    /// Returns [`CommitOutcome::NotCommitted`] for local pre-insertion rejection;
    /// failures after a possible or confirmed partial commit carry
    /// [`CommitOutcome::Unknown`]. Identical repeated batches in the group are
    /// written repeatedly; conflicting content for the same batch ID is rejected.
    pub fn write_group(
        &mut self,
        batches: &[Arc<Batch>],
        deadline: Instant,
    ) -> Result<(), WriteError> {
        self.write_batches(batches.iter().map(|batch| (batch.as_ref(), None)), deadline)
            .map_err(|failure| failure.error)
    }

    /// Writes a group preflighted by [`PreparedBatch::new`]. Reuses cached
    /// JSONEachRow payloads when present. All group and schema checks from
    /// [`Self::write_group`] still apply, including any stricter model limits.
    pub fn write_prepared(
        &mut self,
        batches: &[PreparedBatch],
        deadline: Instant,
    ) -> Result<(), WriteError> {
        self.write_prepared_detailed(batches, deadline)
            .map_err(|failure| failure.error)
    }

    /// Like [`Self::write_prepared`], but identifies incompatible source batches
    /// when a label check fails. No rows are inserted in that case. A collector
    /// may submit the remaining batches together if no prior attempt could have
    /// committed any part of this group.
    pub fn write_prepared_detailed(
        &mut self,
        batches: &[PreparedBatch],
        deadline: Instant,
    ) -> Result<(), GroupWriteError> {
        self.write_batches(
            batches
                .iter()
                .map(|item| (item.batch.as_ref(), item.bodies.as_ref())),
            deadline,
        )
    }

    fn write_batches<'a>(
        &mut self,
        batches: impl ExactSizeIterator<Item = (&'a Batch, Option<&'a [Vec<u8>; 2]>)> + Clone,
        deadline: Instant,
    ) -> Result<(), GroupWriteError> {
        check_deadline(deadline, CommitOutcome::NotCommitted)?;
        if batches.len() > self.config.max_group_batches {
            return Err(invalid("too many batches in ClickHouse group").into());
        }
        let mut bytes = 0usize;
        let mut rows = 0usize;
        let mut identities = BTreeMap::new();
        for (batch, _) in batches.clone() {
            check_deadline(deadline, CommitOutcome::NotCommitted)?;
            if let Some(previous) = identities.insert(batch.id, batch) {
                if previous != batch {
                    return Err(invalid(
                        "conflicting content for the same ClickHouse source BatchId",
                    )
                    .into());
                }
            }
            batch
                .validate(&self.config.validation_limits)
                .map_err(|_| invalid("batch validation failed before ClickHouse insertion"))?;
            bytes = bytes
                .checked_add(batch.estimated_bytes())
                .ok_or_else(|| invalid("group byte count overflow"))?;
            rows = rows
                .checked_add(batch.rows.len())
                .ok_or_else(|| invalid("group row count overflow"))?;
            if bytes > self.config.max_group_bytes || rows > self.config.max_group_rows {
                return Err(invalid("ClickHouse group exceeds configured limits").into());
            }
            timestamp(batch.timestamp)?;
        }
        let mut output = JsonOutput::new(self.config.max_encoded_bytes, usize::MAX);
        let mut required_labels: [BTreeSet<&str>; 2] = std::array::from_fn(|_| BTreeSet::new());
        for (batch, cached) in batches.clone() {
            for row in &batch.rows {
                check_deadline(deadline, CommitOutcome::NotCommitted)?;
                // verify_schema checks both default columns on both tables.
                required_labels[table_index(row)].extend(
                    row.labels
                        .keys()
                        .map(String::as_str)
                        .filter(|&key| !matches!(key, "host" | "instance")),
                );
            }
            if let Some(bodies) = cached {
                for (index, body) in bodies.iter().enumerate() {
                    check_deadline(deadline, CommitOutcome::NotCommitted)?;
                    output.index = index;
                    output
                        .write_all(body)
                        .map_err(|_| invalid("ClickHouse encoded group exceeds limit"))?;
                }
            } else {
                output.encode(batch, Some(deadline))?;
            }
        }
        if rows == 0 {
            check_deadline(deadline, CommitOutcome::NotCommitted)?;
            return Ok(());
        }
        if !self.labels_compatible(&required_labels, deadline)? {
            // Only a failed label check needs a second pass. Use the same schema
            // snapshot for every source, even when multiple columns are absent.
            let mut incompatible_batches = BTreeSet::new();
            for (batch, _) in batches {
                for row in &batch.rows {
                    check_deadline(deadline, CommitOutcome::NotCommitted)?;
                    let columns = &self.schema_columns[table_index(row)];
                    if row.labels.keys().any(|key| !is_string_column(columns, key)) {
                        incompatible_batches.insert(batch.id);
                        break;
                    }
                }
            }
            return Err(GroupWriteError {
                error: invalid("ClickHouse label column is missing or has the wrong type"),
                incompatible_batches,
            });
        }
        let names = [
            &self.config.tables.counters,
            &self.config.tables.distributions,
        ];
        let mut any_accepted = false;
        for (name, body) in names.into_iter().zip(output.bodies.unwrap()) {
            if body.is_empty() {
                continue;
            }
            if let Err(mut error) = self.insert(name, body, deadline) {
                if any_accepted {
                    error.outcome = CommitOutcome::Unknown;
                }
                return Err(error.into());
            }
            any_accepted = true;
        }
        Ok(())
    }

    /// Checks the deployed schema before publishing anything. Automatically called
    /// before the first nonempty write and when a label is absent from cached
    /// metadata; call again after other intentional DDL changes.
    ///
    /// Reads `system.columns` for both configured tables, checking metric name,
    /// `host`/`instance` string types, `TIMESTAMP DateTime`, scalar `Int64`, and
    /// distribution `Float64` columns. Extra columns and operator-controlled table settings are
    /// allowed. This read-only operation uses the supplied absolute monotonic
    /// deadline; its failures always have [`CommitOutcome::NotCommitted`].
    pub fn verify_schema(&mut self, deadline: Instant) -> Result<(), WriteError> {
        self.schema_checked = false;
        check_deadline(deadline, CommitOutcome::NotCommitted)?;
        if self.client.is_none() {
            let builder = Client::builder()
                .tls_backend_rustls()
                .tls_certs_merge(self.roots.iter().cloned())
                .connect_timeout(self.config.connect_timeout)
                .timeout(self.config.request_timeout)
                .redirect(reqwest::redirect::Policy::none())
                .pool_max_idle_per_host(1);
            self.client = Some(
                builder
                    .build()
                    .map_err(|_| invalid("cannot initialize ClickHouse HTTP client"))?,
            );
            self.roots.clear();
        }
        let names = [
            &self.config.tables.counters,
            &self.config.tables.distributions,
        ];
        let query = format!("SELECT table, groupArray((name, type)) AS columns FROM system.columns WHERE database = '{}' AND table IN ('{}', '{}') GROUP BY table FORMAT JSONEachRow", self.config.database, names[0], names[1]);
        let body = self
            .execute(&query, Vec::new(), deadline, false)
            .map_err(|mut e| {
                e.outcome = CommitOutcome::NotCommitted;
                e
            })?;
        let mut metadata = BTreeMap::<String, BTreeMap<String, String>>::new();
        for line in body.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
            let table: SchemaTable = serde_json::from_slice(line)
                .map_err(|_| invalid("invalid ClickHouse metadata response"))?;
            let columns = metadata.entry(table.table).or_default();
            for (name, column_type) in table.columns {
                if columns.insert(name, column_type).is_some() {
                    return Err(invalid("duplicate ClickHouse metadata column"));
                }
            }
        }
        // Match table_index regardless of the order returned by system.columns.
        let schema_columns = names.map(|name| metadata.remove(name).unwrap_or_default());
        for (index, columns) in schema_columns.iter().enumerate() {
            let time_type = columns.get("TIMESTAMP").map(String::as_str);
            if !time_type.is_some_and(|t| {
                t == "DateTime" || (t.starts_with("DateTime('") && t.ends_with("')"))
            }) {
                return Err(invalid("ClickHouse TIMESTAMP column must be DateTime"));
            }
            for name in ["metricName", "host", "instance"] {
                if !is_string_column(columns, name) {
                    return Err(invalid(
                        "ClickHouse metricName or label column is missing or has the wrong type",
                    ));
                }
            }
            for &(name, column_type) in VALUE_COLUMNS[index] {
                if columns.get(name).map(String::as_str) != Some(column_type) {
                    return Err(invalid(
                        "ClickHouse value column is missing or has the wrong type",
                    ));
                }
            }
        }
        // Additional deployed columns, engines, sorting and partition keys belong
        // to the operator. They are deliberately not constrained or modified.
        self.schema_columns = schema_columns;
        self.schema_checked = true;
        Ok(())
    }

    fn labels_compatible(
        &mut self,
        required: &[BTreeSet<&str>; 2],
        deadline: Instant,
    ) -> Result<bool, WriteError> {
        let missing_cached_column = self
            .schema_columns
            .iter()
            .zip(required)
            .any(|(columns, labels)| labels.iter().any(|&label| !columns.contains_key(label)));
        if !self.schema_checked || missing_cached_column {
            self.verify_schema(deadline)?;
        }
        for (columns, labels) in self.schema_columns.iter().zip(required) {
            for &label in labels {
                check_deadline(deadline, CommitOutcome::NotCommitted)?;
                if !is_string_column(columns, label) {
                    return Ok(false);
                }
            }
        }
        check_deadline(deadline, CommitOutcome::NotCommitted)?;
        Ok(true)
    }

    fn insert(&self, table: &str, body: Vec<u8>, deadline: Instant) -> Result<(), WriteError> {
        let query = format!(
            "INSERT INTO `{}`.`{}` FORMAT JSONEachRow",
            self.config.database, table
        );
        self.execute(&query, body, deadline, true).map(|_| ())
    }

    fn execute(
        &self,
        query: &str,
        body: Vec<u8>,
        deadline: Instant,
        is_insert: bool,
    ) -> Result<Vec<u8>, WriteError> {
        let remaining =
            check_deadline(deadline, CommitOutcome::NotCommitted)?.min(self.config.request_timeout);
        let query_id = Uuid::new_v4().to_string();
        let wait_for_async_insert = !is_insert || self.config.confirms_storage();
        let mut request = self
            .client
            .as_ref()
            .expect("client initialized before insertion")
            .post(self.endpoint.clone())
            .query(&[
                ("query", query),
                ("query_id", query_id.as_str()),
                ("wait_end_of_query", "1"),
                ("send_progress_in_http_headers", "0"),
                (
                    "async_insert",
                    if self.config.async_insert { "1" } else { "0" },
                ),
                (
                    "wait_for_async_insert",
                    if wait_for_async_insert { "1" } else { "0" },
                ),
                ("input_format_skip_unknown_fields", "0"),
                ("input_format_defaults_for_omitted_fields", "1"),
                ("input_format_allow_errors_num", "0"),
                ("input_format_allow_errors_ratio", "0"),
                ("date_time_input_format", "basic"),
            ])
            .timeout(remaining)
            .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
            .body(body);
        if is_insert && self.config.async_insert {
            if let Some(ms) = self.config.async_insert_busy_timeout_ms {
                request = request.query(&[("async_insert_busy_timeout_ms", ms)]);
            }
            if let Some(seconds) = self
                .config
                .wait_for_async_insert_timeout
                .filter(|_| wait_for_async_insert)
            {
                request = request.query(&[("wait_for_async_insert_timeout", seconds)]);
            }
        }
        if let Some(username) = &self.config.username {
            request = request.basic_auth(username, self.config.password.as_ref());
        }
        let response = request.send().map_err(|e| {
            WriteError::new(
                if e.is_timeout() {
                    ErrorKind::Timeout
                } else {
                    ErrorKind::Retryable
                },
                if e.is_connect() {
                    CommitOutcome::NotCommitted
                } else {
                    CommitOutcome::Unknown
                },
                "ClickHouse HTTP transport failed",
            )
        })?;
        let status = response.status();
        let headers = response.headers();
        let valid_response = match headers.get("x-clickhouse-query-id") {
            Some(id) => id == query_id.as_str(),
            // ClickHouse 22.8 omits the query ID when it only queues an INSERT.
            // Never accept a bare HTTP 200 or an explicitly mismatched ID.
            None => {
                !wait_for_async_insert
                    && headers.contains_key("x-clickhouse-summary")
                    && headers.contains_key("x-clickhouse-server-display-name")
                    && !headers.contains_key("x-clickhouse-exception-code")
            }
        };
        let exception = headers
            .get("x-clickhouse-exception-code")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u32>().ok());
        let mut response_body = Vec::new();
        response
            .take(MAX_RESPONSE_BYTES as u64 + 1)
            .read_to_end(&mut response_body)
            .map_err(|error| {
                WriteError::new(
                    if error.kind() == io::ErrorKind::TimedOut
                        || error
                            .get_ref()
                            .and_then(|inner| inner.downcast_ref::<reqwest::Error>())
                            .is_some_and(reqwest::Error::is_timeout)
                    {
                        ErrorKind::Timeout
                    } else {
                        ErrorKind::Retryable
                    },
                    CommitOutcome::Unknown,
                    "ClickHouse response body was interrupted",
                )
            })?;
        if response_body.len() > MAX_RESPONSE_BYTES {
            return Err(WriteError::new(
                ErrorKind::Retryable,
                CommitOutcome::Unknown,
                "ClickHouse response exceeds bounded size",
            ));
        }
        if status == reqwest::StatusCode::OK
            && exception.is_none_or(|n| n == 0)
            && valid_response
            && (!is_insert || response_body.iter().all(u8::is_ascii_whitespace))
        {
            return Ok(response_body);
        }
        let exception = exception.or_else(|| parse_exception_code(&response_body));
        let (kind, outcome) = classify_failure(status.as_u16(), exception);
        // Never include server error bodies or request URLs: they may echo credentials or data.
        Err(WriteError::new(
            kind,
            outcome,
            format!(
                "ClickHouse insertion not confirmed (HTTP {}, exception {:?})",
                status.as_u16(),
                exception
            ),
        ))
    }
}

fn is_string_column(columns: &BTreeMap<String, String>, name: &str) -> bool {
    matches!(
        columns.get(name).map(String::as_str),
        Some("String" | "LowCardinality(String)")
    )
}

const VALUE_COLUMNS: [&[(&str, &str)]; 2] = [
    &[("val", "Int64")],
    &[
        ("count", "Float64"),
        ("mean", "Float64"),
        ("min", "Float64"),
        ("max", "Float64"),
        ("p50", "Float64"),
        ("p90", "Float64"),
        ("p95", "Float64"),
        ("p99", "Float64"),
    ],
];
#[derive(Deserialize)]
struct SchemaTable {
    table: String,
    columns: Vec<(String, String)>,
}

fn parse_exception_code(body: &[u8]) -> Option<u32> {
    let s = std::str::from_utf8(body).ok()?.trim_start();
    s.strip_prefix("Code: ")?.split('.').next()?.parse().ok()
}

fn classify_failure(status: u16, code: Option<u32>) -> (ErrorKind, CommitOutcome) {
    // Syntax, unknown objects/settings, type/column mismatch, and authorization
    // errors are permanent. Other database errors may have executed a prefix.
    if matches!(
        code,
        Some(16 | 20 | 27 | 32 | 36 | 41 | 47 | 53 | 60 | 62 | 70 | 81 | 117 | 194 | 497 | 516)
    ) || matches!(status, 400 | 401 | 403 | 404 | 405 | 413 | 415 | 422)
    {
        (ErrorKind::Permanent, CommitOutcome::Unknown)
    } else if status == 408 || status == 504 || code == Some(159) {
        (ErrorKind::Timeout, CommitOutcome::Unknown)
    } else if (300..400).contains(&status) {
        (ErrorKind::Permanent, CommitOutcome::Unknown)
    } else {
        (ErrorKind::Retryable, CommitOutcome::Unknown)
    }
}

fn invalid(message: &'static str) -> WriteError {
    WriteError::new(ErrorKind::Permanent, CommitOutcome::NotCommitted, message)
}

/// A locally validated immutable batch with the exact size of both JSONEachRow
/// payloads. Collectors can bound group sizes before acknowledging admission,
/// then reuse the bytes on every [`ClickHouseBatchWriter::write_prepared`] attempt.
pub struct PreparedBatch {
    batch: Arc<Batch>,
    bodies: Option<[Vec<u8>; 2]>,
    encoded_bytes: usize,
}

impl PreparedBatch {
    /// Validate the batch and encode up to `max_encoded_bytes` before `deadline`.
    /// The optional cache is capped at the model's retained size. If escaping or
    /// label expansion exceeds that budget, count the rest without retaining it.
    /// This preflight performs no I/O. The writer checks the deployed schema.
    pub fn new(
        batch: Arc<Batch>,
        limits: &ValidationLimits,
        max_encoded_bytes: usize,
        deadline: Instant,
    ) -> Result<Self, WriteError> {
        check_deadline(deadline, CommitOutcome::NotCommitted)?;
        batch
            .validate(limits)
            .map_err(|_| invalid("batch validation failed before ClickHouse insertion"))?;
        let mut output = JsonOutput::new(max_encoded_bytes, batch.estimated_bytes());
        output.encode(&batch, Some(deadline))?;
        Ok(Self {
            batch,
            bodies: output.bodies,
            encoded_bytes: output.written,
        })
    }

    /// Original model. The cache can only be used with this immutable batch.
    pub fn batch(&self) -> &Arc<Batch> {
        &self.batch
    }

    /// Exact JSONEachRow bytes including newlines, independent of caching.
    pub fn encoded_bytes(&self) -> usize {
        self.encoded_bytes
    }

    /// Estimated model bytes plus all retained payload capacity.
    pub fn retained_bytes(&self) -> usize {
        self.batch.estimated_bytes().saturating_add(
            self.bodies
                .as_ref()
                .map_or(0, |b| b[0].capacity() + b[1].capacity()),
        )
    }

    /// Release optional payloads under memory pressure. Writing this batch
    /// will regenerate them from the original model.
    pub fn discard_cache(&mut self) {
        self.bodies = None;
    }
}

/// Exact size of the JSONEachRow data for one batch, without allocating its
/// encoded body. Collectors can charge this additional bound before acknowledging
/// ownership, and sum it when assembling groups. Call [`Batch::validate`] first.
/// Rejects timestamps outside DateTime, scalar values not representable as Int64,
/// and labels that collide with the target table's metric columns. Includes
/// supplied labels, host/instance defaults, JSON escaping, and one newline per row.
/// This counts payload bytes rather than allocation capacity and performs no I/O;
/// actual database label columns are checked only by the writer.
pub fn encoded_batch_bytes(batch: &Batch, limits: &ValidationLimits) -> Result<usize, WriteError> {
    count_encoded_batch_bytes(batch, limits, usize::MAX, None)
}

/// Exact encoding size, stopping before exceeding the byte budget or deadline.
///
/// `max_bytes` bounds total JSONEachRow payload bytes including newlines;
/// `deadline` is an absolute monotonic deadline. No storage I/O occurs. Call
/// [`Batch::validate`] first. A byte-budget failure is permanent, and an expired
/// deadline is a timeout; both report [`CommitOutcome::NotCommitted`].
pub fn encoded_batch_bytes_with_limits(
    batch: &Batch,
    limits: &ValidationLimits,
    max_bytes: usize,
    deadline: Instant,
) -> Result<usize, WriteError> {
    count_encoded_batch_bytes(batch, limits, max_bytes, Some(deadline))
}

fn count_encoded_batch_bytes(
    batch: &Batch,
    limits: &ValidationLimits,
    max_bytes: usize,
    deadline: Option<Instant>,
) -> Result<usize, WriteError> {
    if let Some(deadline) = deadline {
        check_deadline(deadline, CommitOutcome::NotCommitted)?;
    }
    batch
        .validate(limits)
        .map_err(|_| invalid("batch validation failed before ClickHouse insertion"))?;
    let mut output = JsonOutput::new(max_bytes, 0);
    output.encode(batch, deadline)?;
    Ok(output.written)
}

fn check_deadline(deadline: Instant, outcome: CommitOutcome) -> Result<Duration, WriteError> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| {
            WriteError::new(
                ErrorKind::Timeout,
                outcome,
                "ClickHouse write deadline elapsed",
            )
        })
}

fn table_index(row: &Row) -> usize {
    usize::from(matches!(row.value, MetricValue::HistogramSummary { .. }))
}

// One encoder for count-only, cache-if-small and full group output. Payload
// limits apply even when no bytes are retained. The cache limit additionally
// covers unused allocation capacity across both tables.
struct JsonOutput {
    bodies: Option<[Vec<u8>; 2]>,
    index: usize,
    written: usize,
    limit: usize,
    cache_limit: usize,
}

impl JsonOutput {
    fn new(limit: usize, cache_limit: usize) -> Self {
        Self {
            bodies: (cache_limit > 0).then(Default::default),
            index: 0,
            written: 0,
            limit,
            cache_limit,
        }
    }

    fn encode(&mut self, batch: &Batch, deadline: Option<Instant>) -> Result<(), WriteError> {
        let timestamp = timestamp(batch.timestamp)?;
        for row in &batch.rows {
            if let Some(deadline) = deadline {
                check_deadline(deadline, CommitOutcome::NotCommitted)?;
            }
            self.index = table_index(row);
            let encoded = EncodedRow::new(batch, row, timestamp)?;
            serde_json::to_writer(&mut *self, &encoded).map_err(|_| {
                invalid("ClickHouse encoded group exceeds limit or is not serializable")
            })?;
            self.write_all(b"\n")
                .map_err(|_| invalid("ClickHouse encoded group exceeds limit"))?;
        }
        if let Some(deadline) = deadline {
            check_deadline(deadline, CommitOutcome::NotCommitted)?;
        }
        Ok(())
    }
}

impl Write for JsonOutput {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.limit - self.written {
            return Err(io::Error::other("encoding budget exhausted"));
        }
        self.written += buf.len();
        if let Some(bodies) = self.bodies.as_mut() {
            let available = self.cache_limit - bodies[1 - self.index].capacity();
            let body = &mut bodies[self.index];
            let next = body.len() + buf.len();
            if next > available {
                self.bodies = None;
                return Ok(buf.len());
            }
            if next > body.capacity() {
                let target = (2 * body.capacity())
                    .max(128)
                    .max(next)
                    .min(available)
                    .min(self.limit);
                body.reserve_exact(target - body.len());
            }
            body.extend_from_slice(buf);
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn timestamp(nanos: i64) -> Result<u32, WriteError> {
    u32::try_from(nanos.div_euclid(1_000_000_000))
        .map_err(|_| invalid("timestamp is outside ClickHouse DateTime range"))
}

fn scalar_value(value: &MetricValue) -> Result<Option<i64>, WriteError> {
    match *value {
        MetricValue::CounterDelta { delta_value } => i64::try_from(delta_value)
            .map(Some)
            .map_err(|_| invalid("counter value is outside Int64 range")),
        MetricValue::GaugeSnapshot { current_value } => Ok(Some(current_value)),
        MetricValue::HistogramSummary { .. } => Ok(None),
    }
}

struct EncodedRow<'a> {
    row: &'a Row,
    timestamp: u32,
    host: Option<&'a str>,
    instance: Option<&'a str>,
    scalar: Option<i64>,
}

impl<'a> EncodedRow<'a> {
    fn new(batch: &'a Batch, row: &'a Row, timestamp: u32) -> Result<Self, WriteError> {
        let scalar = scalar_value(&row.value)?;
        let value_columns = VALUE_COLUMNS[usize::from(scalar.is_none())];
        if row.labels.keys().any(|label| {
            matches!(label.as_str(), "TIMESTAMP" | "metricName")
                || value_columns.iter().any(|(name, _)| label == name)
        }) {
            return Err(invalid(
                "ClickHouse label conflicts with a stored metric column",
            ));
        }
        if let MetricValue::HistogramSummary { count, sum, .. } = row.value {
            if count == 0 || count > (1u64 << 53) || !(sum / count as f64).is_finite() {
                return Err(invalid(
                    "histogram count or mean cannot be represented as Float64",
                ));
            }
        }
        Ok(Self {
            row,
            timestamp,
            host: (!row.labels.contains_key("host")).then_some(&batch.source.hostname),
            instance: (!row.labels.contains_key("instance")).then_some(&batch.source.instance),
            scalar,
        })
    }
}

impl Serialize for EncodedRow<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let value_fields = if self.scalar.is_some() { 1 } else { 8 };
        let defaults = usize::from(self.host.is_some()) + usize::from(self.instance.is_some());
        let mut map =
            serializer.serialize_map(Some(2 + self.row.labels.len() + defaults + value_fields))?;
        map.serialize_entry("TIMESTAMP", &self.timestamp)?;
        map.serialize_entry("metricName", &self.row.name)?;
        for (name, value) in self.row.labels.iter() {
            map.serialize_entry(name, value)?;
        }
        if let Some(host) = self.host {
            map.serialize_entry("host", host)?;
        }
        if let Some(instance) = self.instance {
            map.serialize_entry("instance", instance)?;
        }
        if let Some(value) = self.scalar {
            map.serialize_entry("val", &value)?;
        } else if let MetricValue::HistogramSummary {
            count,
            sum,
            min,
            max,
            p50,
            p90,
            p95,
            p99,
        } = self.row.value
        {
            map.serialize_entry("count", &(count as f64))?;
            map.serialize_entry("mean", &(sum / count as f64))?;
            map.serialize_entry("min", &min)?;
            map.serialize_entry("max", &max)?;
            map.serialize_entry("p50", &p50)?;
            map.serialize_entry("p90", &p90)?;
            map.serialize_entry("p95", &p95)?;
            map.serialize_entry("p99", &p99)?;
        }
        map.end()
    }
}

/// Direct recorder sink that writes one source batch through a group writer.
///
/// Reports [`CompletionBoundary::StorageConfirmed`] by default and
/// [`CompletionBoundary::RemoteAccepted`] for async inserts without a flush wait.
/// [`Sink::write`] performs one attempt. The recorder owns retries. [`Sink::flush`]
/// only checks its deadline and never forces a server-side flush.
#[derive(Debug)]
pub struct ClickHouseSink {
    writer: ClickHouseBatchWriter,
}
impl ClickHouseSink {
    /// Validates local configuration and creates a sink without network I/O.
    /// The HTTP client and schema check are deferred until the first nonempty write.
    pub fn new(config: ClickHouseConfig) -> Result<Self, ConfigError> {
        Ok(Self {
            writer: ClickHouseBatchWriter::new(config)?,
        })
    }
    /// Takes ownership of an existing writer, preserving its checked schema and
    /// HTTP client. If initialized, keep its use and destruction on a blocking
    /// worker thread as described in the [crate documentation](crate).
    pub fn from_writer(writer: ClickHouseBatchWriter) -> Self {
        Self { writer }
    }
}
impl Sink for ClickHouseSink {
    fn completion_boundary(&self) -> CompletionBoundary {
        if self.writer.config().confirms_storage() {
            CompletionBoundary::StorageConfirmed
        } else {
            CompletionBoundary::RemoteAccepted
        }
    }
    fn write(&mut self, batch: Arc<Batch>, deadline: Instant) -> Result<(), WriteError> {
        self.writer.write_group(&[batch], deadline)
    }
    fn flush(&mut self, deadline: Instant) -> Result<(), WriteError> {
        check_deadline(deadline, CommitOutcome::NotCommitted).map(|_| ())
    }
}

#[cfg(test)]
mod tests;
