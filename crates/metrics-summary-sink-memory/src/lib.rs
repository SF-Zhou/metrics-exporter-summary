//! Bounded, atomically published history of complete metric collection rounds.
//!
//! Reader-held `Arc`s can outlive eviction; their memory is owned by the reader and
//! is outside the ring's budget. Dropping the writer preserves the reader's history.
//! Publication and retention changes share one deadline check and atomic commit.
//! Evicted batches are reclaimed afterwards, outside the history lock. Their Rust
//! destructors cannot be interrupted, so reclamation may delay the return past the
//! deadline without changing an already successful publication into a failed write.
//!
//! # Use with the recorder
//!
//! [`MemorySink::new`] returns a writer and a cloneable [`SnapshotReader`]. Pass
//! the writer to the recorder's [`Builder::build`][recorder-build], then use its
//! flush report's batch ID with [`SnapshotReader::get`] to read that exact
//! publication. See the [recorder quick start] for a runnable integration example.
//!
//! [`SnapshotReader::latest`] only reads; it never triggers collection.
//! [`SnapshotReader::after`] returns a bounded page and reports a retention gap
//! when older data may have been evicted. Neither an unavailable snapshot nor a
//! gap should be treated as a zero-valued observation. See [`ReadError`] and
//! [`MissingReason`] for unavailable IDs, and [`MemoryDiagnostics`] for retention
//! and duplicate-write counters.
//!
//! Each sink binds to its first accepted source session and metadata. Repeating
//! a retained batch with identical content succeeds without another publication;
//! conflicting content or an unverifiable evicted ID is rejected. Retention never
//! combines separate windows: Counter/Histogram data stays per batch, and Gauge
//! rows remain individual samples. Caller-held snapshots can outlive the ring.
//!
//! Use [`MemorySink::with_validation_limits`] when customizing label resource
//! limits or the batch budget. Arbitrary label keys and source defaults follow the [core model].
//! Keep validation settings aligned with the recorder.
//!
//! # Publish a manually constructed batch
//!
//! ```
//! use metrics_summary_core::{Batch, BatchData, BatchId, Sink, Source, MODEL_VERSION};
//! use metrics_summary_sink_memory::{MemorySink, Retention};
//! use std::{sync::Arc, time::{Duration, Instant}};
//! use uuid::Uuid;
//!
//! let (mut sink, reader) = MemorySink::new(Retention::default())?;
//! let batch = Arc::new(Batch::from(BatchData {
//!     model_version: MODEL_VERSION,
//!     id: BatchId { source_session_id: Uuid::new_v4(), sequence: 1 },
//!     source: Source::new("worker", "worker-1")?,
//!     timestamp: 2,
//!     duration_ns: 1,
//!     rows: Vec::new(), // An empty collection is still a complete snapshot.
//! }));
//! sink.write(batch.clone(), Instant::now() + Duration::from_secs(1))?;
//! assert_eq!(reader.get(batch.id)?.id, batch.id);
//! drop(sink);
//! assert!(reader.diagnostics().writer_closed);
//! assert_eq!(reader.after(None, 10)?.snapshots.len(), 1);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! [recorder-build]: https://docs.rs/metrics-exporter-summary/latest/metrics_exporter_summary/struct.Builder.html#method.build
//! [recorder quick start]: https://docs.rs/metrics-exporter-summary
//! [core model]: metrics_summary_core

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use metrics_summary_core::{
    Batch, BatchId, BuiltSink, CommitOutcome, CompletionBoundary, ErrorKind, Sink, SinkFactory,
    ValidationLimits, WriteError,
};
use parking_lot::Mutex;
use std::{collections::VecDeque, fmt, sync::Arc, time::Instant};

/// Simultaneous limits for complete snapshots held by the internal ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Retention {
    /// Maximum number of retained complete snapshots; must be nonzero.
    pub max_snapshots: usize,
    /// Maximum sum of [`Batch::estimated_bytes`] for retained snapshots.
    pub max_retained_bytes: usize,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            max_snapshots: 60,
            max_retained_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Invalid memory-sink configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    /// Human-readable invalid configuration description.
    pub message: String,
}
impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for ConfigError {}

/// Atomic memory publisher. One sink binds to the first successfully published session.
pub struct MemorySink {
    shared: Arc<Shared>,
    validation: ValidationLimits,
    // Reuse capacity across writes. Retired batches are dropped after unlocking.
    retired: Vec<Arc<Batch>>,
}

/// Cloneable read-only access to successful snapshots, including after writer shutdown.
#[derive(Clone)]
pub struct SnapshotReader {
    shared: Arc<Shared>,
}

struct Shared {
    retention: Retention,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    // One session, strictly increasing sequence. Each successful publication
    // retains at least the newest batch, which also carries our source binding.
    snapshots: VecDeque<Arc<Batch>>,
    retained_bytes: usize,
    max_evicted_sequence: u64,
    published_snapshots: u64,
    duplicate_writes: u64,
    evicted_snapshots: u64,
    evicted_bytes: u64,
    retention_gap_queries: u64,
    writer_closed: bool,
}

/// The prefix to evict and the resulting counters. No history changes until
/// the final deadline check in `publish`.
struct Publication {
    evict: usize,
    retained_bytes: usize,
    max_evicted_sequence: u64,
    evicted_bytes: u64,
}

impl State {
    fn by_sequence(&self, sequence: u64) -> Option<&Arc<Batch>> {
        self.snapshots
            .binary_search_by_key(&sequence, |snapshot| snapshot.id.sequence)
            .ok()
            .map(|i| &self.snapshots[i])
    }

    fn prepare_publication(
        &self,
        bytes: usize,
        retention: Retention,
        deadline: Instant,
    ) -> Result<Publication, WriteError> {
        let mut retained_bytes = self.retained_bytes;
        let mut evict = 0;
        let mut evicted_bytes = self.evicted_bytes;
        let mut max_evicted_sequence = self.max_evicted_sequence;
        // Every batch in the ring already has a verified, cached byte count.
        for snapshot in &self.snapshots {
            if self.snapshots.len() - evict < retention.max_snapshots
                && retained_bytes <= retention.max_retained_bytes - bytes
            {
                break;
            }
            check_deadline(deadline)?;
            let size = snapshot.estimated_bytes();
            retained_bytes -= size;
            evict += 1;
            evicted_bytes = evicted_bytes.saturating_add(u64::try_from(size).unwrap_or(u64::MAX));
            max_evicted_sequence = snapshot.id.sequence;
        }
        Ok(Publication {
            evict,
            retained_bytes: retained_bytes + bytes,
            max_evicted_sequence,
            evicted_bytes,
        })
    }

    fn publish(
        &mut self,
        publication: Publication,
        batch: &Arc<Batch>,
        retired: &mut Vec<Arc<Batch>>,
        deadline: Instant,
    ) -> Result<(), WriteError> {
        debug_assert!(retired.is_empty());
        if publication.evict == 0 {
            self.snapshots.reserve(1);
        }
        retired.reserve(publication.evict);
        check_deadline(deadline)?;
        // All storage is reserved. Move the evicted prefix out without
        // dropping its last references or cloning any surviving snapshots.
        retired.extend(self.snapshots.drain(..publication.evict));
        self.snapshots.push_back(batch.clone());
        self.retained_bytes = publication.retained_bytes;
        self.max_evicted_sequence = publication.max_evicted_sequence;
        self.evicted_snapshots = self
            .evicted_snapshots
            .saturating_add(u64::try_from(publication.evict).unwrap_or(u64::MAX));
        self.evicted_bytes = publication.evicted_bytes;
        self.published_snapshots = self.published_snapshots.saturating_add(1);
        Ok(())
    }
}

/// Why a historical ID is unavailable. The bounded ring does not keep tombstones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingReason {
    /// It may have been evicted or may never have reached this sink.
    Unknown,
}

/// A snapshot lookup or cursor could not be satisfied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadError {
    /// The ID belongs to a different recorder session than this reader.
    WrongSource,
    /// The requested sequence is above the highest successful publication, or no batch exists.
    NotVisible,
    /// This sequence is at or below the publication watermark but is not retained.
    NotRetained {
        /// The history is bounded and cannot always distinguish absent from evicted IDs.
        reason: MissingReason,
    },
    /// History queries must request at least one snapshot.
    InvalidLimit,
}
impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::WrongSource => "snapshot belongs to another source session",
            Self::NotVisible => "snapshot has not become visible",
            Self::NotRetained { .. } => {
                "snapshot is not retained; publication or eviction history is unknown"
            }
            Self::InvalidLimit => "history query limit must be nonzero",
        })
    }
}
impl std::error::Error for ReadError {}

/// One consistent, bounded page of complete snapshots and its publication metadata.
#[derive(Debug, Clone)]
pub struct HistoryPage {
    /// Snapshots strictly after the cursor, in ascending sequence order.
    pub snapshots: Vec<Arc<Batch>>,
    /// Earliest snapshot retained when the page was read.
    pub oldest_retained: Option<BatchId>,
    /// Highest successfully published snapshot when the page was read.
    pub latest_visible: Option<BatchId>,
    /// Largest sequence known to have been successfully published and then evicted.
    pub max_evicted_sequence: u64,
    /// A successfully published snapshot after the cursor has been evicted.
    pub retention_gap: bool,
}

/// Bounded memory history statistics; evictions are not failed writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryDiagnostics {
    /// Current retained snapshot count.
    pub retained_snapshots: usize,
    /// Current retained estimated bytes.
    pub retained_bytes: usize,
    /// Lifetime successful publications, excluding idempotent duplicates.
    pub published_snapshots: u64,
    /// Lifetime successful retained duplicate writes.
    pub duplicate_writes: u64,
    /// Lifetime snapshots evicted normally by retention.
    pub evicted_snapshots: u64,
    /// Lifetime estimated bytes evicted, saturating on overflow.
    pub evicted_bytes: u64,
    /// History queries that detected an actual retention gap.
    pub retention_gap_queries: u64,
    /// Highest sequence known to have been evicted.
    pub max_evicted_sequence: u64,
    /// The sink has been dropped; retained history remains readable.
    pub writer_closed: bool,
}

impl MemorySink {
    /// Constructs a writer and reader with default model validation limits.
    pub fn new(retention: Retention) -> Result<(Self, SnapshotReader), ConfigError> {
        Self::with_validation_limits(retention, ValidationLimits::default())
    }

    /// Constructs a writer and reader with explicitly selected batch validation limits.
    pub fn with_validation_limits(
        retention: Retention,
        validation: ValidationLimits,
    ) -> Result<(Self, SnapshotReader), ConfigError> {
        validation.validate().map_err(|error| ConfigError {
            message: error.to_string(),
        })?;
        if retention.max_snapshots == 0
            || retention.max_retained_bytes == 0
            || validation.max_batch_bytes == 0
        {
            return Err(ConfigError {
                message: "snapshot count, retained byte and validation byte limits must be nonzero"
                    .into(),
            });
        }
        let shared = Arc::new(Shared {
            retention,
            state: Mutex::new(State::default()),
        });
        Ok((
            Self {
                shared: shared.clone(),
                validation,
                retired: Vec::new(),
            },
            SnapshotReader { shared },
        ))
    }
}

impl SinkFactory for Retention {
    type Handle = SnapshotReader;
    type Error = ConfigError;

    fn build(self, validation: &ValidationLimits) -> Result<BuiltSink<Self::Handle>, Self::Error> {
        let (sink, reader) = MemorySink::with_validation_limits(self, validation.clone())?;
        Ok((Box::new(sink), reader))
    }
}

impl Sink for MemorySink {
    fn completion_boundary(&self) -> CompletionBoundary {
        CompletionBoundary::LocalPublished
    }

    fn write(&mut self, batch: Arc<Batch>, deadline: Instant) -> Result<(), WriteError> {
        check_deadline(deadline)?;
        batch
            .validate(&self.validation)
            .map_err(|error| permanent(error.to_string()))?;
        let bytes = batch.estimated_bytes();
        if bytes > self.shared.retention.max_retained_bytes {
            return Err(permanent(
                "snapshot cannot fit in the retention byte budget",
            ));
        }
        let Some(mut state) = self.shared.state.try_lock_until(deadline) else {
            return Err(timeout());
        };
        check_deadline(deadline)?;
        if let Some(latest) = state.snapshots.back() {
            if latest.id.source_session_id != batch.id.source_session_id {
                return Err(permanent(
                    "memory sink is bound to a different source session",
                ));
            }
            if latest.source != batch.source {
                return Err(permanent(
                    "source metadata changed within a recorder session",
                ));
            }
            if batch.id.sequence <= latest.id.sequence {
                if let Some(previous) = state.by_sequence(batch.id.sequence) {
                    if !Arc::ptr_eq(previous, &batch) && previous != &batch {
                        return Err(permanent("batch ID was reused with conflicting content"));
                    }
                    check_deadline(deadline)?;
                    state.duplicate_writes = state.duplicate_writes.saturating_add(1);
                    return Ok(());
                }
                return Err(permanent("batch is older than the publication watermark and cannot be verified after eviction"));
            }
        }
        let publication = state.prepare_publication(bytes, self.shared.retention, deadline)?;
        state.publish(publication, &batch, &mut self.retired, deadline)?;
        drop(state);
        // Once publication succeeds, non-interruptible deallocation may exceed
        // the deadline. Returning NotCommitted here would misreport visible data.
        self.retired.clear();
        Ok(())
    }

    fn flush(&mut self, deadline: Instant) -> Result<(), WriteError> {
        check_deadline(deadline)
    }
}

impl Drop for MemorySink {
    fn drop(&mut self) {
        self.shared.state.lock().writer_closed = true;
    }
}

impl SnapshotReader {
    /// Returns the most recently published complete snapshot, without triggering collection.
    pub fn latest(&self) -> Option<Arc<Batch>> {
        self.shared.state.lock().snapshots.back().cloned()
    }

    /// Looks up an exact source batch ID, never substitutes another sequence.
    pub fn get(&self, id: BatchId) -> Result<Arc<Batch>, ReadError> {
        let state = self.shared.state.lock();
        let Some(latest) = state.snapshots.back() else {
            return Err(ReadError::NotVisible);
        };
        if latest.id.source_session_id != id.source_session_id {
            return Err(ReadError::WrongSource);
        }
        if let Some(snapshot) = state.by_sequence(id.sequence) {
            return Ok(snapshot.clone());
        }
        if id.sequence > latest.id.sequence {
            Err(ReadError::NotVisible)
        } else {
            Err(ReadError::NotRetained {
                reason: MissingReason::Unknown,
            })
        }
    }

    /// Reads a consistent page strictly after `cursor`; `None` starts before sequence one.
    ///
    /// Results are capped at both `limit` and configured `max_snapshots`. `limit=0`
    /// is invalid. A cursor's missing sequence alone does not indicate eviction:
    /// `retention_gap` is true only when a known eviction lies after that cursor.
    pub fn after(&self, cursor: Option<BatchId>, limit: usize) -> Result<HistoryPage, ReadError> {
        if limit == 0 {
            return Err(ReadError::InvalidLimit);
        }
        let mut state = self.shared.state.lock();
        if let (Some(cursor), Some(latest)) = (cursor, state.snapshots.back()) {
            if cursor.source_session_id != latest.id.source_session_id {
                return Err(ReadError::WrongSource);
            }
        }
        let sequence = cursor.map_or(0, |id| id.sequence);
        let retention_gap = state.max_evicted_sequence > sequence;
        if retention_gap {
            state.retention_gap_queries = state.retention_gap_queries.saturating_add(1);
        }
        let start = state
            .snapshots
            .partition_point(|snapshot| snapshot.id.sequence <= sequence);
        Ok(HistoryPage {
            snapshots: state
                .snapshots
                .range(start..)
                .take(limit)
                .cloned()
                .collect(),
            oldest_retained: state.snapshots.front().map(|snapshot| snapshot.id),
            latest_visible: state.snapshots.back().map(|snapshot| snapshot.id),
            max_evicted_sequence: state.max_evicted_sequence,
            retention_gap,
        })
    }

    /// Returns a consistent snapshot of retention and publication diagnostics.
    pub fn diagnostics(&self) -> MemoryDiagnostics {
        let state = self.shared.state.lock();
        MemoryDiagnostics {
            retained_snapshots: state.snapshots.len(),
            retained_bytes: state.retained_bytes,
            published_snapshots: state.published_snapshots,
            duplicate_writes: state.duplicate_writes,
            evicted_snapshots: state.evicted_snapshots,
            evicted_bytes: state.evicted_bytes,
            retention_gap_queries: state.retention_gap_queries,
            max_evicted_sequence: state.max_evicted_sequence,
            writer_closed: state.writer_closed,
        }
    }
}

fn check_deadline(deadline: Instant) -> Result<(), WriteError> {
    if Instant::now() >= deadline {
        Err(timeout())
    } else {
        Ok(())
    }
}
fn timeout() -> WriteError {
    WriteError::new(
        ErrorKind::Timeout,
        CommitOutcome::NotCommitted,
        "memory publication deadline expired",
    )
}
fn permanent(message: impl Into<String>) -> WriteError {
    WriteError::new(ErrorKind::Permanent, CommitOutcome::NotCommitted, message)
}

#[cfg(test)]
mod tests;
