use crate::{
    compression::Compressor,
    config::BuildError,
    control::Control,
    diagnostics::{add, Diagnostics},
    histogram::{HistogramHandle, Producer},
    operation::{OperationCounts, OperationMetrics, RegistrationError},
    scalar::{Scalar, ScalarHandle},
    Config,
};
use foldhash::HashMap;
use hashbrown::{hash_table::Entry, HashTable};
use metrics::{
    Counter, Gauge, Histogram, Key, KeyName, Label, Metadata, Recorder, SharedString, Unit,
};
use metrics_summary_core::{
    effective_labels, Batch, BatchId, Labels, MetricKind, MetricValue, Row, Sink, Source,
    MODEL_VERSION,
};
use parking_lot::{Mutex, RwLock};
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Weak,
    },
    time::Instant,
};
use uuid::Uuid;

pub(crate) const RUNNING: u8 = 0;
pub(crate) const CLOSING: u8 = 1;
pub(crate) const CLOSED: u8 = 2;

thread_local! { static SUPPRESSED: Cell<bool> = const { Cell::new(false) }; }

/// Suppress the recorder on its own worker threads so instrumented storage/logging
/// clients cannot create a self-sustaining metrics feedback loop.
pub(crate) fn suppress() {
    let _ = SUPPRESSED.try_with(|flag| flag.set(true));
}
pub(crate) fn is_suppressed() -> bool {
    SUPPRESSED.try_with(Cell::get).unwrap_or(true)
}

const FAST_SHARDS: usize = 16;

/// `metrics` 0.25 compares up to seven labels on the stack. For larger,
/// reordered sets, `Key::eq` allocates two vectors to sort the labels.
#[inline]
fn keys_equal_no_alloc(stored: &Key, probe: &Key) -> bool {
    if stored.labels().len() < 8 {
        return stored == probe;
    }
    if stored.get_hash() != probe.get_hash() || stored.name() != probe.name() {
        return false;
    }
    // Only the cached key is always flat. Calling as_slice() on the probe
    // would allocate a copy the first time a shared prefix is encountered.
    labels_match(stored.labels().as_slice(), probe)
}

fn labels_match(stored: &[Label], probe: &Key) -> bool {
    let mut labels = probe.labels();
    if stored.len() != labels.len() {
        return false;
    }
    // Static and shared strings often have identical storage across lookups.
    let same = |a: &str, b: &str| std::ptr::eq(a, b) || a == b;
    if labels
        .by_ref()
        .zip(stored)
        .all(|(a, b)| same(a.key(), b.key()) && same(a.value(), b.value()))
    {
        return true;
    }

    // Admitted labels are unique. Track each match once so duplicates cannot
    // hide a missing label. One pass covers the default limit of 32 labels.
    stored.chunks(u64::BITS as usize).all(|chunk| {
        let mut seen = 0u64;
        for label in probe.labels() {
            if let Some(i) = chunk.iter().position(|other| label == other) {
                seen |= 1 << i;
            }
        }
        seen.count_ones() as usize == chunk.len()
    })
}

#[repr(align(128))]
struct FastShard<H>(RwLock<HashTable<(Key, H)>>);

struct FastMap<H>([FastShard<H>; FAST_SHARDS]);

impl<H> Default for FastMap<H> {
    fn default() -> Self {
        Self(std::array::from_fn(|_| {
            FastShard(RwLock::new(HashTable::new()))
        }))
    }
}

impl<H> FastMap<H> {
    fn shard(&self, hash: u64) -> &RwLock<HashTable<(Key, H)>> {
        &self.0[((hash >> 32) as usize) & (FAST_SHARDS - 1)].0
    }

    fn clear(&self) {
        for shard in &self.0 {
            drop(std::mem::take(&mut *shard.0.write()));
        }
    }
}

#[derive(Default)]
struct FastRegistry {
    counters: FastMap<Counter>,
    gauges: FastMap<Gauge>,
    histograms: FastMap<Histogram>,
}

/// Configures a recorder and starts its dedicated sampler and writer threads.
pub struct Builder {
    source: Source,
    config: Config,
    clock: Arc<dyn crate::Clock>,
}
impl Builder {
    /// Uses explicit source metadata, including a required hostname.
    pub fn new(source: Source) -> Self {
        Self {
            source,
            config: Config::default(),
            clock: Arc::new(crate::SystemClock),
        }
    }
    /// Discovers the OS hostname. Failure to discover it is a build error.
    pub fn for_service(
        application: impl Into<String>,
        instance: impl Into<String>,
    ) -> Result<Self, BuildError> {
        Source::new(application, instance)
            .map(Self::new)
            .map_err(|e| BuildError(e.to_string()))
    }
    /// Replaces the complete recorder configuration.
    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }
    /// Overrides the wall clock used for timestamps and automatic collection alignment.
    pub fn clock(mut self, clock: Arc<dyn crate::Clock>) -> Self {
        self.clock = clock;
        self
    }
    /// Starts a locally usable recorder; does not install global process state.
    pub fn build<S: Sink>(self, sink: S) -> Result<(SummaryRecorder, Control), BuildError> {
        self.build_boxed(Box::new(sink))
    }

    pub(crate) fn build_boxed(
        self,
        sink: Box<dyn Sink>,
    ) -> Result<(SummaryRecorder, Control), BuildError> {
        self.config.validate()?;
        let default_labels =
            effective_labels(&self.source, &Labels::default(), &self.config.validation)
                .map_err(|e| BuildError(e.to_string()))?;
        let session = Uuid::new_v4();
        let started_at = Instant::now();
        let empty = Batch::from(metrics_summary_core::BatchData {
            model_version: MODEL_VERSION,
            id: BatchId {
                source_session_id: session,
                sequence: 1,
            },
            source: self.source.clone(),
            timestamp: self.clock.unix_nanos(),
            duration_ns: 0,
            rows: vec![],
        });
        empty
            .validate(&self.config.validation)
            .map_err(|e| BuildError(e.to_string()))?;
        let fast = Arc::new(FastRegistry::default());
        let shared = Arc::new(Shared {
            source: self.source,
            default_labels,
            session,
            started_at,
            compressor: Compressor::start(&self.config)?,
            config: self.config,
            clock: self.clock,
            registry: Mutex::new(Registry {
                reserved_batch_bytes: empty.estimated_bytes(),
                ..Registry::default()
            }),
            fast: Arc::downgrade(&fast),
            lifecycle: AtomicU8::new(RUNNING),
            diagnostics: Diagnostics::default(),
            last_error: Mutex::new(None),
        });
        let control = Control::start(shared.clone(), sink)?;
        Ok((SummaryRecorder { shared, fast }, control))
    }
}

/// A `metrics::Recorder` with shared logical series and OS-thread histogram shards.
/// Clone is cheap and refers to the same recorder instance.
#[derive(Clone)]
pub struct SummaryRecorder {
    pub(crate) shared: Arc<Shared>,
    fast: Arc<FastRegistry>,
}

/// A typed facade handle returned by [`SummaryRecorder::bind_group`].
#[derive(Clone, Debug)]
pub enum MetricHandle {
    /// Counter for increments or absolute totals.
    Counter(Counter),
    /// Gauge for current values.
    Gauge(Gauge),
    /// Histogram for observations.
    Histogram(Histogram),
}

impl SummaryRecorder {
    /// Installs this recorder once for the process. Keep the returned build control
    /// handle elsewhere to explicitly flush and shut down.
    pub fn install(self) -> Result<(), metrics::SetRecorderError<Self>> {
        metrics::set_global_recorder(self)
    }
    /// Unique identifier for this recorder session.
    pub fn source_session_id(&self) -> Uuid {
        self.shared.session
    }
}

pub(crate) struct Shared {
    pub source: Source,
    default_labels: Labels,
    pub session: Uuid,
    pub started_at: Instant,
    pub config: Config,
    pub compressor: Option<Compressor>,
    pub clock: Arc<dyn crate::Clock>,
    pub registry: Mutex<Registry>,
    fast: Weak<FastRegistry>,
    pub lifecycle: AtomicU8,
    pub diagnostics: Diagnostics,
    pub last_error: Mutex<Option<crate::LastWriteError>>,
}
impl Shared {
    pub fn note_error(&self, error: &metrics_summary_core::WriteError) {
        *self.last_error.lock() = Some(crate::LastWriteError {
            timestamp_unix_ns: self.clock.unix_nanos(),
            error: metrics_summary_core::WriteError::new(
                error.kind,
                error.outcome,
                error.message.chars().take(1024).collect::<String>(),
            ),
        });
    }
    pub fn running(&self) -> bool {
        self.lifecycle.load(Ordering::Acquire) == RUNNING
    }
    pub fn can_record(&self) -> bool {
        if is_suppressed() {
            return false;
        }
        if !self.running() {
            add(&self.diagnostics.closing_rejections, 1);
            return false;
        }
        true
    }
    pub fn close_admission(&self) {
        // The final sampler pass acquires the registry and each producer/scalar
        // lock after observing CLOSING. Callers need not wait for registration.
        let _ =
            self.lifecycle
                .compare_exchange(RUNNING, CLOSING, Ordering::AcqRel, Ordering::Acquire);
    }
    pub fn seal_scalars(&self) {
        let series: Vec<_> = self.registry.lock().series.values().cloned().collect();
        for series in series {
            series.scalar.seal();
        }
    }
    pub fn finish(&self) {
        let registry = std::mem::take(&mut *self.registry.lock());
        if let Some(fast) = self.fast.upgrade() {
            fast.counters.clear();
            fast.gauges.clear();
            fast.histograms.clear();
        }
        // Also synchronize a failure shutdown with in-progress shard reservations.
        for producer in registry.producers.values() {
            producer.synchronize();
        }
        if let Some(compressor) = &self.compressor {
            compressor.stop();
        }
        self.diagnostics.active_shards.store(0, Ordering::Relaxed);
        self.diagnostics
            .registered_series
            .store(0, Ordering::Relaxed);
        self.lifecycle.store(CLOSED, Ordering::Release);
    }
}

#[derive(Clone, Hash, PartialEq, Eq)]
pub(crate) struct Identity {
    // Counter and Gauge share the scalar table. Distinguish instrument types
    // at binding so both cannot claim the same stored name and labels.
    distribution: bool,
    name: Arc<str>,
    labels: Labels,
}

#[derive(Default)]
pub(crate) struct Registry {
    pub series: HashMap<Identity, Arc<Series>>,
    pub producers: HashMap<u64, Arc<Producer>>,
    pub next_producer_id: u64,
    next_histogram_index: usize,
    descriptions: HashMap<(MetricKind, Arc<str>), Arc<RwLock<Description>>>,
    description_bytes: usize,
    reserved_batch_bytes: usize,
    next_metric_id: u64,
    pub epoch: u64,
}

impl Registry {
    pub fn scalar_count(&self) -> usize {
        // Histogram indices are dense and series live for the whole session.
        self.series.len() - self.next_histogram_index
    }
}

#[derive(Default)]
pub(crate) struct Description {
    unit: Option<String>,
    text: String,
}
pub(crate) struct Series {
    pub id: u64,
    // Zero-based, dense among histograms only. Unused for scalar series.
    pub histogram_index: Option<usize>,
    name: Arc<str>,
    labels: Labels,
    description: Arc<RwLock<Description>>,
    pub scalar: Scalar,
}

struct Binding {
    identity: Identity,
    scalar: Scalar,
}

impl Binding {
    fn new(name: impl Into<Arc<str>>, labels: Labels, scalar: Scalar) -> Self {
        Self {
            identity: Identity {
                distribution: scalar.kind() == MetricKind::Histogram,
                name: name.into(),
                labels,
            },
            scalar,
        }
    }
}

impl Series {
    pub fn row(&self, value: MetricValue) -> Row {
        Row {
            metric_id: self.id,
            name: self.name.clone(),
            labels: self.labels.clone(),
            unit: self.description.read().unit.clone(),
            value,
        }
    }
}

impl SummaryRecorder {
    fn describe(&self, kind: MetricKind, name: KeyName, unit: Option<Unit>, text: SharedString) {
        if !self.shared.can_record() {
            return;
        }
        let limits = &self.shared.config.validation;
        let name = name.as_str();
        let text = text.as_ref();
        let unit = unit.map(|u| u.as_str().to_owned());
        if name.is_empty()
            || name.len() > limits.max_name_bytes
            || name.chars().any(char::is_control)
            || text.len() > self.shared.config.max_description_length
            || unit
                .as_ref()
                .is_some_and(|u| u.len() > limits.max_unit_bytes)
        {
            add(&self.shared.diagnostics.descriptions_rejected, 1);
            return;
        }
        let mut registry = self.shared.registry.lock();
        if !self.shared.running() {
            add(&self.shared.diagnostics.closing_rejections, 1);
            return;
        }
        let key = (kind, Arc::<str>::from(name));
        if let Some(existing) = registry.descriptions.get(&key).cloned() {
            let mut desc = existing.write();
            if desc.unit.is_some() && unit.is_some() && desc.unit != unit {
                add(&self.shared.diagnostics.unit_conflicts, 1);
            }
            // Retain the first nonempty description and first valid unit. This is
            // deterministic and does not let repeated describe calls grow storage.
            let extra = if desc.text.is_empty() { text.len() } else { 0 }
                + if desc.unit.is_none() {
                    unit.as_ref().map_or(0, String::len)
                } else {
                    0
                };
            if registry.description_bytes.saturating_add(extra)
                > self.shared.config.max_description_bytes
            {
                add(&self.shared.diagnostics.descriptions_rejected, 1);
                return;
            }
            if desc.text.is_empty() {
                desc.text = text.to_owned();
            }
            if desc.unit.is_none() {
                desc.unit = unit;
            }
            registry.description_bytes += extra;
        } else {
            let bytes = metadata_bytes(name, text, unit.as_deref());
            if registry.descriptions.len() >= self.shared.config.max_descriptions
                || registry.description_bytes.saturating_add(bytes)
                    > self.shared.config.max_description_bytes
            {
                add(&self.shared.diagnostics.descriptions_rejected, 1);
                return;
            }
            registry.descriptions.insert(
                key,
                Arc::new(RwLock::new(Description {
                    unit,
                    text: text.to_owned(),
                })),
            );
            registry.description_bytes += bytes;
        }
    }

    /// Binds one group of operation metrics without installing a global recorder.
    ///
    /// For prefix `rpc.read` the exported series are `rpc.read.total` (starts per
    /// window), `rpc.read.in_flight` (current active guard count, initially zero)
    /// and `rpc.read.duration` (histogram of elapsed nanoseconds on guard drop).
    /// Prepare a bounded set of groups at startup, one per route or operation.
    ///
    /// Repeating an identical binding shares all three series. Admission is
    /// all-or-nothing. Each group consumes three series and 2 KiB of striped
    /// counters in addition to metadata and the usual per-thread histogram shards.
    /// Its identities are reserved for this API, including against facade writes.
    ///
    /// ```
    /// # use metrics_exporter_summary::Builder;
    /// # use metrics_summary_sink_memory::{MemorySink, Retention};
    /// # let (sink, _) = MemorySink::new(Retention::default())?;
    /// # let (recorder, control) = Builder::for_service("example", "a")?.build(sink)?;
    /// let read = recorder.operation("rpc.read", [("tag", "cached")])?;
    /// {
    ///     let _request = read.start();
    ///     // Perform the work here.
    /// }
    /// # assert!(control.shutdown_default()?.is_success());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn operation<'a>(
        &self,
        prefix: &str,
        labels: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<OperationMetrics, RegistrationError> {
        self.registration(|| {
            self.check_name(prefix)?;
            let labels = self.labels(labels)?;
            let counts = OperationCounts::default();
            let [total, _, duration] = self.bind([
                Binding::new(
                    format!("{prefix}.total"),
                    labels.clone(),
                    Scalar::Starts(counts.clone()),
                ),
                Binding::new(
                    format!("{prefix}.in_flight"),
                    labels.clone(),
                    Scalar::InFlight(counts),
                ),
                Binding::new(format!("{prefix}.duration"), labels, Scalar::Duration),
            ])?;
            // A repeated binding must use the already registered counters.
            let Scalar::Starts(counts) = &total.scalar else {
                unreachable!("operation requires a starts counter")
            };
            Ok(OperationMetrics {
                counts: counts.clone(),
                duration: HistogramHandle {
                    shared: self.shared.clone(),
                    series: duration,
                },
            })
        })
    }

    /// Atomically bind a fixed group using the recorder's default labels.
    ///
    /// Handles follow the input order and kinds. Names must be distinct. The
    /// entire group must be new or already registered with compatible kinds.
    /// A capacity, conflict, validation or lifecycle error publishes no series.
    pub fn bind_group<const N: usize>(
        &self,
        instruments: [(&str, MetricKind); N],
    ) -> Result<[MetricHandle; N], RegistrationError> {
        self.registration(|| {
            let mut names = BTreeSet::new();
            for (name, _) in &instruments {
                self.check_name(name)?;
                if !names.insert(name) {
                    return Err(RegistrationError::Conflict);
                }
            }
            let requests = instruments.map(|(name, kind)| {
                let scalar = match kind {
                    MetricKind::Counter => Scalar::counter(),
                    MetricKind::Gauge => Scalar::gauge(),
                    MetricKind::Histogram => Scalar::Histogram,
                };
                Binding::new(name, self.shared.default_labels.clone(), scalar)
            });
            Ok(self
                .bind(requests)?
                .map(|series| match series.scalar.kind() {
                    MetricKind::Counter => {
                        MetricHandle::Counter(Counter::from_arc(self.scalar_handle(series)))
                    }
                    MetricKind::Gauge => {
                        MetricHandle::Gauge(Gauge::from_arc(self.scalar_handle(series)))
                    }
                    MetricKind::Histogram => MetricHandle::Histogram(self.histogram_handle(series)),
                }))
        })
    }

    fn scalar_handle(&self, series: Arc<Series>) -> Arc<ScalarHandle> {
        Arc::new(ScalarHandle {
            shared: self.shared.clone(),
            series,
        })
    }

    fn histogram_handle(&self, series: Arc<Series>) -> Histogram {
        Histogram::from_arc(Arc::new(HistogramHandle {
            shared: self.shared.clone(),
            series,
        }))
    }

    fn register(&self, scalar: Scalar, key: &Key) -> Option<Arc<Series>> {
        self.registration(|| {
            self.check_name(key.name())?;
            let labels = self.labels(key.labels().map(|label| (label.key(), label.value())))?;
            let [series] = self.bind([Binding::new(key.name(), labels, scalar)])?;
            Ok(series)
        })
        .ok()
    }

    fn register_cached<H: Clone>(
        &self,
        cache: &FastMap<H>,
        scalar: Scalar,
        key: &Key,
        make: impl FnOnce(Arc<Series>) -> H,
    ) -> Option<H> {
        if !self.shared.can_record() {
            return None;
        }
        let hash = key.get_hash();
        let shard = cache.shard(hash);
        if let Some((_, handle)) = shard
            .read()
            .find(hash, |(stored, _)| keys_equal_no_alloc(stored, key))
        {
            return Some(handle.clone());
        }
        let series = self.register(scalar, key)?;
        let mut table = shard.write();
        // Finish clears shards after lifecycle leaves RUNNING; do not repopulate L1 once closing.
        if !self.shared.running() {
            return Some(make(series));
        }
        Some(
            match table.entry(
                hash,
                |(stored, _)| keys_equal_no_alloc(stored, key),
                |(stored, _)| stored.get_hash(),
            ) {
                Entry::Occupied(entry) => entry.get().1.clone(),
                Entry::Vacant(slot) => {
                    // Copy only the admitted labels. Retaining a shared array or
                    // prefix tree would also pin spare capacity in caller strings.
                    let labels = key.labels().cloned().collect::<Vec<_>>();
                    let cached = Key::from_parts(series.name.clone(), labels);
                    let handle = make(series);
                    slot.insert((cached, handle.clone()));
                    handle
                }
            },
        )
    }

    fn registration<T>(
        &self,
        register: impl FnOnce() -> Result<T, RegistrationError>,
    ) -> Result<T, RegistrationError> {
        if is_suppressed() {
            return Err(RegistrationError::Suppressed);
        }
        let result = if self.shared.running() {
            register()
        } else {
            Err(RegistrationError::Closed)
        };
        if let Err(error) = &result {
            let diagnostics = &self.shared.diagnostics;
            if *error == RegistrationError::Closed {
                add(&diagnostics.closing_rejections, 1);
            } else {
                add(&diagnostics.registrations_rejected, 1);
            }
        }
        result
    }

    fn check_name(&self, name: &str) -> Result<(), RegistrationError> {
        if name.len() > self.shared.config.validation.max_name_bytes
            || name.trim().is_empty()
            || name.chars().any(char::is_control)
        {
            return Err(RegistrationError::InvalidMetric);
        }
        Ok(())
    }

    fn labels<'a>(
        &self,
        input: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Labels, RegistrationError> {
        let limits = &self.shared.config.validation;
        let mut labels = BTreeMap::new();
        for (name, value) in input {
            // Bound even a lazy iterator before allocating owned strings.
            if labels.len() == limits.max_labels
                || name.len() > limits.max_label_key_bytes
                || value.len() > limits.max_label_value_bytes
                || labels.insert(name.to_owned(), value.to_owned()).is_some()
            {
                return Err(RegistrationError::InvalidMetric);
            }
        }
        if labels.is_empty() {
            return Ok(self.shared.default_labels.clone());
        }
        // Complete the owned map in place, then share one compact set across
        // all instruments in the binding and all their future snapshots.
        for (key, value) in self.shared.default_labels.iter() {
            if !labels.contains_key(key) {
                labels.insert(key.clone(), value.clone());
            }
        }
        effective_labels(&self.shared.source, &labels.into(), limits)
            .map_err(|_| RegistrationError::InvalidMetric)
    }

    // Callers guarantee distinct names. Preflight all capacities and conflicts
    // before publishing any member.
    fn bind<const N: usize>(
        &self,
        requests: [Binding; N],
    ) -> Result<[Arc<Series>; N], RegistrationError> {
        use RegistrationError::*;
        let config = &self.shared.config;
        let limits = &config.validation;
        let mut registry = self.shared.registry.lock();
        if !self.shared.running() {
            return Err(Closed);
        }
        let existing = requests
            .each_ref()
            .map(|request| registry.series.get(&request.identity));
        if existing.iter().any(Option::is_some) {
            for (current, request) in existing.iter().zip(&requests) {
                let series = current.ok_or(Conflict)?;
                if std::mem::discriminant(&series.scalar) != std::mem::discriminant(&request.scalar)
                {
                    return Err(Conflict);
                }
            }
            return Ok(existing.map(|series| series.expect("checked every binding").clone()));
        }

        if registry.series.len().saturating_add(N) > config.max_series.min(limits.max_rows)
            || registry.next_metric_id.checked_add(N as u64).is_none()
        {
            return Err(Capacity);
        }

        let mut reserved = registry.reserved_batch_bytes;
        let mut descriptions = registry.descriptions.len();
        let mut bytes = registry.description_bytes;
        for Binding { identity, scalar } in &requests {
            // Reserve every possible row plus its future unit, even for idle histograms.
            let sample = Row {
                metric_id: 1,
                name: identity.name.clone(),
                labels: identity.labels.clone(),
                unit: None,
                value: MetricValue::CounterDelta { delta_value: 0 },
            };
            sample.validate(limits).map_err(|_| InvalidMetric)?;
            reserved = reserved
                .saturating_add(sample.estimated_bytes())
                .saturating_add(limits.max_unit_bytes)
                .saturating_add(32);

            let unit = scalar.required_unit();
            if unit.is_some_and(|unit| unit.len() > limits.max_unit_bytes) {
                return Err(InvalidMetric);
            }
            let desc_key = (scalar.kind(), identity.name.clone());
            if let Some(existing) = registry.descriptions.get(&desc_key) {
                if let Some(unit) = unit {
                    match existing.read().unit.as_deref() {
                        Some(previous) if previous != unit => {
                            add(&self.shared.diagnostics.unit_conflicts, 1);
                            return Err(Conflict);
                        }
                        None => bytes = bytes.saturating_add(unit.len()),
                        _ => {}
                    }
                }
            } else {
                descriptions += 1;
                bytes = bytes.saturating_add(metadata_bytes(&identity.name, "", unit));
            }
        }
        if reserved > limits.max_batch_bytes
            || descriptions > config.max_descriptions
            || bytes > config.max_description_bytes
        {
            return Err(Capacity);
        }

        let series = requests.map(|Binding { identity, scalar }| {
            let key = (scalar.kind(), identity.name.clone());
            let description = registry.descriptions.entry(key).or_default().clone();
            if let Some(unit) = scalar.required_unit() {
                description
                    .write()
                    .unit
                    .get_or_insert_with(|| unit.to_owned());
            }
            registry.next_metric_id += 1;
            let histogram_index = identity.distribution.then(|| {
                let index = registry.next_histogram_index;
                registry.next_histogram_index += 1;
                index
            });
            let series = Arc::new(Series {
                histogram_index,
                id: registry.next_metric_id,
                name: identity.name.clone(),
                labels: identity.labels.clone(),
                description,
                scalar,
            });
            registry.series.insert(identity, series.clone());
            series
        });
        registry.reserved_batch_bytes = reserved;
        registry.description_bytes = bytes;
        self.shared
            .diagnostics
            .registered_series
            .store(registry.series.len() as u64, Ordering::Relaxed);
        Ok(series)
    }
}

fn metadata_bytes(name: &str, description: &str, unit: Option<&str>) -> usize {
    256usize
        .saturating_add(name.len())
        .saturating_add(description.len())
        .saturating_add(unit.map_or(0, str::len))
}

impl Recorder for SummaryRecorder {
    fn describe_counter(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.describe(MetricKind::Counter, key, unit, description);
    }
    fn describe_gauge(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.describe(MetricKind::Gauge, key, unit, description);
    }
    fn describe_histogram(&self, key: KeyName, unit: Option<Unit>, description: SharedString) {
        self.describe(MetricKind::Histogram, key, unit, description);
    }
    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        self.register_cached(&self.fast.counters, Scalar::counter(), key, |series| {
            Counter::from_arc(self.scalar_handle(series))
        })
        .unwrap_or_else(Counter::noop)
    }
    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        self.register_cached(&self.fast.gauges, Scalar::gauge(), key, |series| {
            Gauge::from_arc(self.scalar_handle(series))
        })
        .unwrap_or_else(Gauge::noop)
    }
    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        self.register_cached(&self.fast.histograms, Scalar::Histogram, key, |series| {
            self.histogram_handle(series)
        })
        .unwrap_or_else(Histogram::noop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics_summary_sink_memory::MemorySink;
    use MetricKind::{Counter, Gauge, Histogram};

    fn cleared<H>(map: &FastMap<H>) -> bool {
        map.0.iter().all(|s| {
            let table = s.0.read();
            table.is_empty() && table.capacity() == 0
        })
    }

    #[test]
    fn fast_cache_does_not_retain_shared_label_storage() {
        let (sink, _) = MemorySink::new(Default::default()).unwrap();
        let (recorder, control) = Builder::for_service("fast", "w")
            .unwrap()
            .build(sink)
            .unwrap();
        let meta = Metadata::new(module_path!(), metrics::Level::INFO, None);
        let mut value = String::with_capacity(64 * 1024);
        value.push('v');
        let labels: Arc<[Label]> = [Label::new("k", value)].into();
        let storage = Arc::downgrade(&labels);
        {
            let key = Key::from_shared_labels("shared", labels);
            let extended = key.with_extra_labels(vec![Label::new("extra", "x")]);
            recorder.register_counter(&key, &meta).increment(1);
            recorder.register_counter(&extended, &meta).increment(1);
        }
        assert_eq!(control.diagnostics().registered_series, 2);
        assert!(storage.upgrade().is_none());
        assert!(control.shutdown_default().unwrap().is_success());
    }

    #[test]
    fn cached_labels_match_permutations_beyond_one_mask() {
        let mk = |labels: Vec<Label>| Key::from_parts("http.requests", labels);
        let mut labels: Vec<_> = (0..65).map(|i| Label::new(format!("k{i}"), "v")).collect();
        let stored = mk(labels.clone());
        labels.reverse();
        assert!(keys_equal_no_alloc(&stored, &mk(labels.clone())));

        // Exercise the last chunk independently of the hash prefilter.
        let flat = stored.labels().as_slice();
        labels[0] = Label::new("k64", "different");
        assert!(!labels_match(flat, &mk(labels.clone())));
        labels[0] = labels[1].clone();
        assert!(!labels_match(flat, &mk(labels)));
    }

    #[test]
    fn fast_cache_clears_on_shutdown() {
        let (sink, _) = MemorySink::new(Default::default()).unwrap();
        let (recorder, control) = Builder::for_service("fast", "w")
            .unwrap()
            .build(sink)
            .unwrap();
        metrics::with_local_recorder(&recorder, || {
            metrics::counter!("c").increment(1);
            metrics::gauge!("g").set(1.0);
            metrics::histogram!("h").record(1.0);
        });
        assert!(!cleared(&recorder.fast.counters));
        assert!(control.shutdown_default().unwrap().is_success());
        assert!(cleared(&recorder.fast.counters));
        assert!(cleared(&recorder.fast.gauges));
        assert!(cleared(&recorder.fast.histograms));
        metrics::with_local_recorder(&recorder, || metrics::counter!("late").increment(1));
        assert!(cleared(&recorder.fast.counters));
    }

    #[test]
    fn bind_group_rejects_duplicates_and_partial_overlap_without_registration() {
        let (sink, _) = MemorySink::new(Default::default()).unwrap();
        let (recorder, control) = Builder::for_service("test", "group")
            .unwrap()
            .build(sink)
            .unwrap();
        for kind in [Counter, Gauge, Histogram] {
            assert_eq!(
                recorder
                    .bind_group([("same", Counter), ("same", kind)])
                    .unwrap_err(),
                RegistrationError::Conflict
            );
        }
        assert_eq!(
            recorder
                .bind_group([("first", Gauge), ("", Histogram)])
                .unwrap_err(),
            RegistrationError::InvalidMetric
        );
        assert_eq!(control.diagnostics().registered_series, 0);

        let group = [("total", Counter), ("current", Gauge), ("size", Histogram)];
        recorder.bind_group(group).unwrap();
        assert!(matches!(
            recorder.bind_group(group).unwrap(),
            [
                MetricHandle::Counter(_),
                MetricHandle::Gauge(_),
                MetricHandle::Histogram(_)
            ]
        ));
        assert_eq!(
            recorder
                .bind_group([("new", Counter), ("current", Gauge)])
                .unwrap_err(),
            RegistrationError::Conflict
        );
        assert_eq!(
            recorder.bind_group([("current", Counter)]).unwrap_err(),
            RegistrationError::Conflict
        );
        assert_eq!(control.diagnostics().registered_series, 3);
        control.shutdown_default().unwrap();
    }
}
