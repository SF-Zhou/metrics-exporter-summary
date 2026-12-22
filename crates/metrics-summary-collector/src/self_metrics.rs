//! Per-collector instruments. No global recorder or request-derived labels.
use super::{Collector, ConfigError};
use metrics_exporter_summary::{metrics, SummaryRecorder};
use std::time::{Duration, Instant};

pub(super) struct Metrics {
    recorder: SummaryRecorder,
    #[cfg(any(feature = "http", feature = "tcp"))]
    requests: metrics::Counter,
    #[cfg(any(feature = "http", feature = "tcp"))]
    received_bytes: metrics::Counter,
    #[cfg(any(feature = "http", feature = "tcp"))]
    request_duration: metrics::Histogram,
    write_duration: metrics::Histogram,
    group_batches: metrics::Histogram,
    group_rows: metrics::Histogram,
    group_wait: metrics::Histogram,
}

pub(super) struct Timer<'a>(&'a metrics::Histogram, Instant);

impl Drop for Timer<'_> {
    fn drop(&mut self) {
        self.0.record(self.1.elapsed().as_nanos() as f64);
    }
}

impl Metrics {
    fn new(recorder: &SummaryRecorder) -> Self {
        metrics::with_local_recorder(recorder, || Self {
            recorder: recorder.clone(),
            #[cfg(any(feature = "http", feature = "tcp"))]
            requests: metrics::counter!("collector.requests"),
            #[cfg(any(feature = "http", feature = "tcp"))]
            received_bytes: metrics::counter!("collector.received_bytes"),
            #[cfg(any(feature = "http", feature = "tcp"))]
            request_duration: metrics::histogram!("collector.request_duration_ns"),
            write_duration: metrics::histogram!("collector.write_duration_ns"),
            group_batches: metrics::histogram!("collector.group_batches"),
            group_rows: metrics::histogram!("collector.group_rows"),
            group_wait: metrics::histogram!("collector.group_wait_ns"),
        })
    }

    #[cfg(any(feature = "http", feature = "tcp"))]
    pub(super) fn request(&self, bytes: usize) -> Timer<'_> {
        self.requests.increment(1);
        self.received_bytes.increment(bytes as u64);
        Timer(&self.request_duration, Instant::now())
    }

    pub(super) fn group(&self, batches: usize, rows: usize, wait: Duration) {
        self.group_batches.record(batches as f64);
        self.group_rows.record(rows as f64);
        self.group_wait.record(wait.as_nanos() as f64);
    }

    pub(super) fn write(&self) -> Timer<'_> {
        Timer(&self.write_duration, Instant::now())
    }
}

// Collector limits are nonzero. Keep ratios exact for large byte budgets.
fn usage(used: usize, capacity: usize) -> f64 {
    ((used as u128 * 10_000) / capacity as u128) as f64
}

impl Collector {
    /// Bind request, group and write instruments to a dedicated recorder once.
    ///
    /// Call before starting listeners. Use a sink independent of this collector
    /// to avoid feedback. Keep the recorder's control handle and call
    /// [`Self::sample_self_metrics`] before each flush and final shutdown.
    /// Returns an error if instruments have already been bound.
    #[cfg_attr(docsrs, doc(cfg(feature = "self-metrics")))]
    pub fn bind_self_metrics(&self, recorder: &SummaryRecorder) -> Result<(), ConfigError> {
        // Register handles only on the winning recorder, even for concurrent binds.
        let mut bound = false;
        self.shared().metrics.get_or_init(|| {
            bound = true;
            Box::new(Metrics::new(recorder))
        });
        if bound {
            Ok(())
        } else {
            Err(ConfigError("self metrics already bound".into()))
        }
    }

    /// Copy delivery counters and queue gauges to the bound recorder.
    ///
    /// Cumulative diagnostics become per-window counter deltas. No error text,
    /// payloads or source labels are exported. Does nothing without a binding.
    #[cfg_attr(docsrs, doc(cfg(feature = "self-metrics")))]
    pub fn sample_self_metrics(&self) {
        let Some(m) = self.shared().metrics.get() else {
            return;
        };
        let d = self.diagnostics();
        let limits = self.config();
        metrics::with_local_recorder(&m.recorder, || {
            metrics::counter!("collector.accepted_batches").absolute(d.accepted_batches);
            metrics::counter!("collector.clickhouse_confirmed_batches")
                .absolute(d.clickhouse_confirmed_batches);
            metrics::counter!("collector.dropped_after_acceptance")
                .absolute(d.dropped_after_acceptance);
            metrics::counter!("collector.retries").absolute(d.retries);
            metrics::counter!("collector.rejected_requests").absolute(d.rejected_requests);
            metrics::counter!("collector.duplicate_requests").absolute(d.duplicate_requests);
            metrics::counter!("collector.inserted_groups").absolute(d.inserted_groups);
            metrics::counter!("collector.inserted_rows").absolute(d.inserted_rows);
            metrics::gauge!("collector.pending_batches").set(d.pending_batches as f64);
            metrics::gauge!("collector.pending_bytes").set(d.pending_bytes as f64);
            metrics::gauge!("collector.retrying_batches").set(d.retrying_batches as f64);
            metrics::gauge!("collector.retrying_bytes").set(d.retrying_bytes as f64);
            metrics::gauge!("collector.oldest_pending_age_ms").set(d.oldest_pending_age_ms as f64);
            metrics::gauge!("collector.dedup_entries").set(d.dedup_entries as f64);
            metrics::gauge!("collector.closing").set(u8::from(d.closing) as f64);
            metrics::gauge!("collector.last_confirmed_unix_ms")
                .set(d.last_confirmed_unix_ms.unwrap_or_default() as f64);
            metrics::gauge!("collector.last_write_error_unix_ms")
                .set(d.last_write_error.map_or(0, |e| e.unix_time_ms) as f64);
            metrics::gauge!("collector.pending_batches_usage_bps")
                .set(usage(d.pending_batches, limits.max_pending_batches));
            metrics::gauge!("collector.pending_bytes_usage_bps")
                .set(usage(d.pending_bytes, limits.max_pending_bytes));
        });
    }
}
