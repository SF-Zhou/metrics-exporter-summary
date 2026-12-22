//! Per-collector instruments. No global recorder or request-derived labels.
use super::{Collector, ConfigError};
use metrics_exporter_summary::{
    metrics, MetricHandle, MetricKind, RegistrationError, SummaryRecorder,
};
use std::time::{Duration, Instant};

// Keep each instrument's name, kind and feature gate in one place. Bind the
// entire schema once so a failed registration never leaves a partial reporter.
macro_rules! collector_metrics {
    ($($(#[$attr:meta])* $name:ident: $kind:ident),* $(,)?) => {
        pub(super) struct Metrics {
            $($(#[$attr])* $name: metrics::$kind,)*
        }

        impl Metrics {
            fn new(recorder: &SummaryRecorder) -> Result<Self, RegistrationError> {
                let mut handles = recorder.bind_group([
                    $($(#[$attr])* (concat!("collector.", stringify!($name)), MetricKind::$kind),)*
                ])?.into_iter();
                Ok(Self {
                    $($(#[$attr])* $name: match handles.next() {
                        Some(MetricHandle::$kind(handle)) => handle,
                        _ => unreachable!("bound handles follow registration order and kind"),
                    },)*
                })
            }
        }
    };
}

collector_metrics! {
    requests: Counter,
    #[cfg(any(feature = "http", feature = "tcp"))]
    received_bytes: Counter,
    #[cfg(any(feature = "http", feature = "tcp"))]
    request_duration_ns: Histogram,
    write_duration_ns: Histogram,
    group_batches: Histogram,
    group_rows: Histogram,
    group_wait_ns: Histogram,
    accepted_batches: Counter,
    clickhouse_confirmed_batches: Counter,
    dropped_after_acceptance: Counter,
    retries: Counter,
    rejected_requests: Counter,
    duplicate_requests: Counter,
    inserted_groups: Counter,
    inserted_rows: Counter,
    pending_batches: Gauge,
    pending_bytes: Gauge,
    retrying_batches: Gauge,
    retrying_bytes: Gauge,
    oldest_pending_age_ms: Gauge,
    dedup_entries: Gauge,
    closing: Gauge,
    last_confirmed_unix_ms: Gauge,
    last_write_error_unix_ms: Gauge,
    pending_batches_usage_bps: Gauge,
    pending_bytes_usage_bps: Gauge,
}

pub(super) struct Timer<'a>(&'a metrics::Histogram, Instant);

impl Drop for Timer<'_> {
    fn drop(&mut self) {
        self.0.record(self.1.elapsed().as_nanos() as f64);
    }
}

impl Metrics {
    #[cfg(any(feature = "http", feature = "tcp"))]
    pub(super) fn request(&self, bytes: usize) -> Timer<'_> {
        self.received_bytes.increment(bytes as u64);
        Timer(&self.request_duration_ns, Instant::now())
    }

    pub(super) fn group(&self, batches: usize, rows: usize, wait: Duration) {
        self.group_batches.record(batches as f64);
        self.group_rows.record(rows as f64);
        self.group_wait_ns.record(wait.as_nanos() as f64);
    }

    pub(super) fn write(&self) -> Timer<'_> {
        Timer(&self.write_duration_ns, Instant::now())
    }
}

// Collector limits are nonzero. Keep ratios exact for large byte budgets.
fn usage(used: usize, capacity: usize) -> f64 {
    ((used as u128 * 10_000) / capacity as u128) as f64
}

impl Collector {
    /// Bind all self-monitoring instruments to a dedicated recorder once.
    ///
    /// Call before starting listeners. Use a sink independent of this collector
    /// to avoid feedback. Keep the recorder's control handle and call
    /// [`Self::sample_self_metrics`] before each flush and final shutdown.
    /// Returns an error for a duplicate bind or if registration fails. A failed
    /// registration leaves the collector available for another recorder.
    #[cfg_attr(docsrs, doc(cfg(feature = "self-metrics")))]
    pub fn bind_self_metrics(&self, recorder: &SummaryRecorder) -> Result<(), ConfigError> {
        // Register handles only on the winning recorder, even for concurrent binds.
        let mut bound = false;
        self.shared().metrics.get_or_try_init(|| {
            bound = true;
            Metrics::new(recorder)
                .map(Box::new)
                .map_err(|e| ConfigError(format!("self metrics registration failed: {e}")))
        })?;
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
        m.requests.absolute(
            d.accepted_batches
                .saturating_add(d.duplicate_requests)
                .saturating_add(d.rejected_requests),
        );
        m.accepted_batches.absolute(d.accepted_batches);
        m.clickhouse_confirmed_batches
            .absolute(d.clickhouse_confirmed_batches);
        m.dropped_after_acceptance
            .absolute(d.dropped_after_acceptance);
        m.retries.absolute(d.retries);
        m.rejected_requests.absolute(d.rejected_requests);
        m.duplicate_requests.absolute(d.duplicate_requests);
        m.inserted_groups.absolute(d.inserted_groups);
        m.inserted_rows.absolute(d.inserted_rows);
        m.pending_batches.set(d.pending_batches as f64);
        m.pending_bytes.set(d.pending_bytes as f64);
        m.retrying_batches.set(d.retrying_batches as f64);
        m.retrying_bytes.set(d.retrying_bytes as f64);
        m.oldest_pending_age_ms.set(d.oldest_pending_age_ms as f64);
        m.dedup_entries.set(d.dedup_entries as f64);
        m.closing.set(u8::from(d.closing) as f64);
        m.last_confirmed_unix_ms
            .set(d.last_confirmed_unix_ms.unwrap_or_default() as f64);
        m.last_write_error_unix_ms
            .set(d.last_write_error.map_or(0, |e| e.unix_time_ms) as f64);
        m.pending_batches_usage_bps
            .set(usage(d.pending_batches, limits.max_pending_batches));
        m.pending_bytes_usage_bps
            .set(usage(d.pending_bytes, limits.max_pending_bytes));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics_exporter_summary::{Builder, Config, MetricValue};
    use metrics_summary_sink_clickhouse::ClickHouseBatchWriter;
    use metrics_summary_sink_memory::MemorySink;

    #[tokio::test]
    async fn failed_binding_is_atomic_and_allows_another_recorder() {
        let collector = Collector::new(
            Default::default(),
            None,
            vec![Box::new(
                ClickHouseBatchWriter::new(Default::default()).unwrap(),
            )],
        )
        .unwrap();
        let monitoring = |max_series| {
            let (sink, reader) = MemorySink::new(Default::default()).unwrap();
            let (recorder, control) = Builder::for_service("test", "collector")
                .unwrap()
                .config(Config {
                    max_series,
                    collect_interval: None,
                    ..Default::default()
                })
                .build(sink)
                .unwrap();
            (recorder, control, reader)
        };
        let count = if cfg!(any(feature = "http", feature = "tcp")) {
            26
        } else {
            24
        };
        let (small, control, _) = monitoring(count - 1);
        let err = collector.bind_self_metrics(&small).unwrap_err();
        assert!(err.0.contains("capacity"));
        assert_eq!(control.diagnostics().registered_series, 0);
        control.shutdown_default().unwrap();
        let err = collector.bind_self_metrics(&small).unwrap_err();
        assert!(err.0.contains("closed"));

        let (recorder, control, reader) = monitoring(count);
        collector.bind_self_metrics(&recorder).unwrap();
        assert_eq!(control.diagnostics().registered_series, count as u64);
        collector.record_rejection();
        collector.sample_self_metrics();
        collector.sample_self_metrics();
        assert!(
            collector
                .shutdown(Instant::now() + Duration::from_secs(3))
                .await
                .drained
        );
        let last = reader
            .get(control.shutdown_default().unwrap().target)
            .unwrap();
        let requests = last
            .rows
            .iter()
            .find(|row| row.name.as_ref() == "collector.requests")
            .unwrap();
        assert_eq!(requests.value, MetricValue::CounterDelta { delta_value: 1 });
    }
}
