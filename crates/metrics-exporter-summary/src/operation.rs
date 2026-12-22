use crate::{diagnostics::add, histogram::HistogramHandle, registry::Shared};
use metrics::HistogramFn;
use parking_lot::Mutex;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Instant,
};

/// A failed registration of an operation or a group of instruments.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RegistrationError {
    /// The name, unit or labels violate the configured validation limits.
    #[error("invalid metric name, unit or labels")]
    InvalidMetric,
    /// The series already has a different instrument, owner or unit.
    #[error("conflicting metric registration or unit")]
    Conflict,
    /// The series, row, batch or description budget is exhausted.
    #[error("metric registration exceeds recorder capacity")]
    Capacity,
    /// The recorder has stopped accepting registrations.
    #[error("recorder admission has closed")]
    Closed,
    /// Instrumentation is disabled on the recorder's background threads.
    #[error("recorder instrumentation is suppressed on this thread")]
    Suppressed,
}

/// Reusable metrics for one bounded operation name and set of labels.
///
/// Bind once with [`SummaryRecorder::operation`](crate::SummaryRecorder::operation).
/// Share by reference across requests, including through application state.
pub struct OperationMetrics {
    pub(crate) counts: OperationCounts,
    pub(crate) duration: HistogramHandle,
}

impl OperationMetrics {
    /// Counts one start and tracks it until the returned guard drops.
    ///
    /// Bind the guard to a local variable across the measured work. A guard can
    /// move between threads, including while its async task is suspended.
    /// Once admission closes, new guards are inert.
    pub fn start(&self) -> OperationGuard<'_> {
        let shared = &self.duration.shared;
        let started = self
            .counts
            .enter(shared)
            .map(|stripe| (stripe, Instant::now()));
        OperationGuard {
            duration: &self.duration,
            started,
        }
    }
}

/// On drop, releases one in-flight operation and records its elapsed nanoseconds.
///
/// This also runs on unwinding and async cancellation. Finish all guards before
/// shutdown so the final collection includes their durations.
#[must_use = "keep the guard alive for the duration of the operation"]
pub struct OperationGuard<'a> {
    duration: &'a HistogramHandle,
    started: Option<(&'a Mutex<Counts>, Instant)>,
}

impl Drop for OperationGuard<'_> {
    fn drop(&mut self) {
        if let Some((stripe, started)) = self.started {
            let elapsed = started.elapsed();
            // Return to the originating stripe, even on a different OS thread.
            // Release the lock before histogram recording can touch the registry.
            stripe.lock().in_flight -= 1;
            self.duration.record(elapsed.as_nanos() as f64);
        }
    }
}

const STRIPES: usize = 16;
// Partition the Int64 export range too, so every admitted update fits the sum
// without a global atomic reservation on every request.
const STRIPE_LIMIT: u64 = i64::MAX as u64 / STRIPES as u64;
static NEXT_STRIPE: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static STRIPE: usize = NEXT_STRIPE.fetch_add(1, Ordering::Relaxed) % STRIPES;
}

#[derive(Default)]
struct Counts {
    starts: u64,
    in_flight: u64,
}

#[repr(align(128))]
#[derive(Default)]
struct Stripe(Mutex<Counts>);

#[derive(Clone)]
pub(crate) struct OperationCounts {
    stripes: Arc<[Stripe; STRIPES]>,
}

impl Default for OperationCounts {
    fn default() -> Self {
        // Allocate directly on the heap, even on small application thread stacks.
        let stripes: Arc<[_]> = (0..STRIPES).map(|_| Stripe::default()).collect();
        Self {
            stripes: stripes
                .try_into()
                .unwrap_or_else(|_| unreachable!("one counter per stripe")),
        }
    }
}

impl OperationCounts {
    fn enter(&self, shared: &Shared) -> Option<&Mutex<Counts>> {
        if !shared.can_record() {
            return None;
        }
        let stripe = &self.stripes[STRIPE.with(|&index| index)].0;
        let mut counts = stripe.lock();
        // Synchronize with the final drain, including callers that saw Running
        // before shutdown but had to wait for this stripe.
        if !shared.running() {
            add(&shared.diagnostics.closing_rejections, 1);
            return None;
        }
        if counts.starts == STRIPE_LIMIT || counts.in_flight == STRIPE_LIMIT {
            add(&shared.diagnostics.arithmetic_overflows, 1);
            return None;
        }
        counts.starts += 1;
        counts.in_flight += 1;
        Some(stripe)
    }

    pub fn drain_starts(&self) -> u64 {
        self.stripes
            .iter()
            .map(|stripe| std::mem::take(&mut stripe.0.lock().starts))
            .sum()
    }

    pub fn in_flight(&self) -> i64 {
        // Hold all stripes very briefly for an exact point sample. Only the
        // sampler takes multiple locks, in index order. Producers take just one.
        let counts = self.stripes.each_ref().map(|stripe| stripe.0.lock());
        counts.iter().map(|counts| counts.in_flight as i64).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{registry, Builder, Config};
    use metrics_summary_sink_memory::{MemorySink, Retention};

    #[test]
    fn rejected_starts_leave_no_active_guard_or_duration() {
        let (sink, _) = MemorySink::new(Retention::default()).unwrap();
        let (recorder, control) = Builder::for_service("test", "instance")
            .unwrap()
            .config(Config {
                collect_interval: None,
                ..Default::default()
            })
            .build(sink)
            .unwrap();
        let op = recorder.operation("read", []).unwrap();

        std::thread::scope(|scope| {
            scope.spawn(|| {
                registry::suppress();
                assert!(matches!(
                    recorder.operation("write", []),
                    Err(RegistrationError::Suppressed)
                ));
                drop(op.start());
            });
        });
        assert_eq!(op.counts.drain_starts(), 0);

        let stripe = &op.counts.stripes[STRIPE.with(|&index| index)].0;
        stripe.lock().starts = STRIPE_LIMIT;
        drop(op.start());
        assert_eq!(op.counts.in_flight(), 0);
        assert_eq!(op.counts.drain_starts(), STRIPE_LIMIT);

        stripe.lock().in_flight = STRIPE_LIMIT;
        drop(op.start());
        assert_eq!(op.counts.in_flight(), STRIPE_LIMIT as i64);
        assert_eq!(op.counts.drain_starts(), 0);

        let diagnostics = control.diagnostics();
        assert_eq!(diagnostics.arithmetic_overflows, 2);
        assert_eq!(diagnostics.accepted_histogram_samples, 0);
        assert_eq!(diagnostics.registrations_rejected, 0);
        assert!(control.shutdown_default().unwrap().is_success());
    }
}
