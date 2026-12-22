use crate::{
    diagnostics::add,
    operation::OperationCounts,
    registry::{Series, Shared},
};
use metrics::{CounterFn, GaugeFn, Unit};
use metrics_summary_core::{MetricKind, MetricValue};
use parking_lot::Mutex;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

// Bit 63 marks sticky transition into `Mutex`-serialized slow/closed mode.
const COUNTER_SEALED: u64 = 1 << 63;
// While `slow.total <= FAST_TOTAL_LIMIT` and `pending <= i64::MAX`,
// `slow.total + pending <= u64::MAX` holds unconditionally on the fast path.
const FAST_TOTAL_LIMIT: u64 = u64::MAX - (i64::MAX as u64);

// `0` = unset, `u64::MAX` = sealed into `Mutex` slow mode, and `1..u64::MAX`
// encodes `(i64::MIN + 1)..=(i64::MAX - 1)` via sign-bit flip.
const GAUGE_UNSET: u64 = 0;
const GAUGE_SEALED: u64 = u64::MAX;
const SIGN_BIT: u64 = 1 << 63;

pub(crate) enum Scalar {
    Counter(AtomicCounter),
    Gauge(AtomicGauge),
    Histogram,
    Starts(OperationCounts),
    InFlight(OperationCounts),
    Duration,
}

impl Scalar {
    pub fn counter() -> Self {
        Self::Counter(AtomicCounter::new())
    }

    pub fn gauge() -> Self {
        Self::Gauge(AtomicGauge::new())
    }

    pub fn kind(&self) -> MetricKind {
        match self {
            Self::Counter(_) | Self::Starts(_) => MetricKind::Counter,
            Self::Gauge(_) | Self::InFlight(_) => MetricKind::Gauge,
            Self::Histogram | Self::Duration => MetricKind::Histogram,
        }
    }

    pub fn required_unit(&self) -> Option<&'static str> {
        match self {
            Self::Starts(_) | Self::InFlight(_) => Some(Unit::Count.as_str()),
            Self::Duration => Some(Unit::Nanoseconds.as_str()),
            _ => None,
        }
    }

    pub fn seal_on_failure(&self) {
        match self {
            Self::Counter(counter) => counter.seal_locked(&mut counter.slow.lock()),
            Self::Gauge(gauge) => gauge.seal_locked(&mut gauge.slow.lock()),
            _ => {}
        }
    }

    pub fn sample(&self, closing: bool) -> Option<MetricValue> {
        match self {
            Self::Counter(counter) => Some(MetricValue::CounterDelta {
                delta_value: counter.sample(closing),
            }),
            Self::Gauge(gauge) => gauge
                .sample(closing)
                .map(|current_value| MetricValue::GaugeSnapshot { current_value }),
            Self::Starts(counts) => Some(MetricValue::CounterDelta {
                delta_value: counts.drain_starts(),
            }),
            Self::InFlight(counts) => Some(MetricValue::GaugeSnapshot {
                current_value: counts.in_flight(),
            }),
            Self::Histogram | Self::Duration => None,
        }
    }
}

#[derive(Default)]
struct CounterSlow {
    // Retain the logical total for CounterFn::absolute. Only pending is exported.
    total: u64,
    pending: u64,
}

pub(crate) struct AtomicCounter {
    pending: AtomicU64,
    slow: Mutex<CounterSlow>,
}

impl AtomicCounter {
    fn new() -> Self {
        Self {
            pending: AtomicU64::new(0),
            slow: Mutex::default(),
        }
    }

    fn seal_locked(&self, slow: &mut CounterSlow) {
        if self.pending.load(Ordering::Relaxed) != COUNTER_SEALED {
            let drained = self.pending.swap(COUNTER_SEALED, Ordering::AcqRel);
            debug_assert_eq!(drained & COUNTER_SEALED, 0);
            debug_assert_eq!(slow.pending, 0);
            slow.total += drained;
            slow.pending = drained;
        }
    }

    fn increment(&self, value: u64, shared: &Shared) {
        if !shared.can_record() {
            return;
        }
        let mut cur = self.pending.load(Ordering::Acquire);
        while cur != COUNTER_SEALED && value <= (i64::MAX as u64) - cur {
            if value == 0 {
                return;
            }
            match self.pending.compare_exchange_weak(
                cur,
                cur + value,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
        self.update_slow(shared, |_| value);
    }

    fn absolute(&self, value: u64, shared: &Shared) {
        if shared.can_record() {
            self.update_slow(shared, |total| value.saturating_sub(total));
        }
    }

    #[cold]
    fn update_slow(&self, shared: &Shared, increase: impl FnOnce(u64) -> u64) {
        let mut slow = self.slow.lock();
        if !shared.running() {
            add(&shared.diagnostics.closing_rejections, 1);
            return;
        }
        self.seal_locked(&mut slow);
        let delta = increase(slow.total);
        if let Some(next) = slow
            .total
            .checked_add(delta)
            .filter(|_| delta <= i64::MAX as u64 - slow.pending)
        {
            slow.total = next;
            slow.pending += delta;
        } else {
            add(&shared.diagnostics.arithmetic_overflows, 1);
        }
    }

    fn sample(&self, closing: bool) -> u64 {
        let mut slow = self.slow.lock();
        if closing {
            self.seal_locked(&mut slow);
        }
        // Even if delivery later fails, drained increments never enter another window.
        if self.pending.load(Ordering::Relaxed) == COUNTER_SEALED {
            return std::mem::take(&mut slow.pending);
        }
        // Seal inside the same CAS that drains `pending` once `total` passes
        // `FAST_TOTAL_LIMIT`, so producers never append unguarded past `u64::MAX`.
        let delta = self
            .pending
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                debug_assert_eq!(cur & COUNTER_SEALED, 0);
                Some(if slow.total + cur > FAST_TOTAL_LIMIT {
                    COUNTER_SEALED
                } else {
                    0
                })
            })
            .expect("closure always returns Some");
        slow.total += delta;
        delta
    }
}

#[inline]
fn encode_gauge(value: i64) -> Option<u64> {
    let raw = (value as u64) ^ SIGN_BIT;
    (raw != GAUGE_UNSET && raw != GAUGE_SEALED).then_some(raw)
}

#[inline]
fn decode_gauge(raw: u64) -> Option<i64> {
    debug_assert_ne!(raw, GAUGE_SEALED);
    (raw != GAUGE_UNSET).then_some((raw ^ SIGN_BIT) as i64)
}

pub(crate) struct AtomicGauge {
    word: AtomicU64,
    slow: Mutex<Option<i64>>,
}

impl AtomicGauge {
    fn new() -> Self {
        Self {
            word: AtomicU64::new(GAUGE_UNSET),
            slow: Mutex::new(None),
        }
    }

    fn seal_locked(&self, slow: &mut Option<i64>) {
        if self.word.load(Ordering::Relaxed) != GAUGE_SEALED {
            let raw = self.word.swap(GAUGE_SEALED, Ordering::AcqRel);
            debug_assert_ne!(raw, GAUGE_SEALED);
            *slow = decode_gauge(raw);
        }
    }

    fn update(&self, value: f64, op: fn(i64, i64) -> Option<i64>, shared: &Shared) {
        if !shared.can_record() {
            return;
        }
        if !value.is_finite() || value.fract() != 0.0 {
            add(&shared.diagnostics.invalid_samples, 1);
            return;
        }
        // The exclusive upper bound matters: i64::MAX rounds to 2^63 as f64.
        if value < i64::MIN as f64 || value >= -(i64::MIN as f64) {
            add(&shared.diagnostics.arithmetic_overflows, 1);
            return;
        }
        let value = value as i64;
        let mut cur = self.word.load(Ordering::Acquire);
        while cur != GAUGE_SEALED {
            let Some(next) = op(decode_gauge(cur).unwrap_or(0), value) else {
                break;
            };
            let Some(next_raw) = encode_gauge(next) else {
                break;
            };
            if next_raw == cur {
                return;
            }
            match self.word.compare_exchange_weak(
                cur,
                next_raw,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
        self.update_slow(value, op, shared);
    }

    #[cold]
    fn update_slow(&self, value: i64, op: fn(i64, i64) -> Option<i64>, shared: &Shared) {
        let mut slow = self.slow.lock();
        if !shared.running() {
            add(&shared.diagnostics.closing_rejections, 1);
            return;
        }
        self.seal_locked(&mut slow);
        if let Some(next) = op(slow.unwrap_or(0), value) {
            *slow = Some(next);
        } else {
            add(&shared.diagnostics.arithmetic_overflows, 1);
        }
    }

    fn sample(&self, closing: bool) -> Option<i64> {
        if closing {
            let mut slow = self.slow.lock();
            self.seal_locked(&mut slow);
            return *slow;
        }
        let raw = self.word.load(Ordering::Acquire);
        if raw != GAUGE_SEALED {
            decode_gauge(raw)
        } else {
            *self.slow.lock()
        }
    }
}

pub(crate) struct ScalarHandle {
    pub shared: Arc<Shared>,
    pub series: Arc<Series>,
}
impl CounterFn for ScalarHandle {
    fn increment(&self, value: u64) {
        let Scalar::Counter(counter) = &self.series.scalar else {
            unreachable!("counter adapter requires a general counter");
        };
        counter.increment(value, &self.shared);
    }
    fn absolute(&self, value: u64) {
        let Scalar::Counter(counter) = &self.series.scalar else {
            unreachable!("counter adapter requires a general counter");
        };
        counter.absolute(value, &self.shared);
    }
}
impl ScalarHandle {
    fn update_gauge(&self, value: f64, op: fn(i64, i64) -> Option<i64>) {
        let Scalar::Gauge(gauge) = &self.series.scalar else {
            unreachable!("gauge adapter requires a general gauge");
        };
        gauge.update(value, op, &self.shared);
    }
}
impl GaugeFn for ScalarHandle {
    fn increment(&self, value: f64) {
        self.update_gauge(value, i64::checked_add);
    }
    fn decrement(&self, value: f64) {
        self.update_gauge(value, i64::checked_sub);
    }
    fn set(&self, value: f64) {
        self.update_gauge(value, |_, b| Some(b));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gauge_encoding_roundtrips_fast_bounds_and_reserves_endpoints() {
        assert_eq!(decode_gauge(GAUGE_UNSET), None);
        for value in [i64::MIN + 1, -1, 0, 1, i64::MAX - 1] {
            let encoded = encode_gauge(value).expect("in-range fast value");
            assert_ne!(encoded, GAUGE_UNSET);
            assert_ne!(encoded, GAUGE_SEALED);
            assert_eq!(decode_gauge(encoded), Some(value));
        }
        assert_eq!(encode_gauge(i64::MIN), None);
        assert_eq!(encode_gauge(i64::MAX), None);
    }

    #[test]
    fn failed_sampler_seals_fast_paths_before_closed() {
        use crate::{Builder, Clock, Config, ControlError, Lifecycle};
        use metrics_summary_sink_memory::{MemorySink, Retention};
        use std::{sync::atomic::AtomicBool, time::Duration};

        struct FailClock(AtomicBool);
        impl Clock for FailClock {
            fn unix_nanos(&self) -> i64 {
                assert!(!self.0.load(Ordering::Relaxed), "injected sampler error");
                1
            }
        }

        let clock = Arc::new(FailClock(AtomicBool::new(false)));
        let (sink, _) = MemorySink::new(Retention::default()).unwrap();
        let (recorder, control) = Builder::for_service("test", "worker")
            .unwrap()
            .clock(clock.clone())
            .config(Config {
                collect_interval: None,
                ..Default::default()
            })
            .build(sink)
            .unwrap();
        metrics::with_local_recorder(&recorder, || {
            metrics::counter!("counter").increment(0);
            metrics::gauge!("gauge").set(1.);
        });
        let series: Vec<_> = recorder
            .shared
            .registry
            .lock()
            .series
            .values()
            .cloned()
            .collect();
        assert_eq!(series.len(), 2);
        clock.0.store(true, Ordering::Relaxed);
        assert!(matches!(
            control.flush(Duration::from_secs(5)),
            Err(ControlError::WorkerFailed)
        ));
        assert_eq!(control.lifecycle(), Lifecycle::Closed);
        for entry in series {
            match &entry.scalar {
                Scalar::Counter(c) => assert_eq!(c.pending.load(Ordering::Relaxed), COUNTER_SEALED),
                Scalar::Gauge(g) => assert_eq!(g.word.load(Ordering::Relaxed), GAUGE_SEALED),
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn shutdown_and_last_control_drop_do_not_wait_for_scalar_locks() {
        use crate::{control::ControlError, registry::CLOSED, Builder, Config};
        use metrics_summary_sink_memory::{MemorySink, Retention};
        use std::{
            sync::mpsc,
            thread,
            time::{Duration, Instant},
        };

        let setup_blocked = |initial| {
            let (sink, reader) = MemorySink::new(Retention::default()).unwrap();
            let (recorder, control) = Builder::for_service("shutdown", "scalar")
                .unwrap()
                .config(Config {
                    collect_interval: None,
                    ..Default::default()
                })
                .build(sink)
                .unwrap();
            let counter = metrics::with_local_recorder(&recorder, || {
                let c = metrics::counter!("blocked");
                c.absolute(initial);
                c
            });
            let series = recorder
                .shared
                .registry
                .lock()
                .series
                .values()
                .next()
                .unwrap()
                .clone();
            (recorder, control, reader, counter, series)
        };

        // Timeout returns promptly while a producer holds the slow lock, and the
        // background final collection still drains once the lock is released.
        let (_, control, reader, counter, series) = setup_blocked(7);
        let Scalar::Counter(inner) = &series.scalar else {
            unreachable!();
        };
        let guard = inner.slow.lock();
        let (tx, rx) = mpsc::channel();
        let closer = control.clone();
        let waiter = thread::spawn(move || tx.send(closer.shutdown(Duration::ZERO)).unwrap());
        assert!(matches!(
            rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            Err(ControlError::Timeout { .. })
        ));
        drop(guard);
        waiter.join().unwrap();

        let report = control.shutdown_default().unwrap();
        assert!(report.is_success());
        counter.increment(1);
        assert_eq!(control.diagnostics().closing_rejections, 1);
        assert_eq!(
            reader.get(report.target).unwrap().rows[0].value,
            MetricValue::CounterDelta { delta_value: 7 }
        );

        // Last-handle drop also stays nonblocking while a scalar lock is held.
        let (recorder, control, reader, _, series) = setup_blocked(11);
        let Scalar::Counter(inner) = &series.scalar else {
            unreachable!();
        };
        let guard = inner.slow.lock();
        let (tx, rx) = mpsc::channel();
        let dropper = thread::spawn(move || {
            drop(control);
            tx.send(()).unwrap();
        });
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(guard);
        dropper.join().unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while recorder.shared.lifecycle.load(Ordering::Acquire) != CLOSED {
            assert!(Instant::now() < deadline, "background cleanup timed out");
            thread::yield_now();
        }
        assert_eq!(
            reader.latest().unwrap().rows[0].value,
            MetricValue::CounterDelta { delta_value: 11 }
        );
    }
}
