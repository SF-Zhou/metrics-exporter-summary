use crate::{
    diagnostics::add,
    operation::OperationCounts,
    registry::{Series, Shared},
};
use metrics::{CounterFn, GaugeFn, Unit};
use metrics_summary_core::{MetricKind, MetricValue};
use parking_lot::Mutex;
use std::sync::Arc;

#[derive(Default)]
pub(crate) struct CounterState {
    // Retain the logical total for CounterFn::absolute. Only pending is exported.
    total: u64,
    pending: u64,
}

pub(crate) enum Scalar {
    Counter(Mutex<CounterState>),
    Gauge(Mutex<Option<i64>>),
    Histogram,
    Starts(OperationCounts),
    InFlight(OperationCounts),
    Duration,
}

impl Scalar {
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

    pub fn sample(&self) -> Option<MetricValue> {
        match self {
            Self::Counter(state) => Some(MetricValue::CounterDelta {
                delta_value: std::mem::take(&mut state.lock().pending),
            }),
            Self::Gauge(state) => state
                .lock()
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

pub(crate) struct ScalarHandle {
    pub shared: Arc<Shared>,
    pub series: Arc<Series>,
}
impl CounterFn for ScalarHandle {
    fn increment(&self, value: u64) {
        self.update_counter(|_| value);
    }
    fn absolute(&self, value: u64) {
        self.update_counter(|total| value.saturating_sub(total));
    }
}
impl ScalarHandle {
    fn update_counter(&self, increase: impl FnOnce(u64) -> u64) {
        if !self.shared.can_record() {
            return;
        }
        let Scalar::Counter(state) = &self.series.scalar else {
            unreachable!("counter adapter requires a general counter");
        };
        let mut state = state.lock();
        if !self.shared.running() {
            add(&self.shared.diagnostics.closing_rejections, 1);
            return;
        }
        let delta = increase(state.total);
        if let Some(next) = state
            .total
            .checked_add(delta)
            .filter(|_| delta <= i64::MAX as u64 - state.pending)
        {
            state.total = next;
            state.pending += delta;
        } else {
            add(&self.shared.diagnostics.arithmetic_overflows, 1);
        }
    }
    fn update_gauge(&self, value: f64, operation: impl FnOnce(i64, i64) -> Option<i64>) {
        if !self.shared.can_record() {
            return;
        }
        if !value.is_finite() || value.fract() != 0.0 {
            add(&self.shared.diagnostics.invalid_samples, 1);
            return;
        }
        // The exclusive upper bound matters: i64::MAX rounds to 2^63 as f64.
        if value < i64::MIN as f64 || value >= -(i64::MIN as f64) {
            add(&self.shared.diagnostics.arithmetic_overflows, 1);
            return;
        }
        let value = value as i64;
        let Scalar::Gauge(state) = &self.series.scalar else {
            unreachable!("gauge adapter requires a general gauge");
        };
        let mut current = state.lock();
        if !self.shared.running() {
            add(&self.shared.diagnostics.closing_rejections, 1);
            return;
        }
        if let Some(next) = operation(current.unwrap_or(0), value) {
            *current = Some(next);
        } else {
            add(&self.shared.diagnostics.arithmetic_overflows, 1);
        }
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
