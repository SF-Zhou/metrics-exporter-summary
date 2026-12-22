//! `assert_no_alloc::AllocDisabler` tracks allocator calls strictly per thread via TLS,
//! preventing background `summary-sampler` and `summary-writer` startup allocations from
//! interfering with the test thread. Workspace config disables `disable_release` and enables
//! `warn_debug` / `warn_release` so the guard stays active in both debug and `--release` runs.

use assert_no_alloc::{assert_no_alloc, reset_violation_count, violation_count, AllocDisabler};
use metrics_exporter_summary::{metrics, Builder, Config};
use metrics_summary_core::Source;
use metrics_summary_sink_memory::{MemorySink, Retention};
use std::{collections::BTreeMap, time::Duration};

#[global_allocator]
static GLOBAL: AllocDisabler = AllocDisabler;

#[test]
fn histogram_buffered_record_performs_zero_heap_allocations() {
    let source = Source {
        application: "zero-alloc-hist".into(),
        instance: "worker".into(),
        hostname: "host-a".into(),
        attributes: BTreeMap::new(),
    };
    let (sink, reader) = MemorySink::new(Retention::default()).unwrap();
    let (recorder, control) = Builder::new(source)
        .config(Config {
            collect_interval: None,
            buffer_capacity: 64,
            ..Default::default()
        })
        .build(sink)
        .unwrap();

    let (first, second) = metrics::with_local_recorder(&recorder, || {
        let h1 = metrics::histogram!(
            "zero.alloc.hist.h1",
            "l0" => "v0", "l1" => "v1", "l2" => "v2", "l3" => "v3", "l4" => "v4",
            "l5" => "v5", "l6" => "v6", "l7" => "v7", "l8" => "v8", "l9" => "v9"
        );
        let h2 = metrics::histogram!("zero.alloc.hist.h2", "op" => "put");
        h1.record(2.0);
        h2.record(3.0);
        (h1, h2)
    });

    // Steady-state record below `buffer_capacity` after shard creation and buffer reserve
    // must allocate zero bytes on cached histogram handles.
    reset_violation_count();
    assert_no_alloc(|| {
        for _ in 0..16 {
            first.record(2.0);
            second.record(3.0);
        }
    });
    let violations = violation_count();
    assert_eq!(
        violations, 0,
        "expected zero heap allocations on steady-state histogram record, got {violations} allocator calls"
    );

    assert_eq!(control.diagnostics().registrations_rejected, 0);
    assert_eq!(control.diagnostics().accepted_histogram_samples, 34);
    let report = control.shutdown(Duration::from_secs(10)).unwrap();
    assert!(report.is_success());
    let batch = reader.get(report.target).unwrap();
    assert_eq!(batch.histogram_samples(), 34);
}

#[test]
fn allocator_guard_detects_heap_allocations() {
    reset_violation_count();
    assert_no_alloc(|| {
        let _ = std::hint::black_box(Box::new(1u8));
    });
    assert!(
        violation_count() > 0,
        "expected assert_no_alloc guard to catch heap allocations in both debug and release builds"
    );
}

#[test]
fn prebound_operation_guard_does_not_allocate_below_compression_threshold() {
    let (sink, _) = MemorySink::new(Retention::default()).unwrap();
    let (recorder, control) = Builder::for_service("zero-alloc", "worker")
        .unwrap()
        .config(Config {
            collect_interval: None,
            ..Default::default()
        })
        .build(sink)
        .unwrap();
    let op = recorder.operation("rpc", [("tag", "read")]).unwrap();
    drop(op.start());
    reset_violation_count();
    assert_no_alloc(|| {
        for _ in 0..16 {
            drop(op.start());
        }
    });
    assert_eq!(violation_count(), 0);
    assert_eq!(control.diagnostics().accepted_histogram_samples, 17);
    assert!(control.shutdown_default().unwrap().is_success());
}

#[test]
fn cached_scalar_handles_do_not_allocate() {
    let (sink, reader) = MemorySink::new(Retention::default()).unwrap();
    let (recorder, control) = Builder::for_service("zero-alloc", "worker")
        .unwrap()
        .config(Config {
            collect_interval: None,
            ..Default::default()
        })
        .build(sink)
        .unwrap();
    let (counter, gauge) = metrics::with_local_recorder(&recorder, || {
        (
            metrics::counter!("scalar.c", "op" => "put"),
            metrics::gauge!("scalar.g", "op" => "put"),
        )
    });
    counter.increment(1);
    gauge.set(1.0);
    reset_violation_count();
    assert_no_alloc(|| {
        for i in 0..64u64 {
            counter.increment(1);
            counter.increment(0);
            gauge.set((i & 3) as f64);
            gauge.increment(1.0);
            gauge.decrement(1.0);
            gauge.set(1.0);
        }
    });
    assert_eq!(violation_count(), 0);
    let report = control.shutdown_default().unwrap();
    assert!(report.is_success());
    let rows = &reader.get(report.target).unwrap().rows;
    assert_eq!(
        rows[0].value,
        metrics_exporter_summary::MetricValue::CounterDelta { delta_value: 65 }
    );
    assert_eq!(
        rows[1].value,
        metrics_exporter_summary::MetricValue::GaugeSnapshot { current_value: 1 }
    );
}
