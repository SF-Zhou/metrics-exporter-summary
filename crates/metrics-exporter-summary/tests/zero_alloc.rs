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

#[test]
fn cached_registry_lookups_do_not_flatten_prefixed_labels() {
    use metrics::{Key, Label, Level, Metadata, Recorder};

    let (sink, _) = MemorySink::new(Retention::default()).unwrap();
    let (recorder, control) = Builder::for_service("zero-alloc", "worker")
        .unwrap()
        .build(sink)
        .unwrap();
    let meta = Metadata::new(module_path!(), Level::INFO, Some(module_path!()));
    for count in [2, 7, 8, 10] {
        let labels: Vec<_> = (0..count)
            .map(|i| Label::new(format!("k{i}"), "v"))
            .collect();
        let flat = Key::from_parts("prefixed", labels.clone());
        let _ = recorder.register_counter(&flat, &meta);

        // Only measure the first lookup of each probe. A second lookup could
        // reuse a flat copy created by the first one.
        let mut reversed = labels.clone();
        reversed.reverse();
        let probes = [labels, reversed].map(|mut labels| {
            let suffix = labels.split_off(count / 2);
            Key::from_parts("prefixed", labels).with_extra_labels(suffix)
        });
        reset_violation_count();
        assert_no_alloc(|| {
            for key in &probes {
                recorder.register_counter(key, &meta).increment(1);
            }
        });
        assert_eq!(violation_count(), 0, "label count {count}");
    }
    assert_eq!(control.diagnostics().registered_series, 4);
    assert_eq!(control.diagnostics().registrations_rejected, 0);
    assert!(control.shutdown_default().unwrap().is_success());
}

#[test]
fn cached_registry_lookups_with_many_labels_do_not_allocate() {
    use metrics::{Key, Label, Level, Metadata, Recorder};

    let labels = |n: usize, rev: bool| -> Vec<Label> {
        let it = (0..n).map(|i| Label::new(format!("l{i}"), format!("v{i}")));
        if rev {
            it.rev().collect()
        } else {
            it.collect()
        }
    };
    let (sink, _) = MemorySink::new(Retention::default()).unwrap();
    let (recorder, control) = Builder::new(Source {
        application: "zero-alloc-l1".into(),
        instance: "worker".into(),
        hostname: "host-a".into(),
        attributes: BTreeMap::new(),
    })
    .config(Config {
        collect_interval: None,
        buffer_capacity: 64,
        ..Default::default()
    })
    .build(sink)
    .unwrap();

    let meta = Metadata::new(module_path!(), Level::INFO, Some(module_path!()));
    let (c_ord, c_rev) = (
        Key::from_parts("l1.c", labels(10, false)),
        Key::from_parts("l1.c", labels(10, true)),
    );
    let (g_ord, g_rev) = (
        Key::from_parts("l1.g", labels(10, false)),
        Key::from_parts("l1.g", labels(10, true)),
    );
    let (h_ord, h_rev) = (
        Key::from_parts("l1.h", labels(10, false)),
        Key::from_parts("l1.h", labels(10, true)),
    );
    let mut explicit = labels(8, true);
    explicit.push(Label::new("host", "host-a"));
    let alias_explicit = Key::from_parts("l1.c8", explicit);
    let alias_omitted = Key::from_parts("l1.c8", labels(8, false));

    let run = || {
        let _ = recorder.register_counter(&c_ord, &meta);
        let _ = recorder.register_counter(&c_rev, &meta);
        let _ = recorder.register_gauge(&g_ord, &meta);
        let _ = recorder.register_gauge(&g_rev, &meta);
        let _ = recorder.register_histogram(&h_ord, &meta);
        let _ = recorder.register_histogram(&h_rev, &meta);
        let _ = recorder.register_counter(&alias_omitted, &meta);
        let _ = recorder.register_counter(&alias_explicit, &meta);
        metrics::counter!(
            "l1.mc",
            "l0" => "v0", "l1" => "v1", "l2" => "v2", "l3" => "v3", "l4" => "v4",
            "l5" => "v5", "l6" => "v6", "l7" => "v7", "l8" => "v8", "l9" => "v9"
        )
        .increment(1);
        metrics::gauge!(
            "l1.mg",
            "l0" => "v0", "l1" => "v1", "l2" => "v2", "l3" => "v3", "l4" => "v4",
            "l5" => "v5", "l6" => "v6", "l7" => "v7", "l8" => "v8", "l9" => "v9"
        )
        .set(1.0);
        metrics::histogram!(
            "l1.mh",
            "l0" => "v0", "l1" => "v1", "l2" => "v2", "l3" => "v3", "l4" => "v4",
            "l5" => "v5", "l6" => "v6", "l7" => "v7", "l8" => "v8", "l9" => "v9"
        )
        .record(2.0);
    };

    metrics::with_local_recorder(&recorder, || {
        run();
        reset_violation_count();
        assert_no_alloc(|| {
            for _ in 0..16 {
                run();
            }
        });
        assert_eq!(violation_count(), 0);
    });
    assert_eq!(control.diagnostics().registrations_rejected, 0);
    assert_eq!(control.diagnostics().accepted_histogram_samples, 17);
    assert!(control.shutdown_default().unwrap().is_success());
}
