//! Measure one complete request lifetime, including recurring histogram work.

use metrics_exporter_summary::{metrics, Builder, Config, MetricValue};
use metrics_summary_sink_memory::{MemorySink, Retention};
use std::{hint::black_box, sync::Barrier, thread, time::Instant};

#[derive(Clone)]
struct Handles {
    starts: metrics::Counter,
    active: metrics::Gauge,
    duration: metrics::Histogram,
}

impl Handles {
    fn request(&self) {
        self.starts.increment(1);
        self.active.increment(1.0);
        let start = Instant::now();
        black_box(());
        let elapsed = start.elapsed();
        self.active.decrement(1.0);
        self.duration.record(elapsed.as_nanos() as f64);
    }
}

fn measure(threads: usize, requests: usize, run: impl Fn() + Sync) -> f64 {
    let barrier = Barrier::new(threads + 1);
    thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                run(); // Exclude initial TLS registration and shard creation.
                barrier.wait();
                barrier.wait();
                for _ in 0..requests {
                    run();
                }
                barrier.wait();
            });
        }
        barrier.wait();
        let start = Instant::now();
        barrier.wait();
        barrier.wait();
        (threads * requests) as f64 / start.elapsed().as_secs_f64()
    })
}

fn main() {
    let requests = std::env::var("SUMMARY_BENCH_SAMPLES")
        .map_or(100_000, |value| value.parse::<usize>().unwrap());
    for threads in [1, 8] {
        let (sink, reader) = MemorySink::new(Retention::default()).unwrap();
        let (recorder, control) = Builder::for_service("benchmark", "local")
            .unwrap()
            .config(Config {
                collect_interval: None,
                ..Config::default()
            })
            .build(sink)
            .unwrap();
        let handles = metrics::with_local_recorder(&recorder, || Handles {
            starts: metrics::counter!("facade.total"),
            active: metrics::gauge!("facade.in_flight"),
            duration: metrics::histogram!("facade.duration"),
        });
        let operation = recorder.operation("native", []).unwrap();
        let cloned = measure(threads, requests, || black_box(handles.clone()).request());
        let borrowed = measure(threads, requests, || black_box(&handles).request());
        let native = measure(threads, requests, || {
            let _guard = black_box(&operation).start();
            black_box(());
        });
        let report = control.shutdown_default().unwrap();
        assert!(report.is_success(), "{report:?}");
        let batch = reader.get(report.target).unwrap();
        assert_eq!(batch.rows.len(), 6);
        for row in &batch.rows {
            let expected = (threads * (requests + 1)) as u64
                * if row.name.starts_with("facade.") {
                    2
                } else {
                    1
                };
            match row.value {
                MetricValue::CounterDelta { delta_value } => assert_eq!(delta_value, expected),
                MetricValue::GaugeSnapshot { current_value } => assert_eq!(current_value, 0),
                MetricValue::HistogramSummary { count, .. } => assert_eq!(count, expected),
            }
        }
        println!("threads={threads} requests_per_thread={requests} cloned={cloned:.0}/s borrowed={borrowed:.0}/s native={native:.0}/s");
    }
}
