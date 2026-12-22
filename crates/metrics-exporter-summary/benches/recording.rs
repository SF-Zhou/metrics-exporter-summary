use metrics_exporter_summary::{Builder, Config};
use metrics_summary_sink_memory::{MemorySink, Retention};
use std::time::{Duration, Instant};

fn main() {
    let iterations = std::env::var("SUMMARY_BENCH_SAMPLES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(100_000);
    let compression_blocks =
        std::env::var("SUMMARY_COMPRESSION_BLOCKS").map_or(0, |v| v.parse::<usize>().unwrap());
    let buffer_capacity = Config::default().buffer_capacity;
    let (sink, reader) = MemorySink::new(Retention {
        max_snapshots: 4,
        max_retained_bytes: 64 * 1024 * 1024,
    })
    .unwrap();
    let (recorder, control) = Builder::for_service("benchmark", "local")
        .unwrap()
        .config(Config {
            collect_interval: None,
            compression_blocks,
            ..Config::default()
        })
        .build(sink)
        .unwrap();
    let histogram = metrics::with_local_recorder(&recorder, || metrics::histogram!("latency"));
    let mut latencies = Vec::with_capacity(iterations);
    let started = Instant::now();
    for i in 0..iterations {
        let before = Instant::now();
        histogram.record(((i * 7919) % 10000) as f64 / 1e6);
        latencies.push(before.elapsed().as_nanos());
    }
    let elapsed = started.elapsed();
    let mut full: Vec<_> = latencies
        .iter()
        .copied()
        .skip(buffer_capacity - 1)
        .step_by(buffer_capacity)
        .collect();
    full.sort_unstable();
    if !full.is_empty() {
        println!(
            "compression_blocks={compression_blocks} full_buffer_record_ns p50={} p99={}",
            full[full.len() / 2],
            full[full.len() * 99 / 100]
        );
    }
    latencies.sort_unstable();
    if !latencies.is_empty() {
        println!(
            "samples={iterations} throughput={:.0}/s record_ns p50={} p99={} max={}",
            iterations as f64 / elapsed.as_secs_f64(),
            latencies[iterations / 2],
            latencies[iterations * 99 / 100],
            latencies[iterations - 1]
        );
    }
    let report = control.shutdown(Duration::from_secs(10)).unwrap();
    assert!(report.is_success());
    assert_eq!(
        reader.get(report.target).unwrap().histogram_samples(),
        iterations as u64
    );
    println!("report={report:?} diagnostics={:?}", control.diagnostics());
}
