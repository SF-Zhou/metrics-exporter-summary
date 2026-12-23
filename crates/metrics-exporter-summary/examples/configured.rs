//! Load the same exporter from a TOML file for all three built-in sinks.
use metrics_exporter_summary::{metrics, ExporterConfig};
use std::{error::Error, fs};

fn main() -> Result<(), Box<dyn Error>> {
    let path = std::env::args_os()
        .nth(1)
        .ok_or("pass an exporter TOML file")?;
    let input = fs::read_to_string(path)?;
    // The full TOML parse error may include credentials from the input.
    let config: ExporterConfig = toml::from_str(&input).map_err(|e| {
        let offset = e.span().map_or(0, |span| span.start);
        let line = input.bytes().take(offset).filter(|&c| c == b'\n').count() + 1;
        format!("invalid exporter configuration at line {line}")
    })?;
    let exporter = config.build()?;
    exporter.recorder.install()?;
    metrics::counter!("demo.requests.total").increment(1);
    metrics::histogram!("demo.request.latency_ns").record(1_000_000.0);
    let report = exporter.control.shutdown_default()?;
    if !report.is_success() {
        return Err(format!("delivery failed: {report:?}").into());
    }
    println!("Delivery reached {:?}", report.completion_boundary);
    #[cfg(feature = "memory")]
    if let metrics_exporter_summary::SinkHandle::Memory(reader) = exporter.sink_handle {
        println!("{:#?}", reader.get(report.target)?.rows);
    }
    Ok(())
}
