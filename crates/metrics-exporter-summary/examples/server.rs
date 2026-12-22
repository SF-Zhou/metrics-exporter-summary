//! A runnable HTTP service with periodic metric collection and graceful shutdown.
//!
//! cargo run -p metrics-exporter-summary --example server
//! curl http://127.0.0.1:3000/work
//! curl http://127.0.0.1:3000/metrics     # latest JSON snapshot; wait for collection
//! curl http://127.0.0.1:3000/diagnostics
//!
//! Optional environment: SERVER_ADDR, METRICS_INSTANCE, POD_NAME.
//! MemorySink makes the example self-contained. A service exporting to a collector
//! can pass a configured RemoteSink to the same Builder instead.

use axum::{
    extract::State,
    http::{header, StatusCode},
    response::IntoResponse,
    routing::get,
    Router,
};
use metrics_exporter_summary::{Builder, Config, Control, OperationMetrics, ValidationLimits};
use metrics_summary_sink_memory::{MemorySink, Retention, SnapshotReader};
use std::{error::Error, net::SocketAddr, sync::Arc, time::Duration};

struct AppState {
    metrics: OperationMetrics,
    snapshots: SnapshotReader,
    control: Control,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<(), Box<dyn Error>> {
    let address: SocketAddr = std::env::var("SERVER_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:3000".to_owned())
        .parse()?;
    let instance = std::env::var("METRICS_INSTANCE")
        .unwrap_or_else(|_| format!("server-{}", std::process::id()));
    let pod = std::env::var("POD_NAME").unwrap_or_default();
    let listener = tokio::net::TcpListener::bind(address).await?;
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    let config = Config {
        // Two seconds makes the demo easy to observe; the library default is 10s.
        collect_interval: Some(Duration::from_secs(2)),
        max_series: 1_000,
        // Capacity for up to 200 recording threads × 1,000 histogram series.
        // This is an admission limit; the example itself uses four Tokio workers.
        max_shards: 200_000,
        validation: ValidationLimits {
            max_rows: 1_000,
            ..ValidationLimits::default()
        },
        // Queued and in-flight batches share both limits.
        queue_max_batches: 8,
        queue_max_bytes: 64 * 1024 * 1024,
        shutdown_timeout: Duration::from_secs(35),
        ..Config::default()
    };
    let (sink, snapshots) = MemorySink::with_validation_limits(
        Retention {
            max_snapshots: 60,
            max_retained_bytes: 64 * 1024 * 1024,
        },
        config.validation.clone(),
    )?;
    let (recorder, control) = Builder::for_service("server-example", instance)?
        .config(config)
        .build(sink)?;

    // Validate and bind the complete group before starting the service. Keep
    // route names bounded and share the group by reference across requests.
    let metrics =
        recorder.operation("server.requests", [("pod", pod.as_str()), ("tag", "work")])?;
    // Optional for libraries that report through the metrics facade.
    recorder.install()?;
    let state = Arc::new(AppState {
        metrics,
        snapshots: snapshots.clone(),
        control: control.clone(),
    });
    let app = Router::new()
        .route("/work", get(work))
        .route("/metrics", get(latest_metrics))
        .route("/diagnostics", get(diagnostics))
        .with_state(state);

    let shutdown_signal = async move {
        let interrupt = async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("cannot wait for Ctrl-C: {error}");
            }
        };
        #[cfg(unix)]
        tokio::select! {
            () = interrupt => {},
            _ = terminate.recv() => {},
        }
        #[cfg(not(unix))]
        interrupt.await;
        eprintln!("stopping HTTP admission; waiting for active requests");
    };

    println!("listening on http://{}", listener.local_addr()?);
    let server_result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal)
        .await;

    // The server has drained its handlers. Stop/join any other producer tasks here.
    // shutdown collects the final window and waits for the writer, so a separate
    // flush is unnecessary. Control waits are blocking: keep them off Tokio workers.
    let shutdown_control = control.clone();
    let report = tokio::task::spawn_blocking(move || shutdown_control.shutdown_default()).await??;
    eprintln!("metrics shutdown: {report:?}");
    eprintln!("metrics diagnostics: {:?}", control.diagnostics());
    if let Some(error) = control.last_write_error() {
        eprintln!("last metrics write error: {error:?}");
    }
    if !report.is_success() {
        return Err("metrics shutdown completed with delivery losses".into());
    }
    // MemorySink confirms LocalPublished. RemoteSink's configured ACK policy
    // determines whether the same report confirms collector acceptance or storage.
    println!(
        "final snapshot: {}",
        serde_json::to_string(snapshots.get(report.target)?.as_ref())?
    );
    server_result?;
    Ok(())
}

async fn work(State(state): State<Arc<AppState>>) -> &'static str {
    // The borrowed guard also finishes instrumentation on cancellation.
    let _request = state.metrics.start();
    // Replace this with the application's asynchronous work.
    tokio::time::sleep(Duration::from_millis(50)).await;
    "ok\n"
}

async fn latest_metrics(
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    // Reading a snapshot never flushes or changes collection boundaries.
    let batch = state.snapshots.latest().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "No snapshot yet; wait for the first collection.\n".to_owned(),
        )
    })?;
    let json = serde_json::to_string(batch.as_ref())
        .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    Ok(([(header::CONTENT_TYPE, "application/json")], json))
}

async fn diagnostics(State(state): State<Arc<AppState>>) -> String {
    // Inspect exporter health out of band; these endpoints do not record metrics.
    format!(
        "{:#?}\nlast_write_error: {:?}\n",
        state.control.diagnostics(),
        state.control.last_write_error()
    )
}
