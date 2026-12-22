//! Best-effort telemetry for the service binary. Only this thread waits on
//! recorder flushes, so a slow ClickHouse cannot stall ingestion or ACKs.
use super::SelfMetricsConfig;
use metrics_exporter_summary::{Builder, Config, Control};
use metrics_summary_collector::Collector;
use metrics_summary_sink_clickhouse::{ClickHouseConfig, ClickHouseSink};
use std::{
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

const TIMEOUT: Duration = Duration::from_secs(1);

pub(super) struct Reporter {
    stop: mpsc::Sender<Instant>,
    finished: oneshot::Receiver<()>,
}

impl Reporter {
    pub(super) fn start(
        collector: &Collector,
        config: SelfMetricsConfig,
        database: ClickHouseConfig,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        // Share connection settings, not the business queue or its admission limits.
        let sink = ClickHouseSink::new(ClickHouseConfig {
            endpoint: database.endpoint,
            database: database.database,
            username: database.username,
            password: database.password,
            tls_ca_pem: database.tls_ca_pem,
            tables: database.tables,
            // The recorder already batches a full interval. Waiting for another
            // server-side batch per table could exhaust the export deadline.
            async_insert: false,
            connect_timeout: database.connect_timeout.min(TIMEOUT),
            request_timeout: database.request_timeout.min(TIMEOUT),
            ..Default::default()
        })?;
        let (recorder, control) = Builder::for_service(env!("CARGO_PKG_NAME"), config.instance)?
            .config(Config {
                collect_interval: None,
                max_series: 64,
                max_shards: 512,
                max_write_attempts: 1,
                queue_max_batches: 2,
                write_timeout: TIMEOUT,
                retry_deadline: TIMEOUT,
                shutdown_timeout: TIMEOUT,
                ..Config::default()
            })
            .build(sink)?;
        collector.bind_self_metrics(&recorder)?;
        let interval = Duration::from_millis(config.interval_ms);
        let collector = collector.clone();
        let (stop, rx) = mpsc::channel();
        let (tx, finished) = oneshot::channel();
        thread::Builder::new()
            .name("collector-self-metrics".into())
            .spawn(move || {
                run(&collector, control, rx, interval);
                let _ = tx.send(());
            })?;
        Ok(Self { stop, finished })
    }

    pub(super) async fn finish(self, deadline: Instant) {
        let until = deadline.min(Instant::now() + TIMEOUT);
        if self.stop.send(until).is_err() {
            tracing::warn!("self-metrics worker stopped early");
        } else if !matches!(
            tokio::time::timeout_at(until.into(), self.finished).await,
            Ok(Ok(()))
        ) {
            tracing::warn!("self-metrics shutdown did not complete before the deadline");
        }
    }
}

fn run(collector: &Collector, control: Control, stop: mpsc::Receiver<Instant>, interval: Duration) {
    let mut next = Instant::now() + interval;
    let mut previous_losses = (0, 0, 0, 0);
    let mut healthy = true;
    loop {
        let final_deadline = match stop.recv_timeout(next.saturating_duration_since(Instant::now()))
        {
            Ok(deadline) => Some(deadline),
            Err(mpsc::RecvTimeoutError::Timeout) => None,
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        };
        collector.sample_self_metrics();
        let result = match final_deadline {
            Some(deadline) => control.shutdown(deadline.saturating_duration_since(Instant::now())),
            None => control.flush(TIMEOUT),
        };
        // A flush report includes earlier windows. Only count new failures.
        let success = result.is_ok_and(|report| {
            let losses = (
                report.failed_batches,
                report.dropped_batches,
                report.dropped_rows,
                report.dropped_histogram_samples,
            );
            let clean = losses == previous_losses && report.sink_flush_error.is_none();
            previous_losses = losses;
            clean
        });
        if healthy && !success {
            tracing::warn!("self-metrics export failed or timed out");
        } else if !healthy && success {
            tracing::info!("self-metrics export recovered");
        }
        healthy = success;
        if final_deadline.is_some() {
            return;
        }
        next += interval;
        if next <= Instant::now() {
            next = Instant::now() + interval;
        }
    }
}
