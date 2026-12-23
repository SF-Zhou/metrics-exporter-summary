//! Best-effort telemetry for the service binary. Only this thread waits on
//! recorder flushes, so a slow ClickHouse cannot stall ingestion or ACKs.
use super::SelfMetricsConfig;
use metrics_exporter_summary::{Builder, Clock, Config, Control, SystemClock};
use metrics_summary_collector::Collector;
use metrics_summary_sink_clickhouse::{ClickHouseConfig, ClickHouseSink};
use std::{
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

const TIMEOUT: Duration = Duration::from_secs(1);

fn sink_config(database: ClickHouseConfig) -> ClickHouseConfig {
    // Share the destination and insert mode. Self-metrics have their own batch limits.
    ClickHouseConfig {
        endpoint: database.endpoint,
        database: database.database,
        username: database.username,
        password: database.password,
        tls_ca_pem: database.tls_ca_pem,
        tables: database.tables,
        async_insert: database.async_insert,
        wait_for_async_insert: database.wait_for_async_insert,
        async_insert_busy_timeout_ms: database.async_insert_busy_timeout_ms,
        wait_for_async_insert_timeout: database.wait_for_async_insert_timeout,
        connect_timeout: database.connect_timeout.min(TIMEOUT),
        request_timeout: database.request_timeout.min(TIMEOUT),
        ..Default::default()
    }
}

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
        let sink = ClickHouseSink::new(sink_config(database))?;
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
    let mut healthy = true;
    loop {
        let final_deadline = match stop.recv_timeout(SystemClock.time_until_next_interval(interval))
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
        // A timed-out write can finish late. Judge the current window by its
        // own outcome even if an earlier report never reached this thread.
        let success = result.is_ok_and(|report| report.target_succeeded);
        if healthy && !success {
            tracing::warn!("self-metrics export failed or timed out");
        } else if !healthy && success {
            tracing::info!("self-metrics export recovered");
        }
        healthy = success;
        if final_deadline.is_some() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn self_metrics_follow_insert_settings_and_keep_their_own_deadline() {
        for async_insert in [false, true] {
            let config = sink_config(ClickHouseConfig {
                async_insert,
                wait_for_async_insert: false,
                async_insert_busy_timeout_ms: Some(80),
                wait_for_async_insert_timeout: Some(2),
                ..Default::default()
            });
            assert_eq!(config.async_insert, async_insert);
            assert!(!config.wait_for_async_insert);
            assert_eq!(config.async_insert_busy_timeout_ms, Some(80));
            assert_eq!(config.wait_for_async_insert_timeout, Some(2));
            assert_eq!(config.request_timeout, TIMEOUT);
        }
    }
}
