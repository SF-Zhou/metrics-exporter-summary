#[cfg(feature = "self-metrics")]
mod reporting;

use clap::Parser;
use metrics_summary_collector::{Collector, CollectorConfig, GroupWriter};
use metrics_summary_sink_clickhouse::{ClickHouseBatchWriter, ClickHouseConfig};
use serde::Deserialize;
use std::{
    net::SocketAddr,
    path::PathBuf,
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::oneshot};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Parser)]
#[command(
    version,
    about = "Bounded MessagePack metrics collector with optional TLS termination via a proxy"
)]
struct Args {
    #[arg(long, env = "METRICS_COLLECTOR_CONFIG")]
    config: PathBuf,
    /// Parse and validate configuration without binding the listener.
    #[arg(long)]
    check_config: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    listen: SocketAddr,
    #[serde(default = "default_write_concurrency")]
    write_concurrency: usize,
    #[serde(default = "default_shutdown_timeout_ms")]
    shutdown_timeout_ms: u64,
    #[serde(default)]
    collector: CollectorConfig,
    #[serde(default)]
    clickhouse: DatabaseConfig,
    #[serde(default)]
    self_metrics: SelfMetricsConfig,
}
fn default_write_concurrency() -> usize {
    1
}
fn default_shutdown_timeout_ms() -> u64 {
    30_000
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct SelfMetricsConfig {
    enabled: bool,
    interval_ms: u64,
    instance: String,
}
impl Default for SelfMetricsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_ms: 1_000,
            instance: "collector".into(),
        }
    }
}
#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct DatabaseConfig {
    endpoint: String,
    database: String,
    username: Option<String>,
    ca_file: Option<PathBuf>,
    async_insert: bool,
    connect_timeout_ms: u64,
}
impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:8123".into(),
            database: "metrics_summary".into(),
            username: None,
            ca_file: None,
            async_insert: false,
            connect_timeout_ms: 2000,
        }
    }
}
impl FileConfig {
    fn validate(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.collector.validate()?;
        if self.self_metrics.enabled {
            if !cfg!(feature = "self-metrics") {
                return Err("rebuild with feature self-metrics to enable self-monitoring".into());
            }
            if !(1_000..=86_400_000).contains(&self.self_metrics.interval_ms) {
                return Err("self_metrics.interval_ms must be in 1000..=86400000".into());
            }
            metrics_summary_core::Source::new(env!("CARGO_PKG_NAME"), &self.self_metrics.instance)?;
        }
        if self.write_concurrency == 0
            || self.write_concurrency > 64
            || self.shutdown_timeout_ms == 0
            || self.shutdown_timeout_ms > 3_600_000
        {
            return Err("invalid writer concurrency or shutdown timeout".into());
        }
        Ok(())
    }
    fn database(&self) -> Result<ClickHouseConfig, Box<dyn std::error::Error>> {
        Ok(ClickHouseConfig {
            endpoint: self.clickhouse.endpoint.clone(),
            database: self.clickhouse.database.clone(),
            username: self.clickhouse.username.clone(),
            password: std::env::var("CLICKHOUSE_PASSWORD").ok(),
            tls_ca_pem: self
                .clickhouse
                .ca_file
                .as_ref()
                .map(metrics_summary_sink_clickhouse::read_ca_bundle)
                .transpose()?,
            connect_timeout: Duration::from_millis(self.clickhouse.connect_timeout_ms),
            request_timeout: Duration::from_millis(self.collector.db_write_timeout_ms),
            async_insert: self.clickhouse.async_insert,
            max_group_batches: self.collector.group_max_batches,
            max_group_bytes: self.collector.group_max_bytes,
            max_group_rows: self.collector.group_max_rows,
            max_encoded_bytes: self.collector.group_max_encoded_bytes,
            validation_limits: self.collector.validation.clone(),
            ..Default::default()
        })
    }
}
async fn signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {_ = tokio::signal::ctrl_c()=>{},_ = terminate.recv()=>{}}
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();
    let config: FileConfig = toml::from_str(&std::fs::read_to_string(args.config)?)?;
    config.validate()?;
    let database = config.database()?;
    database.validate()?;
    if args.check_config {
        println!("configuration valid");
        return Ok(());
    }
    let token = std::env::var("METRICS_COLLECTOR_TOKEN").ok();
    if token.is_none() {
        return Err("METRICS_COLLECTOR_TOKEN is required by the service binary".into());
    }
    let listener = TcpListener::bind(config.listen).await?;
    let writers = (0..config.write_concurrency)
        .map(|_| {
            ClickHouseBatchWriter::new(database.clone())
                .map(|writer| Box::new(writer) as Box<dyn GroupWriter>)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let collector = Collector::new(config.collector.clone(), token, writers)?;
    let self_metrics_enabled = config.self_metrics.enabled;
    #[cfg(feature = "self-metrics")]
    let reporter = if self_metrics_enabled {
        Some(reporting::Reporter::start(
            &collector,
            config.self_metrics,
            database,
        )?)
    } else {
        None
    };
    let (stop, stopped) = oneshot::channel();
    tracing::info!(
        listen = %listener.local_addr()?,
        self_metrics = self_metrics_enabled,
        "collector listening"
    );
    let server = collector.serve(listener, async {
        let _ = stopped.await;
    });
    tokio::pin!(server);
    let listener_result = tokio::select! {
        _ = signal() => None,
        result = &mut server => Some(result),
    };
    let _ = stop.send(());
    let shutdown_deadline = Instant::now() + Duration::from_millis(config.shutdown_timeout_ms);
    // Drain accepted batches while active connections wait for their final ACK.
    let finish_listener = async {
        match listener_result {
            Some(result) => result,
            None => server.await,
        }
    };
    let (report, network) = tokio::join!(
        collector.shutdown(shutdown_deadline),
        tokio::time::timeout_at(shutdown_deadline.into(), finish_listener),
    );
    #[cfg(feature = "self-metrics")]
    if let Some(reporter) = reporter {
        reporter.finish(shutdown_deadline).await;
    }
    tracing::info!(report=%serde_json::to_string(&report)?,"collector shutdown");
    match network {
        Ok(result) => result?,
        Err(_) => tracing::warn!("shutdown deadline reached while closing client connections"),
    }
    if !report.drained || report.dropped_after_acceptance > 0 {
        return Err(
            "collector shutdown with unconfirmed or dropped accepted batches; inspect diagnostics"
                .into(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn self_metrics_require_explicit_opt_in() {
        for text in ["", "[self_metrics]", "[self_metrics]\ninterval_ms = 1000"] {
            let text = format!("listen = \"127.0.0.1:9091\"\n{text}");
            let config: FileConfig = toml::from_str(&text).unwrap();
            assert!(!config.self_metrics.enabled);
            assert_eq!(config.self_metrics.interval_ms, 1_000);
        }
    }
}
