#[cfg(feature = "self-metrics")]
mod reporting;

use clap::Parser;
use metrics_summary_collector::{Collector, CollectorConfig, GroupWriter};
use metrics_summary_sink_clickhouse::{ClickHouseBatchWriter, ClickHouseConfig};
use serde::Deserialize;
use std::{
    env::{self, VarError},
    net::SocketAddr,
    path::{Path, PathBuf},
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
    bearer_token: Option<String>,
    #[serde(default = "default_network_threads")]
    network_threads: usize,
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
fn available_cpus() -> usize {
    std::thread::available_parallelism().map_or(2, usize::from)
}
fn default_network_threads() -> usize {
    available_cpus().min(16)
}
fn default_write_concurrency() -> usize {
    available_cpus().min(8)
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
    password: Option<String>,
    ca_file: Option<PathBuf>,
    async_insert: bool,
    wait_for_async_insert: bool,
    async_insert_busy_timeout_ms: Option<u32>,
    wait_for_async_insert_timeout: Option<u32>,
    connect_timeout_ms: u64,
}
impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:8123".into(),
            database: "metrics_summary".into(),
            username: None,
            password: None,
            ca_file: None,
            async_insert: false,
            wait_for_async_insert: true,
            async_insert_busy_timeout_ms: None,
            wait_for_async_insert_timeout: None,
            connect_timeout_ms: 2000,
        }
    }
}

fn apply_credential_override(
    variable: &str,
    key: &str,
    value: &mut Option<String>,
) -> Result<(), String> {
    let credential = match env::var(variable) {
        Ok(credential) => credential,
        Err(VarError::NotPresent) => return Ok(()),
        Err(VarError::NotUnicode(_)) => return Err(format!("{variable} must be valid UTF-8")),
    };
    if value.is_some() {
        tracing::warn!(
            variable,
            key,
            "environment variable overrides TOML credential"
        );
    } else {
        tracing::info!(variable, key, "using credential from environment");
    }
    *value = Some(credential);
    Ok(())
}

impl FileConfig {
    fn load(path: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        let input = std::fs::read_to_string(path)?;
        let mut config: Self = toml::from_str(&input).map_err(|error| {
            // TOML errors can include the entire file or quote rejected values.
            let message = error.message();
            let reason = if message.starts_with("unknown field `")
                || message.starts_with("missing field `")
            {
                message
            } else {
                "invalid syntax or field type"
            };
            let offset = error.span().map_or(0, |span| span.start);
            let line = input.bytes().take(offset).filter(|&c| c == b'\n').count() + 1;
            format!("invalid TOML configuration at line {line}: {reason}")
        })?;
        apply_credential_override(
            "METRICS_COLLECTOR_TOKEN",
            "bearer_token",
            &mut config.bearer_token,
        )?;
        apply_credential_override(
            "CLICKHOUSE_PASSWORD",
            "clickhouse.password",
            &mut config.clickhouse.password,
        )?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.collector.validate()?;
        if let Some(token) = &self.bearer_token {
            Collector::validate_bearer_token(token)?;
        }
        if !(1..=64).contains(&self.network_threads) {
            return Err("network_threads must be in 1..=64".into());
        }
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
            password: self.clickhouse.password.clone(),
            tls_ca_pem: self
                .clickhouse
                .ca_file
                .as_ref()
                .map(metrics_summary_sink_clickhouse::read_ca_bundle)
                .transpose()?,
            connect_timeout: Duration::from_millis(self.clickhouse.connect_timeout_ms),
            request_timeout: Duration::from_millis(self.collector.db_write_timeout_ms),
            async_insert: self.clickhouse.async_insert,
            wait_for_async_insert: self.clickhouse.wait_for_async_insert,
            async_insert_busy_timeout_ms: self.clickhouse.async_insert_busy_timeout_ms,
            wait_for_async_insert_timeout: self.clickhouse.wait_for_async_insert_timeout,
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
fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();
    let mut config = FileConfig::load(&args.config)?;
    config.validate()?;
    let database = config.database()?;
    database.validate()?;
    if !database.confirms_storage() {
        if !config.collector.allow_enqueued {
            return Err(
                "wait_for_async_insert = false requires collector.allow_enqueued = true".into(),
            );
        }
        tracing::warn!(
            "wait_for_async_insert = false disables ClickHouseConfirmed ACKs. Later ClickHouse flush failures are invisible to the collector"
        );
    }
    if args.check_config {
        println!("configuration valid");
        return Ok(());
    }
    let token = config.bearer_token.take().ok_or(
        "set bearer_token in the configuration or METRICS_COLLECTOR_TOKEN in the environment",
    )?;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.network_threads)
        .enable_all()
        .build()?
        .block_on(run(config, database, token))
}

async fn run(
    config: FileConfig,
    database: ClickHouseConfig,
    token: String,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind(config.listen).await?;
    let writers = (0..config.write_concurrency)
        .map(|_| {
            ClickHouseBatchWriter::new(database.clone())
                .map(|writer| Box::new(writer) as Box<dyn GroupWriter>)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let collector = Collector::new(config.collector, Some(token), writers)?;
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
        network_threads = config.network_threads,
        write_concurrency = config.write_concurrency,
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
    fn worker_counts_default_to_bounded_parallelism_and_can_be_set_independently() {
        let defaults: FileConfig = toml::from_str("listen = '127.0.0.1:9091'").unwrap();
        let cpus = available_cpus();
        assert_eq!(defaults.network_threads, cpus.min(16));
        assert_eq!(defaults.write_concurrency, cpus.min(8));

        let custom: FileConfig =
            toml::from_str("listen = '127.0.0.1:9091'\nnetwork_threads = 3\nwrite_concurrency = 5")
                .unwrap();
        custom.validate().unwrap();
        assert_eq!((custom.network_threads, custom.write_concurrency), (3, 5));
    }

    #[test]
    fn deployment_template_matches_collector_limits() {
        let template = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../deploy/collector/collector.toml");
        // Published crates do not include the workspace deployment directory.
        if template.is_file() {
            let config: FileConfig =
                toml::from_str(&std::fs::read_to_string(template).unwrap()).unwrap();
            config.validate().unwrap();
            assert_eq!(
                serde_json::to_value(config.collector).unwrap(),
                serde_json::to_value(CollectorConfig::default()).unwrap()
            );
        }
    }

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
