use crate::{
    BuildError, Builder, BuiltSink, Config, Control, SinkFactory, Source, SummaryRecorder,
    ValidationLimits,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// A service identity, recorder settings and exactly one destination.
///
/// Deserialize this directly or embed it in your application's Serde configuration.
/// Use the default [`SinkConfig`] for a choice of built-in destinations or supply
/// your own [`SinkFactory`] as `ExporterConfig<MyConfig>`. In either case, the
/// factory's configuration determines the shape of the `sink` table. For
/// example, `ExporterConfig<Retention>` takes memory settings without a `type`
/// tag and returns a `SnapshotReader` directly in [`Exporter::sink_handle`].
///
/// Serialization includes any credentials. Keep the output private and avoid
/// logging parser errors that quote input lines.
///
/// ```
/// # #[cfg(feature = "memory")]
/// # {
/// use metrics_exporter_summary::{metrics, ExporterConfig, SinkHandle};
///
/// let config: ExporterConfig = toml::from_str(r#"
///     application = "checkout"
///     instance = "worker-1"
///     [recorder]
///     collect_interval = "off"
///     [sink]
///     type = "memory"
///     max_snapshots = 8
/// "#)?;
/// let exporter = config.build()?;
/// metrics::with_local_recorder(&exporter.recorder, || {
///     metrics::counter!("orders").increment(1);
/// });
/// let report = exporter.control.shutdown_default()?;
/// assert!(report.is_success());
/// let SinkHandle::Memory(reader) = exporter.sink_handle else { unreachable!() };
/// let batch = reader.get(report.target)?;
/// assert_eq!(batch.rows.len(), 1);
/// # }
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExporterConfig<S = SinkConfig> {
    /// Service name.
    pub application: String,
    /// Identity of this running process or replica.
    pub instance: String,
    /// Host name. If omitted, the OS host name is discovered at build time.
    pub hostname: Option<String>,
    /// Additional source metadata, separate from metric labels.
    #[serde(default)]
    pub attributes: BTreeMap<String, String>,
    /// Collection, resource and retry settings. Defaults to [`Config::default`].
    #[serde(default)]
    pub recorder: Config,
    /// Configuration for the destination.
    pub sink: S,
}

/// Handles returned by [`ExporterConfig::build`]. No global recorder is installed.
pub struct Exporter<H = SinkHandle> {
    /// Install globally or use with [`metrics::with_local_recorder`].
    pub recorder: SummaryRecorder,
    /// Keep this handle to flush, inspect diagnostics and shut down explicitly.
    pub control: Control,
    /// The application-side [`SinkFactory::Handle`] returned by the destination.
    pub sink_handle: H,
}

impl<S: SinkFactory> ExporterConfig<S> {
    /// Builds the destination with the recorder's validation limits, then starts
    /// the recorder's workers. Built-in sinks read configured CA files here and
    /// defer network I/O to the writer.
    pub fn build(self) -> Result<Exporter<S::Handle>, BuildError> {
        let source = Source {
            application: self.application,
            instance: self.instance,
            hostname: match self.hostname {
                Some(hostname) => hostname,
                None => Source::discover_hostname().map_err(|e| BuildError(e.to_string()))?,
            },
            attributes: self.attributes,
        };
        let (sink, sink_handle) = self
            .sink
            .build(&self.recorder.validation)
            .map_err(|e| BuildError(format!("invalid sink: {e}")))?;
        let (recorder, control) = Builder::new(source)
            .config(self.recorder)
            .build_boxed(sink)?;
        Ok(Exporter {
            recorder,
            control,
            sink_handle,
        })
    }
}

/// Built-in destinations selected by `sink.type`. Each feature enables the
/// corresponding variant. Enable `sinks` for all three.
///
/// The matching [`SinkHandle`] is returned to the application.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
#[non_exhaustive]
pub enum SinkConfig {
    /// Publish to a bounded local history.
    #[cfg(feature = "memory")]
    Memory(crate::Retention),
    /// Send immutable batches over HTTP(S) or framed TCP.
    #[cfg(feature = "collector")]
    Collector(crate::RemoteConfig),
    /// Insert directly into ClickHouse over HTTP(S).
    #[cfg(feature = "clickhouse")]
    ClickHouse(crate::ClickHouseConfig),
}

/// Application-side handle for a destination selected with [`SinkConfig`].
#[non_exhaustive]
pub enum SinkHandle {
    /// History remains readable after the writer has shut down.
    #[cfg(feature = "memory")]
    Memory(crate::SnapshotReader),
    /// Delivery to a remote collector.
    #[cfg(feature = "collector")]
    Collector,
    /// Direct delivery to ClickHouse.
    #[cfg(feature = "clickhouse")]
    ClickHouse,
}

impl SinkFactory for SinkConfig {
    type Handle = SinkHandle;
    type Error = BuildError;

    fn build(self, _validation: &ValidationLimits) -> Result<BuiltSink<SinkHandle>, BuildError> {
        match self {
            #[cfg(feature = "memory")]
            Self::Memory(config) => config
                .build(_validation)
                .map(|(sink, reader)| (sink, SinkHandle::Memory(reader)))
                .map_err(|e| BuildError(format!("memory: {e}"))),
            #[cfg(feature = "collector")]
            Self::Collector(config) => config
                .build(_validation)
                .map(|(sink, ())| (sink, SinkHandle::Collector))
                .map_err(|e| BuildError(format!("collector: {e}"))),
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(config) => config
                .build(_validation)
                .map(|(sink, ())| (sink, SinkHandle::ClickHouse))
                .map_err(|e| BuildError(format!("clickhouse: {e}"))),
        }
    }
}
