// This test uses only the exporter, serde and toml, just like a downstream crate.
use metrics_exporter_summary::{
    metrics, Batch, BuiltSink, CompletionBoundary, ExporterConfig, Sink, SinkFactory,
    ValidationLimits, WriteError,
};
use serde::{Deserialize, Serialize};
use std::{
    sync::{mpsc, Arc},
    time::Instant,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChannelConfig {
    topic: String,
}

struct Channel {
    topic: String,
    tx: mpsc::Sender<Arc<Batch>>,
}

impl SinkFactory for ChannelConfig {
    type Handle = mpsc::Receiver<Arc<Batch>>;
    type Error = &'static str;

    fn build(self, validation: &ValidationLimits) -> Result<BuiltSink<Self::Handle>, Self::Error> {
        if self.topic.len() > validation.max_name_bytes {
            return Err("topic too long");
        }
        let (tx, rx) = mpsc::channel();
        Ok((
            Box::new(Channel {
                topic: self.topic,
                tx,
            }),
            rx,
        ))
    }
}

impl Sink for Channel {
    fn completion_boundary(&self) -> CompletionBoundary {
        CompletionBoundary::Custom(self.topic.clone())
    }

    fn write(&mut self, batch: Arc<Batch>, _: Instant) -> Result<(), WriteError> {
        self.tx.send(batch).unwrap();
        Ok(())
    }

    fn flush(&mut self, _: Instant) -> Result<(), WriteError> {
        Ok(())
    }
}

#[test]
fn custom_config_controls_its_own_schema_and_typed_handle() {
    let config: ExporterConfig<ChannelConfig> = toml::from_str(
        r#"
        application = "app"
        instance = "worker"
        hostname = "test"
        [recorder]
        collect_interval = "off"
        [recorder.validation]
        max_name_bytes = 6
        [sink]
        topic = "orders"
    "#,
    )
    .unwrap();
    let serialized = toml::to_string(&config).unwrap();
    let mut invalid: ExporterConfig<ChannelConfig> = toml::from_str(&serialized).unwrap();
    invalid.sink.topic.push('s');
    assert!(invalid
        .build()
        .err()
        .unwrap()
        .to_string()
        .contains("topic too long"));

    let exporter = config.build().unwrap();
    metrics::with_local_recorder(&exporter.recorder, || {
        metrics::counter!("total").increment(3);
    });
    let report = exporter.control.shutdown_default().unwrap();
    assert!(report.is_success());
    assert_eq!(
        report.completion_boundary,
        CompletionBoundary::Custom("orders".into())
    );
    let batch = exporter.sink_handle.try_recv().unwrap();
    assert_eq!(batch.id, report.target);
    assert_eq!(&*batch.rows[0].name, "total");
}
