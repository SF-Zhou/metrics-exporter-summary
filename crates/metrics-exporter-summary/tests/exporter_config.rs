#[cfg(feature = "memory")]
use metrics_exporter_summary::metrics;
use metrics_exporter_summary::ExporterConfig;
#[cfg(any(feature = "memory", feature = "clickhouse"))]
use metrics_exporter_summary::{CompletionBoundary, SinkHandle};
#[cfg(feature = "memory")]
use std::time::Duration;

fn config(sink: &str) -> Result<ExporterConfig, toml::de::Error> {
    toml::from_str(&format!(
        r#"
        application = "checkout"
        instance = "worker"
        [recorder]
        collect_interval = "off"
        [sink]
        {sink}
        "#
    ))
}

#[test]
fn only_enabled_sinks_round_trip_through_toml_and_json_without_logging_credentials() {
    for (enabled, sink) in [
        (cfg!(feature = "memory"), r#"type = "memory""#),
        (
            cfg!(feature = "collector"),
            r#"type = "collector"
        endpoint = "tcp://[::1]:9091""#,
        ),
        (
            cfg!(feature = "collector"),
            r#"type = "collector"
        endpoint = "https://private.example/v1/batches"
        bearer_token = "example-secret"
        ca_file = "collector.pem"
        ack_policy = "clickhouse_confirmed"
        connect_timeout = "250ms"
        request_timeout = "3s"
        max_encoded_bytes = 1024"#,
        ),
        (
            cfg!(feature = "clickhouse"),
            r#"type = "clickhouse"
        endpoint = "https://private.example:8443"
        username = "example-user"
        password = "example-secret"
        ca_file = "database.pem"
        database = "data"
        connect_timeout = "1s"
        request_timeout = "2s"
        async_insert = true
        wait_for_async_insert = false
        async_insert_busy_timeout_ms = 80
        wait_for_async_insert_timeout = 2
        [sink.tables]
        counters = "other_counters""#,
        ),
    ] {
        if !enabled {
            assert!(config(sink).is_err(), "{sink}");
            continue;
        }
        let original = config(sink).unwrap();
        let debug = format!("{original:?}");
        for private in ["example-secret", "example-user", "private.example"] {
            assert!(!debug.contains(private));
        }
        let value = serde_json::to_value(&original).unwrap();
        let json: ExporterConfig = serde_json::from_value(value.clone()).unwrap();
        let toml: ExporterConfig = toml::from_str(&toml::to_string(&original).unwrap()).unwrap();
        for decoded in [json, toml] {
            assert_eq!(serde_json::to_value(decoded).unwrap(), value);
        }
    }
}

#[cfg(feature = "memory")]
#[test]
fn memory_shares_validation_and_keeps_the_configured_history_after_shutdown() {
    let mut config = config("type = 'memory'\nmax_snapshots = 1").unwrap();
    config.attributes.insert("region".into(), "east".into());
    // Both OS hostname discovery and the sink must honor the recorder limits.
    config.application = "a".repeat(1200);
    config.recorder.validation.max_source_field_bytes = 1500;
    config.recorder.validation.max_name_bytes = 512;
    let exporter = config.build().unwrap();
    let SinkHandle::Memory(reader) = exporter.sink_handle else {
        panic!("expected memory sink")
    };
    let name = "m".repeat(300);
    metrics::with_local_recorder(&exporter.recorder, || {
        metrics::counter!(name.clone()).increment(3);
    });
    let first = exporter.control.flush(Duration::from_secs(5)).unwrap();
    assert!(first.is_success());
    let last = exporter.control.shutdown_default().unwrap();
    assert!(last.is_success());
    assert_eq!(last.completion_boundary, CompletionBoundary::LocalPublished);
    assert_eq!(reader.diagnostics().evicted_snapshots, 1);
    let batch = reader.get(last.target).unwrap();
    assert_eq!(&*batch.rows[0].name, name);
    assert_eq!(batch.source.application.len(), 1200);
    assert_eq!(batch.source.attributes["region"], "east");
    assert!(!batch.source.hostname.is_empty());
}

#[cfg(feature = "clickhouse")]
#[test]
fn clickhouse_uses_the_configured_completion_boundary() {
    for (settings, expected) in [
        ("", CompletionBoundary::StorageConfirmed),
        ("async_insert = true", CompletionBoundary::StorageConfirmed),
        (
            "wait_for_async_insert = false",
            CompletionBoundary::StorageConfirmed,
        ),
        (
            "async_insert = true\nwait_for_async_insert = false",
            CompletionBoundary::RemoteAccepted,
        ),
    ] {
        let exporter = config(&format!("type = 'clickhouse'\n{settings}"))
            .unwrap()
            .build()
            .unwrap();
        assert!(matches!(exporter.sink_handle, SinkHandle::ClickHouse));
        // Empty batches need no schema query or network connection.
        let report = exporter.control.shutdown_default().unwrap();
        assert!(report.is_success());
        assert_eq!(report.completion_boundary, expected);
    }
}

#[test]
fn require_an_explicit_destination_and_reject_unrelated_fields() {
    assert!(toml::from_str::<ExporterConfig>("application = 'a'\ninstance = 'i'").is_err());
    for invalid in [
        "",
        "type = 'other'",
        "type = 'collector'\nendpoint = 'tcp://host.example:9091'",
        "type = 'collector'\nendpoint = 'file:///tmp/metrics'",
        "type = 'memory'\nendpoint = 'tcp://127.0.0.1:9091'",
        "type = 'memory'\nmax_snapshot = 4",
        "type = 'clickhouse'\nbearer_token = 'oops'",
        "type = 'collector'",
        "type = 'collector'\nendpoint = 'tcp://127.0.0.1:9091'\nack_policy = 'unknown'",
        "type = 'clickhouse'\nwait_for_async_insert = 0",
    ] {
        assert!(config(invalid).is_err(), "{invalid}");
    }
}

#[cfg(feature = "sinks")]
#[test]
fn validate_settings_before_starting_workers() {
    for invalid in [
        "type = 'memory'\nmax_snapshots = 0",
        "type = 'collector'\nendpoint = 'tcp://127.0.0.1:9091'\nca_file = 'wrong.pem'",
        "type = 'clickhouse'\nca_file = 'wrong.pem'",
        "type = 'collector'\nendpoint = 'tcp://127.0.0.1:9091'\nconnect_timeout = '0s'",
        "type = 'clickhouse'\npassword = 'example-secret'",
        "type = 'clickhouse'\nasync_insert_busy_timeout_ms = 0",
        "type = 'clickhouse'\ntables = { counters = 'distributions' }",
    ] {
        let error = config(invalid)
            .unwrap()
            .build()
            .err()
            .expect("build should fail");
        assert!(!error.to_string().contains("example-secret"));
    }
}
