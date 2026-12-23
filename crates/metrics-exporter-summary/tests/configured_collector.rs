#![cfg(feature = "collector")]

use axum::{
    body::Bytes,
    http::{header, HeaderMap},
    routing::post,
    Router,
};
use metrics_exporter_summary::{
    metrics, CompletionBoundary, ExporterConfig, MetricValue, SinkHandle,
};
use metrics_summary_protocol::{
    ack, decode_request, encode_ack, AckPolicy, ProtocolLimits, Status, CONTENT_TYPE,
};

#[tokio::test]
async fn configured_collector_sends_the_final_window_and_waits_for_confirmation() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let app = Router::new().route(
        "/v1/batches",
        post(move |headers: HeaderMap, body: Bytes| async move {
            let (batch, policy) = decode_request(&body, &ProtocolLimits::default()).unwrap();
            let response = encode_ack(&ack(Some(batch.id), policy, Status::Ok, "")).unwrap();
            tx.send((headers, batch, policy)).unwrap();
            ([(header::CONTENT_TYPE, CONTENT_TYPE)], response)
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let config: ExporterConfig = toml::from_str(&format!(
        r#"
        application = "demo"
        instance = "worker"
        hostname = "host"
        [recorder]
        collect_interval = "off"
        max_write_attempts = 1
        shutdown_timeout = "5s"
        [sink]
        type = "collector"
        endpoint = "http://{address}/v1/batches"
        bearer_token = "test-token"
        ack_policy = "clickhouse_confirmed"
        "#
    ))
    .unwrap();
    let exporter = config.build().unwrap();
    assert!(matches!(exporter.sink_handle, SinkHandle::Collector));
    metrics::with_local_recorder(&exporter.recorder, || {
        metrics::counter!("requests.total").increment(7);
    });
    let report = tokio::task::spawn_blocking(move || exporter.control.shutdown_default())
        .await
        .unwrap()
        .unwrap();
    server.abort();

    assert!(report.is_success(), "{report:?}");
    assert_eq!(report.written_batches, 1);
    assert_eq!(
        report.completion_boundary,
        CompletionBoundary::StorageConfirmed
    );
    let (headers, batch, policy) = rx.try_recv().unwrap();
    assert_eq!(headers[header::AUTHORIZATION], "Bearer test-token");
    assert_eq!(policy, AckPolicy::ClickHouseConfirmed);
    assert_eq!(batch.id, report.target);
    assert_eq!(batch.source.application, "demo");
    assert_eq!(batch.source.instance, "worker");
    assert_eq!(batch.source.hostname, "host");
    assert_eq!(batch.rows.len(), 1);
    assert_eq!(batch.rows[0].name.as_ref(), "requests.total");
    assert_eq!(
        batch.rows[0].value,
        MetricValue::CounterDelta { delta_value: 7 }
    );
}
