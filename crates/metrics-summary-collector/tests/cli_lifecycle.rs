#![cfg(unix)]
use metrics_summary_core::{Batch, BatchId, Source};
use metrics_summary_protocol::{decode_ack, encode_request, AckPolicy, ProtocolLimits, Status};
use std::{collections::BTreeMap, net::TcpListener, time::Duration};
use uuid::Uuid;
#[path = "support/collector_process.rs"]
mod collector_process;
use collector_process::{Process, TOKEN};

fn launch(address: std::net::SocketAddr) -> Process {
    Process::launch(
        &format!(
            r#"
            listen = "{address}"
            shutdown_timeout_ms = 3000
            [collector]
            group_max_delay_ms = 5000
            [clickhouse]
            endpoint = "http://127.0.0.1:1"
        "#
        ),
        Some(TOKEN),
        None,
    )
}

fn empty_batch_request(
    client: &reqwest::Client,
    base: &str,
    policy: AckPolicy,
) -> (BatchId, reqwest::RequestBuilder) {
    let batch = Batch::from(metrics_summary_core::BatchData {
        model_version: 1,
        id: BatchId {
            source_session_id: Uuid::new_v4(),
            sequence: 1,
        },
        source: Source {
            application: "lifecycle".into(),
            instance: "test".into(),
            hostname: "test-host".into(),
            attributes: BTreeMap::new(),
        },
        timestamp: 1_790_000_001_123_456_789,
        duration_ns: 1_000_000_000,
        rows: vec![],
    });
    let encoded = encode_request(&batch, policy, &ProtocolLimits::default()).unwrap();
    let request = client
        .post(format!("{base}/v1/batches"))
        .bearer_auth(TOKEN)
        .header("content-type", metrics_summary_protocol::CONTENT_TYPE)
        .body(encoded);
    (batch.id, request)
}

async fn until(mut condition: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn sigterm_drains_confirmed_ack_and_exits_successfully() {
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    drop(reservation);
    let mut process = launch(address);
    let client = reqwest::Client::new();
    let base = format!("http://{address}");
    until(async || {
        client
            .get(format!("{base}/readyz"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
    })
    .await;
    let (id, request) = empty_batch_request(&client, &base, AckPolicy::ClickHouseConfirmed);
    let response = tokio::spawn(request.send());
    until(async || {
        client
            .get(format!("{base}/diagnostics"))
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap()
            .json::<serde_json::Value>()
            .await
            .unwrap()["accepted_batches"]
            == 1
    })
    .await;
    assert!(
        !response.is_finished(),
        "five-second group age has not elapsed"
    );
    process.terminate();
    let response = tokio::time::timeout(Duration::from_secs(3), response)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), 200);
    let ack = decode_ack(&response.bytes().await.unwrap()).unwrap();
    assert_eq!(ack.status, Status::Ok as i32);
    metrics_summary_protocol::validate_ack(&ack, id, AckPolicy::ClickHouseConfirmed).unwrap();
    until(async || process.child.try_wait().unwrap().is_some()).await;
    assert!(process.child.try_wait().unwrap().unwrap().success());
}
#[tokio::test]
async fn listener_bind_failure_exits_nonzero() {
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut process = launch(reservation.local_addr().unwrap());
    until(async || process.child.try_wait().unwrap().is_some()).await;
    assert!(!process.child.try_wait().unwrap().unwrap().success());
}

#[cfg(feature = "self-metrics")]
#[tokio::test]
async fn stalled_self_metrics_sink_allows_admission_and_clean_shutdown() {
    let backend = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = backend.local_addr().unwrap();
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mut process = Process::launch(
        &format!(
            r#"
            listen = "{address}"
            shutdown_timeout_ms = 3000
            [self_metrics]
            enabled = true
            interval_ms = 1000
            [clickhouse]
            endpoint = "http://{endpoint}"
        "#
        ),
        Some(TOKEN),
        None,
    );
    // Stall the monitoring insert. An empty client batch needs admission
    // and a normal ACK but no ClickHouse I/O of its own.
    let connection = tokio::time::timeout(Duration::from_secs(5), backend.accept())
        .await
        .expect("collector did not attempt to export self metrics")
        .unwrap();
    let (id, request) = empty_batch_request(
        &reqwest::Client::new(),
        &format!("http://{address}"),
        AckPolicy::Enqueued,
    );
    let response = request
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .unwrap();
    let ack = decode_ack(&response.bytes().await.unwrap()).unwrap();
    assert_eq!(ack.status, Status::Ok as i32);
    metrics_summary_protocol::validate_ack(&ack, id, AckPolicy::Enqueued).unwrap();
    drop(connection);
    drop(backend);
    process.terminate();
    until(async || process.child.try_wait().unwrap().is_some()).await;
    assert!(process.child.try_wait().unwrap().unwrap().success());
}
