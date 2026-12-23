//! Recorder -> HTTP/TCP -> collector -> real ClickHouse. Explicitly opt in.
use metrics_exporter_summary::{metrics, Builder, Config};
use metrics_summary_collector::{Collector, CollectorConfig};
use metrics_summary_core::{
    Batch, BatchId, CompletionBoundary, MetricValue, Row, Sink, Source, MODEL_VERSION,
};
use metrics_summary_sink_clickhouse::{
    ClickHouseBatchWriter, ClickHouseConfig, TESTED_SERVER_VERSION,
};
use metrics_summary_sink_remote::{AckPolicy, Endpoint, RemoteConfig, RemoteSink};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use uuid::Uuid;
#[cfg(all(unix, feature = "self-metrics"))]
#[path = "support/collector_process.rs"]
mod collector_process;
#[path = "support/loopback.rs"]
mod loopback;
#[path = "support/tls_proxy.rs"]
mod tls_proxy;

struct Database {
    client: reqwest::blocking::Client,
    config: ClickHouseConfig,
}
impl Database {
    fn query(&self, sql: &str) -> String {
        let mut request = self
            .client
            .post(&self.config.endpoint)
            .query(&[("wait_end_of_query", "1")])
            .body(sql.to_owned());
        if let Some(user) = &self.config.username {
            request = request.basic_auth(user, self.config.password.as_ref());
        }
        let response = request.send().expect("ClickHouse connection");
        let status = response.status();
        let text = response.text().unwrap();
        assert!(
            status.is_success() && !text.starts_with("Code:"),
            "SQL failed: {status}: {text}"
        );
        text
    }
}
impl Drop for Database {
    fn drop(&mut self) {
        let mut request = self.client.post(&self.config.endpoint).body(format!(
            "DROP DATABASE IF EXISTS {} SYNC",
            self.config.database
        ));
        if let Some(user) = &self.config.username {
            request = request.basic_auth(user, self.config.password.as_ref());
        }
        let _ = request.send();
    }
}
fn remote(endpoint: Endpoint, policy: AckPolicy) -> RemoteSink {
    let mut config = RemoteConfig::new(endpoint);
    config.ack_policy = policy;
    config.bearer_token = Some("local-integration-test-token".into());
    config.request_timeout = Duration::from_secs(10);
    if matches!(&config.endpoint, Endpoint::Http(url) if url.starts_with("https://")) {
        config.ca_file = std::env::var_os("METRICS_COLLECTOR_CA_FILE").map(Into::into);
    }
    RemoteSink::new(config).unwrap()
}

fn setup_database() -> Database {
    let tls_ca_pem = std::env::var_os("METRICS_CLICKHOUSE_CA_FILE")
        .map(metrics_summary_sink_clickhouse::read_ca_bundle)
        .transpose()
        .unwrap();
    let mut client = reqwest::blocking::Client::builder().timeout(Duration::from_secs(20));
    if let Some(pem) = &tls_ca_pem {
        client = client.tls_certs_merge(reqwest::Certificate::from_pem_bundle(pem).unwrap());
    }
    let database = Database {
        client: client.build().unwrap(),
        config: ClickHouseConfig {
            endpoint: std::env::var("METRICS_CLICKHOUSE_URL").expect("set METRICS_CLICKHOUSE_URL"),
            database: format!("metrics_e2e_{}", Uuid::new_v4().simple()),
            username: std::env::var("METRICS_CLICKHOUSE_USER").ok(),
            password: std::env::var("METRICS_CLICKHOUSE_PASSWORD").ok(),
            tls_ca_pem,
            async_insert: true,
            ..ClickHouseConfig::default()
        },
    };
    assert_eq!(
        database.query("SELECT version()").trim(),
        TESTED_SERVER_VERSION
    );
    let ddl = include_str!("fixtures/schema.sql")
        .replace(
            "metrics_summary.",
            &format!("{}.", database.config.database),
        )
        .replace(
            "DATABASE IF NOT EXISTS metrics_summary",
            &format!("DATABASE IF NOT EXISTS {}", database.config.database),
        );
    for statement in ddl.split(';').filter(|s| !s.trim().is_empty()) {
        database.query(statement);
    }
    database
}

#[test]
#[ignore = "requires METRICS_CLICKHOUSE_URL and disposable ClickHouse 26.8.6.5"]
fn one_missing_label_does_not_discard_other_sources_in_a_full_group() {
    use metrics_summary_protocol::Status;

    let db = setup_database();
    let timestamp: i64 = db
        .query("SELECT toUnixTimestamp(now())")
        .trim()
        .parse()
        .unwrap();
    let make_batch = |labels| {
        Batch::from(metrics_summary_core::BatchData {
            model_version: MODEL_VERSION,
            id: BatchId {
                source_session_id: Uuid::new_v4(),
                sequence: 1,
            },
            source: Source::new("mixed", "worker").unwrap(),
            timestamp: timestamp * 1_000_000_000,
            duration_ns: 1_000_000_000,
            rows: vec![Row {
                metric_id: 1,
                name: "requests".into(),
                labels,
                unit: None,
                value: MetricValue::CounterDelta { delta_value: 1 },
            }],
        })
    };
    let config = CollectorConfig {
        group_max_delay_ms: 5_000,
        retry_max_attempts: 1,
        ..Default::default()
    };
    let good = config.group_max_batches - 1;
    let collector = Collector::new(
        config,
        None,
        vec![Box::new(
            ClickHouseBatchWriter::new(db.config.clone()).unwrap(),
        )],
    )
    .unwrap();
    let first = make_batch(Default::default());
    let bad = make_batch([("region".into(), "cn".into())].into());
    let deadline = || Instant::now() + Duration::from_secs(15);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            for i in 0..good {
                let batch = if i == 0 {
                    first.clone()
                } else {
                    make_batch(Default::default())
                };
                assert_eq!(
                    collector
                        .submit(batch, AckPolicy::Enqueued, deadline())
                        .await
                        .status,
                    Status::Ok as i32
                );
            }
            // The final batch fills the group. Wait for both outcomes, including
            // a stronger confirmation for one already accepted source.
            let failed = collector
                .submit(bad, AckPolicy::ClickHouseConfirmed, deadline())
                .await;
            assert_eq!(failed.status, Status::Unavailable as i32);
            let confirmed = collector
                .submit(first, AckPolicy::ClickHouseConfirmed, deadline())
                .await;
            assert_eq!(confirmed.status, Status::Ok as i32);
            assert!(collector.shutdown(deadline()).await.drained);
        });
    let d = collector.diagnostics();
    assert_eq!((d.inserted_groups, d.inserted_rows), (1, good as u64));
    assert_eq!(d.clickhouse_confirmed_batches, good as u64);
    assert_eq!(d.dropped_after_acceptance, 1);
    assert_eq!(d.duplicate_requests, 1);
    assert_eq!((d.retries, d.pending_batches, d.pending_bytes), (0, 0, 0));
    let sql = format!("SELECT count() FROM {}.counters", db.config.database);
    assert_eq!(db.query(&sql).trim(), good.to_string());
}

#[test]
#[ignore = "requires METRICS_CLICKHOUSE_URL and disposable ClickHouse 26.8.6.5"]
fn recorder_http_tcp_both_ack_policies_and_retry_identity_reach_real_clickhouse() {
    let database = setup_database();
    let collector = Collector::new(
        CollectorConfig {
            group_max_delay_ms: 5,
            ..CollectorConfig::default()
        },
        Some("local-integration-test-token".into()),
        vec![Box::new(
            ClickHouseBatchWriter::new(database.config.clone()).unwrap(),
        )],
    )
    .unwrap();
    let server = loopback::LoopbackServer::start(&collector);
    let address = server.address;
    let proxy = tls_proxy::Proxy::optional(address);
    let (http, tcp) = proxy.as_ref().map_or_else(
        || (format!("http://{address}/v1/batches"), address),
        |proxy| (proxy.http.clone(), proxy.tcp),
    );

    // Real recorder instances exercise instrument capture and hostname discovery,
    // not only handcrafted protocol messages. Counter deltas reset each round;
    // unchanged gauges continue to appear and empty histogram windows do not.
    for (transport, endpoint) in [
        ("http", Endpoint::Http(http.clone())),
        ("tcp", Endpoint::Tcp(tcp)),
    ] {
        for policy in [AckPolicy::Enqueued, AckPolicy::ClickHouseConfirmed] {
            let sink = remote(endpoint.clone(), policy);
            let (recorder, control) = Builder::for_service(
                format!("e2e-{transport}-{policy:?}"),
                format!("{transport}-{policy:?}"),
            )
            .unwrap()
            .config(Config {
                collect_interval: None,
                ..Config::default()
            })
            .build(sink)
            .unwrap();
            metrics::with_local_recorder(&recorder, || {
                metrics::describe_histogram!(
                    "rpc.duration",
                    metrics::Unit::Nanoseconds,
                    "RPC duration"
                );
                for sample in [1_000_000.0, 2_000_000.0, 3_000_000.0] {
                    metrics::histogram!(
                        "rpc.duration",
                        "tag" => "/integration",
                        "method" => "Read"
                    )
                    .record(sample);
                    metrics::counter!("rpc.requests", "type" => "completed").increment(1);
                }
                metrics::gauge!("rpc.active").set(2.0);
            });
            assert!(control.flush(Duration::from_secs(15)).unwrap().is_success());
            metrics::with_local_recorder(&recorder, || {
                metrics::counter!("rpc.requests", "type" => "completed").increment(2);
            });
            assert!(control.flush(Duration::from_secs(15)).unwrap().is_success());
            let report = control.shutdown(Duration::from_secs(15)).unwrap();
            assert!(report.is_success(), "{transport} {policy:?}: {report:?}");
            assert_eq!(
                report.completion_boundary,
                if policy == AckPolicy::Enqueued {
                    CompletionBoundary::RemoteAccepted
                } else {
                    CompletionBoundary::StorageConfirmed
                }
            );
        }
    }

    // Replay within this collector's live dedup cache must not issue another write.
    let source = Source::new("retry-e2e", "synthetic-instance").unwrap();
    let actual_hostname = source.hostname.clone();
    // Keep replay data within the table TTL and distinct from the insertion time.
    let replay_seconds: i64 = database
        .query("SELECT toUnixTimestamp(now() - INTERVAL 1 DAY)")
        .trim()
        .parse()
        .unwrap();
    let replay = Arc::new(Batch::from(metrics_summary_core::BatchData {
        model_version: MODEL_VERSION,
        id: BatchId {
            source_session_id: Uuid::new_v4(),
            sequence: 1,
        },
        source,
        timestamp: replay_seconds * 1_000_000_000 + 123_456_789,
        duration_ns: 1_000_000_000,
        rows: vec![
            Row {
                metric_id: 1,
                name: "replayed.requests".into(),
                labels: [("uid".into(), "alpha".into())].into(),
                unit: None,
                value: MetricValue::CounterDelta {
                    delta_value: i64::MAX as u64,
                },
            },
            Row {
                metric_id: 2,
                name: "replayed.requests".into(),
                labels: [("uid".into(), "beta".into())].into(),
                unit: None,
                value: MetricValue::CounterDelta { delta_value: 42 },
            },
        ],
    }));
    if proxy.is_some() {
        let mut missing_root = RemoteConfig::new(Endpoint::Http(http.clone()));
        missing_root.bearer_token = Some("local-integration-test-token".into());
        assert!(RemoteSink::new(missing_root)
            .unwrap()
            .write(replay.clone(), Instant::now() + Duration::from_secs(3))
            .is_err());
        let mut wrong_host = reqwest::Url::parse(&http).unwrap();
        wrong_host.set_host(Some("127.0.0.1")).unwrap();
        assert!(remote(
            Endpoint::Http(wrong_host.to_string()),
            AckPolicy::ClickHouseConfirmed
        )
        .write(replay.clone(), Instant::now() + Duration::from_secs(3))
        .is_err());
    }
    remote(Endpoint::Http(http), AckPolicy::ClickHouseConfirmed)
        .write(replay.clone(), Instant::now() + Duration::from_secs(15))
        .unwrap();
    remote(Endpoint::Tcp(tcp), AckPolicy::ClickHouseConfirmed)
        .write(replay.clone(), Instant::now() + Duration::from_secs(15))
        .unwrap();
    let diagnostics = collector.diagnostics();
    assert!(diagnostics.duplicate_requests >= 1);
    let report = server.shutdown(Duration::from_secs(15));
    assert!(report.drained, "{report:?}");
    assert_eq!(report.dropped_after_acceptance, 0);

    for (table, expected) in [("distributions", 4), ("counters", 26)] {
        assert_eq!(
            database
                .query(&format!(
                    "SELECT count() FROM {}.{table}",
                    database.config.database
                ))
                .trim(),
            expected.to_string()
        );
        let rows = database.query(&format!(
            "SELECT DISTINCT host FROM {}.{table} FORMAT JSONEachRow",
            database.config.database
        ));
        let parsed: Vec<serde_json::Value> = rows
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0]["host"].as_str(), Some(actual_hostname.as_str()));
    }
    let distribution_rows = database.query(&format!(
        "SELECT count, mean, min, max, p50, p90, p95, p99 FROM {}.distributions FORMAT JSONEachRow",
        database.config.database
    ));
    for row in distribution_rows.lines() {
        let row: serde_json::Value = serde_json::from_str(row).unwrap();
        assert_eq!(row["count"].as_f64(), Some(3.0));
        assert!((row["mean"].as_f64().unwrap() - 2_000_000.0).abs() < 1e-12);
        assert_eq!(row["min"].as_f64(), Some(1_000_000.0));
        assert_eq!(row["max"].as_f64(), Some(3_000_000.0));
        assert!(row["p90"].as_f64().unwrap() <= row["p95"].as_f64().unwrap());
        assert!(row["p95"].as_f64().unwrap() <= row["p99"].as_f64().unwrap());
    }
    // Existing String/LowCardinality(String) columns need no label allowlist.
    for (table, column, metric, expected) in [
        ("distributions", "method", "rpc.duration", "Read"),
        ("counters", "type", "rpc.requests", "completed"),
    ] {
        assert_eq!(
            database
                .query(&format!(
                    "SELECT DISTINCT {column} FROM {}.{table} WHERE metricName = '{metric}'",
                    database.config.database
                ))
                .trim(),
            expected
        );
    }
    // DateTime stores seconds, so multiple rounds may tie; compare multisets,
    // without claiming that storage retains a round's ordering or identity.
    for (name, expected) in [("rpc.requests", "[0,2,3]"), ("rpc.active", "[2,2,2]")] {
        let values = database.query(&format!(
            "SELECT arraySort(groupArray(val)) FROM {}.counters WHERE metricName = '{name}' GROUP BY instance",
            database.config.database
        ));
        let rows: Vec<_> = values.lines().collect();
        assert_eq!(rows.len(), 4);
        assert!(rows.iter().all(|row| *row == expected), "{values}");
    }
    assert_eq!(
        database
            .query(&format!(
            "SELECT uid, val FROM {}.counters WHERE metricName = 'replayed.requests' ORDER BY uid",
            database.config.database
        ))
            .trim(),
        format!("alpha\t{}\nbeta\t42", i64::MAX)
    );
    assert_eq!(
        database.query(&format!(
            "SELECT toUnixTimestamp(TIMESTAMP) FROM {}.counters WHERE metricName = 'replayed.requests' AND uid = 'alpha'",
            database.config.database
        )).trim(),
        replay_seconds.to_string()
    );
    // Storage has no batch identity: a repeated physical insert is visible.
    ClickHouseBatchWriter::new(database.config.clone())
        .unwrap()
        .write_group(&[replay], Instant::now() + Duration::from_secs(15))
        .unwrap();
    assert_eq!(
        database
            .query(&format!(
                "SELECT count() FROM {}.counters WHERE metricName = 'replayed.requests'",
                database.config.database
            ))
            .trim(),
        "4"
    );
    println!("Real recorder -> HTTP/TCP -> collector -> ClickHouse counters/distributions verified interval increments, repeated integer gauges, min/p95, both ACK policies, host labels, live collector-cache suppression and visible repeated storage inserts");
}

#[cfg(all(unix, feature = "self-metrics"))]
#[test]
#[ignore = "requires METRICS_CLICKHOUSE_URL and disposable ClickHouse 26.8.6.5"]
fn collector_exports_self_metrics_directly_and_flushes_on_shutdown() {
    use collector_process::{Process, TOKEN};
    use std::net::{TcpListener, TcpStream};

    fn until(mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(Instant::now() < deadline, "timed out waiting for collector");
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    let database = setup_database();
    let db = &database.config;
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    let mut config = toml::toml! {
        listen = (address.to_string())
        bearer_token = "overridden-by-environment"
        [self_metrics]
        enabled = true
        interval_ms = 1000
        instance = "self-test"
        [clickhouse]
        async_insert = true
        async_insert_busy_timeout_ms = 80
        wait_for_async_insert_timeout = 2
        endpoint = (db.endpoint.as_str())
        database = (db.database.as_str())
    };
    let backend = config["clickhouse"].as_table_mut().unwrap();
    if let Some(username) = &db.username {
        backend.insert("username".into(), username.clone().into());
    }
    if db.password.is_some() {
        backend.insert("password".into(), "overridden-by-environment".into());
    }
    if let Ok(path) = std::env::var("METRICS_CLICKHOUSE_CA_FILE") {
        backend.insert("ca_file".into(), path.into());
    }
    drop(reservation);
    let mut process = Process::launch(
        &toml::to_string(&config).unwrap(),
        Some(TOKEN),
        db.password.as_deref(),
    );
    until(|| TcpStream::connect(address).is_ok());

    // Deliver the same identity on both transports. Only the first submission
    // should result in a writer group, even after periodic monitoring uploads.
    let batch = Arc::new(Batch::from(metrics_summary_core::BatchData {
        model_version: MODEL_VERSION,
        id: BatchId {
            source_session_id: Uuid::new_v4(),
            sequence: 1,
        },
        source: Source::new("client", "client-1").unwrap(),
        timestamp: database
            .query("SELECT toUnixTimestamp(now())")
            .trim()
            .parse::<i64>()
            .unwrap()
            * 1_000_000_000,
        duration_ns: 1_000_000_000,
        rows: vec![Row {
            metric_id: 1,
            name: "client.requests".into(),
            labels: Default::default(),
            unit: None,
            value: MetricValue::CounterDelta { delta_value: 1 },
        }],
    }));
    let policy = AckPolicy::ClickHouseConfirmed;
    let bytes = metrics_summary_protocol::encode_request(&batch, policy, &Default::default())
        .unwrap()
        .len();
    for endpoint in [
        Endpoint::Http(format!("http://{address}/v1/batches")),
        Endpoint::Tcp(address),
    ] {
        remote(endpoint, policy)
            .write(batch.clone(), Instant::now() + Duration::from_secs(10))
            .unwrap();
    }

    let counter = |name: &str| {
        let sql = format!(
            "SELECT sum(val) FROM {}.counters \
             WHERE instance='self-test' AND metricName='collector.{name}'",
            db.database
        );
        database.query(&sql).trim().parse::<usize>().unwrap()
    };
    until(|| counter("requests") >= 2);
    let diagnostics: serde_json::Value = database
        .client
        .get(format!("http://{address}/diagnostics"))
        .bearer_auth(TOKEN)
        .send()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(diagnostics["accepted_batches"], 1);
    assert_eq!(diagnostics["duplicate_requests"], 1);
    assert_eq!(diagnostics["inserted_groups"], 1);
    assert_eq!(counter("closing"), 0);

    // A request rejected before reading the payload counts towards the
    // rejection rate, but contributes no bytes or decode latency.
    let url = format!("http://{address}/v1/batches");
    let rejected = database.client.post(&url).send().unwrap();
    assert_eq!(rejected.status(), 401);

    // A complete empty batch still forms a group. It requires no database I/O.
    let mut empty = Arc::unwrap_or_clone(batch).into_data();
    empty.id.sequence += 1;
    empty.rows.clear();
    let empty = Arc::new(Batch::from(empty));
    let empty_bytes = metrics_summary_protocol::encode_request(&empty, policy, &Default::default())
        .unwrap()
        .len();
    remote(Endpoint::Http(url), policy)
        .write(empty, Instant::now() + Duration::from_secs(10))
        .unwrap();

    process.terminate();
    until(|| process.child.try_wait().unwrap().is_some());
    assert!(process.child.try_wait().unwrap().unwrap().success());
    // DateTime only has second precision, so a closing sample wins ties.
    let closing = database.query(&format!(
        "SELECT argMax(val, tuple(TIMESTAMP, val)) FROM {}.counters \
         WHERE instance='self-test' AND metricName='collector.closing'",
        db.database
    ));
    assert_eq!(closing.trim(), "1");
    assert_eq!(counter("requests"), 4);
    assert_eq!(counter("received_bytes"), 2 * bytes + empty_bytes);
    assert_eq!(counter("accepted_batches"), 2);
    assert_eq!(counter("duplicate_requests"), 1);
    assert_eq!(counter("rejected_requests"), 1);
    for (name, expected) in [
        ("request_duration_ns", "3"),
        ("write_duration_ns", "1"),
        ("group_batches", "2"),
        ("group_rows", "2"),
        ("group_wait_ns", "2"),
    ] {
        let sql = format!(
            "SELECT sum(count) FROM {}.distributions \
             WHERE instance='self-test' AND metricName='collector.{name}'",
            db.database
        );
        assert_eq!(database.query(&sql).trim(), expected, "{name}");
    }
}
