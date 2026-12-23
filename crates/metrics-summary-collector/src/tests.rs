use super::*;
use metrics_summary_core::{ErrorKind, MetricValue, Row, Sink, Source};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};
use uuid::Uuid;
fn batch(sequence: u64) -> Batch {
    Batch::from(metrics_summary_core::BatchData {
        model_version: 1,
        id: BatchId {
            source_session_id: Uuid::new_v4(),
            sequence,
        },
        source: Source {
            application: "svc".into(),
            instance: "pid-1".into(),
            hostname: "machine-42".into(),
            attributes: BTreeMap::new(),
        },
        timestamp: 1_790_000_001_123_456_789,
        duration_ns: 1_000_000_000,
        rows: vec![Row {
            metric_id: 1,
            name: "requests".into(),
            labels: Default::default(),
            unit: None,
            value: MetricValue::CounterDelta {
                delta_value: i64::MAX as u64,
            },
        }],
    })
}
fn config() -> CollectorConfig {
    CollectorConfig {
        group_max_delay_ms: 10,
        retry_backoff_ms: 1,
        request_timeout_ms: 3000,
        ..Default::default()
    }
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(3)
}
#[derive(Default)]
struct Record {
    queue_only: bool,
    groups: Mutex<Vec<Vec<Arc<Batch>>>>,
    attempts: AtomicUsize,
    failures: AtomicUsize,
    block: Mutex<bool>,
    changed: Condvar,
    permanent: bool,
}
struct Writer(Arc<Record>);
impl GroupWriter for Writer {
    fn confirms_storage(&self) -> bool {
        !self.0.queue_only
    }

    fn write_group(&mut self, batches: &[PreparedBatch], until: Instant) -> Result<(), WriteError> {
        self.0.attempts.fetch_add(1, Ordering::SeqCst);
        let mut block = self.0.block.lock().unwrap();
        while *block && Instant::now() < until {
            block = self
                .0
                .changed
                .wait_timeout(block, until.saturating_duration_since(Instant::now()))
                .unwrap()
                .0;
        }
        if *block {
            return Err(WriteError::new(
                ErrorKind::Timeout,
                CommitOutcome::Unknown,
                "injected timeout",
            ));
        }
        drop(block);
        if self
            .0
            .failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(WriteError::new(
                if self.0.permanent {
                    ErrorKind::Permanent
                } else {
                    ErrorKind::Retryable
                },
                CommitOutcome::Unknown,
                "injected lost commit ACK",
            ));
        }
        self.0
            .groups
            .lock()
            .unwrap()
            .push(batches.iter().map(|item| item.batch().clone()).collect());
        Ok(())
    }
}
fn setup(c: CollectorConfig, record: Arc<Record>) -> Collector {
    Collector::new(c, Some("secret".into()), vec![Box::new(Writer(record))]).unwrap()
}
async fn until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn unblock(record: &Record) {
    *record.block.lock().unwrap() = false;
    record.changed.notify_all();
}

#[cfg(feature = "self-metrics")]
#[tokio::test]
async fn self_metrics_separate_queue_snapshots_groups_and_write_attempts() {
    use metrics_exporter_summary::{Builder, Config};
    use metrics_summary_sink_memory::MemorySink;
    use MetricValue::{CounterDelta, GaugeSnapshot, HistogramSummary};

    fn value<'a>(window: &'a Batch, name: &str) -> &'a MetricValue {
        let row = window
            .rows
            .iter()
            .find(|row| row.name.as_ref() == name)
            .unwrap_or_else(|| panic!("missing {name}"));
        &row.value
    }
    let monitoring = || {
        let (sink, reader) = MemorySink::new(Default::default()).unwrap();
        let (recorder, control) = Builder::for_service("test", "collector")
            .unwrap()
            .config(Config {
                collect_interval: None,
                ..Default::default()
            })
            .build(sink)
            .unwrap();
        (recorder, control, reader)
    };
    let record = Arc::new(Record::default());
    *record.block.lock().unwrap() = true;
    record.failures.store(2, Ordering::SeqCst);
    let mut cfg = config();
    cfg.max_pending_batches = 2;
    cfg.group_max_batches = 1;
    let collector = setup(cfg, record.clone());
    let (recorder, control, reader) = monitoring();
    collector.bind_self_metrics(&recorder).unwrap();
    let (other, unused, _) = monitoring();
    assert!(collector.bind_self_metrics(&other).is_err());
    assert_eq!(unused.diagnostics().registered_series, 0);
    unused.shutdown_default().unwrap();

    let ack = collector
        .submit(batch(1), AckPolicy::Enqueued, deadline())
        .await;
    assert_eq!(ack.status, Status::Ok as i32);
    until(|| record.attempts.load(Ordering::SeqCst) == 1).await;
    collector.sample_self_metrics();
    let first = reader
        .get(control.flush(Duration::from_secs(3)).unwrap().target)
        .unwrap();
    unblock(&record);
    assert!(first.rows.iter().all(|row| row.labels.len() == 2
        && row.labels["host"] == first.source.hostname
        && row.labels["instance"] == "collector"));
    assert_eq!(
        value(&first, "collector.accepted_batches"),
        &CounterDelta { delta_value: 1 }
    );
    assert_eq!(
        value(&first, "collector.pending_batches_usage_bps"),
        &GaugeSnapshot {
            current_value: 5000
        }
    );
    assert!(matches!(
        value(&first, "collector.group_batches"),
        HistogramSummary { count: 1, .. }
    ));

    until(|| collector.diagnostics().clickhouse_confirmed_batches == 1).await;
    assert!(collector.shutdown(deadline()).await.drained);
    collector.sample_self_metrics();
    let last = reader
        .get(control.shutdown_default().unwrap().target)
        .unwrap();
    assert_eq!(
        value(&last, "collector.accepted_batches"),
        &CounterDelta { delta_value: 0 }
    );
    assert_eq!(
        value(&last, "collector.retries"),
        &CounterDelta { delta_value: 2 }
    );
    assert_eq!(
        value(&last, "collector.pending_batches_usage_bps"),
        &GaugeSnapshot { current_value: 0 }
    );
    assert!(matches!(
        value(&last, "collector.write_duration_ns"),
        HistogramSummary { count: 3, .. }
    ));
    assert!(!last
        .rows
        .iter()
        .any(|row| row.name.as_ref() == "collector.group_batches"));
}

#[tokio::test]
async fn queue_acceptance_drains_and_deduplicates_without_confirming_storage() {
    let record = Arc::new(Record {
        queue_only: true,
        ..Default::default()
    });
    let collector = setup(config(), record.clone());
    assert!(!collector.config().allow_confirmed);
    let b = batch(1);
    let submit = |policy| collector.submit(b.clone(), policy, deadline());
    assert_eq!(
        submit(AckPolicy::ClickHouseConfirmed).await.status,
        Status::Invalid as i32
    );
    assert_eq!(collector.diagnostics().accepted_batches, 0);
    assert_eq!(submit(AckPolicy::Enqueued).await.status, Status::Ok as i32);
    until(|| collector.diagnostics().clickhouse_enqueued_batches == 1).await;
    assert_eq!(submit(AckPolicy::Enqueued).await.status, Status::Ok as i32);
    assert_eq!(
        submit(AckPolicy::ClickHouseConfirmed).await.status,
        Status::Invalid as i32
    );
    let report = collector.shutdown(deadline()).await;
    assert!(report.drained);
    assert_eq!(report.dropped_after_acceptance, 0);
    let d = collector.diagnostics();
    assert_eq!(d.accepted_batches, 1);
    assert_eq!(d.duplicate_requests, 1);
    assert_eq!(d.clickhouse_enqueued_batches, 1);
    assert_eq!(d.clickhouse_confirmed_batches, 0);
    assert_eq!(d.last_confirmed_unix_ms, None);
    assert_eq!((d.inserted_groups, d.inserted_rows), (0, 0));
    assert_eq!(record.attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn every_writer_must_support_confirmed_acks() {
    let writers = || -> Vec<Box<dyn GroupWriter>> {
        let writer =
            ClickHouseBatchWriter::new(metrics_summary_sink_clickhouse::ClickHouseConfig {
                async_insert: true,
                wait_for_async_insert: false,
                ..Default::default()
            })
            .unwrap();
        vec![Box::new(Writer(Arc::default())), Box::new(writer)]
    };
    let mut cfg = config();
    cfg.allow_enqueued = false;
    assert!(Collector::new(cfg, None, writers()).is_err());
    let collector = Collector::new(config(), None, writers()).unwrap();
    assert!(!collector.config().allow_confirmed);
    assert!(collector.shutdown(deadline()).await.drained);
}

#[tokio::test]
async fn enqueued_precedes_database_confirmed_waits_and_cancelled_waiter_keeps_batch() {
    let record = Arc::new(Record::default());
    *record.block.lock().unwrap() = true;
    let collector = setup(config(), record.clone());
    let b = batch(1);
    let ack = collector
        .submit(b.clone(), AckPolicy::Enqueued, deadline())
        .await;
    assert_eq!(ack.status, Status::Ok as i32);
    assert!(record.groups.lock().unwrap().is_empty());
    let c = collector.clone();
    let task = tokio::spawn(async move {
        c.submit(b, AckPolicy::ClickHouseConfirmed, deadline())
            .await
    });
    until(|| record.attempts.load(Ordering::SeqCst) > 0).await;
    assert!(!task.is_finished());
    task.abort();
    unblock(&record);
    let report = collector.shutdown(deadline()).await;
    assert!(report.drained);
    assert_eq!(collector.diagnostics().accepted_batches, 1);
    assert_eq!(collector.diagnostics().clickhouse_confirmed_batches, 1);
}
#[tokio::test]
async fn confirmed_timeout_is_unknown_and_work_continues() {
    let record = Arc::new(Record::default());
    *record.block.lock().unwrap() = true;
    let collector = setup(config(), record.clone());
    let ack = collector
        .submit(
            batch(1),
            AckPolicy::ClickHouseConfirmed,
            Instant::now() + Duration::from_millis(30),
        )
        .await;
    assert_eq!(ack.status, Status::Unknown as i32);
    assert_eq!(collector.diagnostics().pending_batches, 1);
    unblock(&record);
    assert!(collector.shutdown(deadline()).await.drained);
    assert_eq!(collector.diagnostics().clickhouse_confirmed_batches, 1);
}
#[tokio::test]
async fn bounded_admission_identity_conflicts_and_stronger_duplicate_ack() {
    let record = Arc::new(Record::default());
    *record.block.lock().unwrap() = true;
    let mut cfg = config();
    cfg.max_pending_batches = 1;
    cfg.dedup_capacity = 1;
    let collector = setup(cfg, record.clone());
    let b = batch(1);
    assert_eq!(
        collector
            .submit(b.clone(), AckPolicy::Enqueued, deadline())
            .await
            .status,
        Status::Ok as i32
    );
    assert_eq!(
        collector
            .submit(batch(2), AckPolicy::Enqueued, deadline())
            .await
            .status,
        Status::Overloaded as i32
    );
    let mut changed_hostname = b.clone().into_data();
    changed_hostname.source.hostname = "changed".into();
    let mut changed_timestamp = b.clone().into_data();
    changed_timestamp.timestamp += 1;
    let mut changed_duration = b.clone().into_data();
    changed_duration.duration_ns += 1;
    for conflict in [changed_hostname, changed_timestamp, changed_duration] {
        assert_eq!(
            collector
                .submit(conflict.into(), AckPolicy::Enqueued, deadline())
                .await
                .status,
            Status::Invalid as i32
        );
    }
    unblock(&record);
    let ack = collector
        .submit(b.clone(), AckPolicy::ClickHouseConfirmed, deadline())
        .await;
    assert_eq!(ack.status, Status::Ok as i32);
    assert_eq!(ack.ack_policy, AckPolicy::ClickHouseConfirmed as i32);
    let ack = collector
        .submit(b, AckPolicy::ClickHouseConfirmed, deadline())
        .await;
    assert_eq!(ack.status, Status::Ok as i32);
    assert_eq!(collector.diagnostics().accepted_batches, 1);
    assert!(collector.shutdown(deadline()).await.drained);
}
#[tokio::test]
async fn unsupported_policy_and_oversize_rejected_before_ownership_transfer() {
    let mut cfg = config();
    cfg.allow_confirmed = false;
    cfg.group_max_bytes = 1;
    let collector = setup(cfg, Arc::new(Record::default()));
    assert_eq!(
        collector
            .submit(batch(1), AckPolicy::ClickHouseConfirmed, deadline())
            .await
            .status,
        Status::Invalid as i32
    );
    assert_eq!(
        collector
            .submit(batch(1), AckPolicy::Enqueued, deadline())
            .await
            .status,
        Status::Invalid as i32
    );
    assert_eq!(collector.diagnostics().accepted_batches, 0);
    assert!(collector.shutdown(deadline()).await.drained);
}

#[tokio::test]
async fn arbitrary_labels_are_preserved_without_configuration() {
    let mut batch = batch(1).into_data();
    let mut custom = batch.rows[0].clone();
    custom.metric_id = 2;
    custom.labels = [
        ("route".into(), "/health".into()),
        ("http.method".into(), "GET".into()),
        ("区域".into(), "华东".into()),
    ]
    .into();
    batch.rows.push(custom);
    let batch = Batch::from(batch);
    let record = Arc::new(Record::default());
    let collector = setup(config(), record.clone());
    assert_eq!(
        collector
            .submit(batch.clone(), AckPolicy::ClickHouseConfirmed, deadline())
            .await
            .status,
        Status::Ok as i32
    );
    assert_eq!(&*record.groups.lock().unwrap()[0][0], &batch);
    assert!(collector.shutdown(deadline()).await.drained);
}

#[tokio::test]
async fn invalid_labels_reject_whole_batch_before_ownership_transfer() {
    let record = Arc::new(Record::default());
    let collector = setup(config(), record.clone());
    for key in [
        String::new(),
        "route\n".into(),
        "x".repeat(collector.config().validation.max_label_key_bytes + 1),
    ] {
        let mut invalid = batch(1).into_data();
        let mut row = invalid.rows[0].clone();
        row.metric_id = 2;
        row.labels = row.labels.with(key, "/health".into());
        invalid.rows.push(row);
        assert_eq!(
            collector
                .submit(invalid.into(), AckPolicy::Enqueued, deadline())
                .await
                .status,
            Status::Invalid as i32
        );
    }
    assert_eq!(collector.diagnostics().accepted_batches, 0);
    assert_eq!(record.attempts.load(Ordering::SeqCst), 0);
    assert!(collector.shutdown(deadline()).await.drained);
}

#[test]
fn validation_limits_must_match_storage() {
    let mut configured = config();
    configured.validation.max_label_key_bytes += 1;
    let writer = ClickHouseBatchWriter::new(Default::default()).unwrap();
    assert!(Collector::new(configured, None, vec![Box::new(writer)]).is_err());
}

#[tokio::test]
async fn storage_scalar_and_timestamp_limits_reject_before_admission() {
    let record = Arc::new(Record::default());
    let collector = setup(config(), record.clone());
    let mut overflow = batch(1).into_data();
    overflow.rows[0].value = MetricValue::CounterDelta {
        delta_value: i64::MAX as u64 + 1,
    };
    let mut before_epoch = batch(2).into_data();
    before_epoch.timestamp = -1;
    let mut after_datetime = batch(3).into_data();
    after_datetime.timestamp = (i64::from(u32::MAX) + 1) * 1_000_000_000;
    for invalid in [overflow, before_epoch, after_datetime] {
        assert_eq!(
            collector
                .submit(invalid.into(), AckPolicy::Enqueued, deadline())
                .await
                .status,
            Status::Invalid as i32
        );
    }
    assert_eq!(collector.diagnostics().accepted_batches, 0);
    assert_eq!(record.attempts.load(Ordering::SeqCst), 0);
    assert!(collector.shutdown(deadline()).await.drained);
}
#[tokio::test]
async fn retries_keep_identity_and_permanent_failure_is_diagnosed_and_readmitted() {
    let record = Arc::new(Record::default());
    record.failures.store(2, Ordering::SeqCst);
    let collector = setup(config(), record.clone());
    let b = batch(1);
    assert_eq!(
        collector
            .submit(b.clone(), AckPolicy::ClickHouseConfirmed, deadline())
            .await
            .status,
        Status::Ok as i32
    );
    assert_eq!(record.attempts.load(Ordering::SeqCst), 3);
    assert_eq!(record.groups.lock().unwrap()[0][0].id, b.id);
    assert_eq!(collector.diagnostics().retries, 2);
    collector.shutdown(deadline()).await;
    let record = Arc::new(Record {
        permanent: true,
        ..Default::default()
    });
    record.failures.store(1, Ordering::SeqCst);
    let collector = setup(config(), record.clone());
    assert_eq!(
        collector
            .submit(b.clone(), AckPolicy::ClickHouseConfirmed, deadline())
            .await
            .status,
        Status::Unknown as i32
    );
    assert_eq!(collector.diagnostics().dropped_after_acceptance, 1);
    assert_eq!(
        collector
            .submit(b, AckPolicy::ClickHouseConfirmed, deadline())
            .await
            .status,
        Status::Ok as i32
    );
    assert_eq!(collector.diagnostics().accepted_batches, 2);
    collector.shutdown(deadline()).await;
}

#[tokio::test]
async fn full_group_wakes_a_writer_during_another_writers_backoff() {
    let record = Arc::new(Record::default());
    record.failures.store(1, Ordering::SeqCst);
    let cfg = CollectorConfig {
        group_max_rows: 2,
        // Both waits outlast the test's ACK budget, so a timer cannot mask
        // a missed wakeup. Shutdown must also interrupt the long backoff.
        group_max_delay_ms: 30_000,
        retry_backoff_ms: 30_000,
        ..config()
    };
    let collector = Collector::new(
        cfg,
        None,
        vec![
            Box::new(Writer(record.clone())),
            Box::new(Writer(record.clone())),
        ],
    )
    .unwrap();
    let mut full = batch(1).into_data();
    full.rows.push(Row {
        metric_id: 2,
        name: "requests_other".into(),
        ..full.rows[0].clone()
    });
    let ack = collector
        .submit(full.into(), AckPolicy::Enqueued, deadline())
        .await;
    assert_eq!(ack.status, Status::Ok as i32);
    until(|| collector.diagnostics().retrying_batches == 1).await;

    let ack = collector
        .submit(batch(2), AckPolicy::Enqueued, deadline())
        .await;
    assert_eq!(ack.status, Status::Ok as i32);
    // Give the available worker a chance to start waiting for the rest of
    // the group. The assertion also holds if both arrivals precede that wait.
    tokio::time::sleep(Duration::from_millis(10)).await;
    let ack = collector
        .submit(batch(3), AckPolicy::ClickHouseConfirmed, deadline())
        .await;
    assert_eq!(ack.status, Status::Ok as i32);
    assert_eq!(collector.diagnostics().clickhouse_confirmed_batches, 2);
    assert_eq!(collector.diagnostics().retrying_batches, 1);

    collector.shutdown(Instant::now()).await;
    until(|| collector.diagnostics().pending_batches == 0).await;
    assert_eq!(collector.diagnostics().dropped_after_acceptance, 1);
    assert_eq!(record.attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn retry_deadline_during_backoff_does_not_count_another_attempt() {
    let record = Arc::new(Record::default());
    record.failures.store(1, Ordering::SeqCst);
    let mut cfg = config();
    cfg.retry_deadline_ms = 50;
    cfg.retry_backoff_ms = 100;
    let collector = setup(cfg, record.clone());
    let ack = collector
        .submit(batch(1), AckPolicy::ClickHouseConfirmed, deadline())
        .await;
    assert_eq!(ack.status, Status::Unknown as i32);
    assert_eq!(record.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(collector.diagnostics().retries, 0);
    assert_eq!(
        collector
            .shutdown(deadline())
            .await
            .dropped_after_acceptance,
        1
    );
}

#[tokio::test]
async fn retry_exhaustion_and_shutdown_timeout_report_accepted_data() {
    let record = Arc::new(Record::default());
    record.failures.store(100, Ordering::SeqCst);
    let mut cfg = config();
    cfg.retry_max_attempts = 2;
    let collector = setup(cfg, record.clone());
    assert_eq!(
        collector
            .submit(batch(1), AckPolicy::Enqueued, deadline())
            .await
            .status,
        Status::Ok as i32
    );
    let report = collector.shutdown(deadline()).await;
    assert_eq!(report.dropped_after_acceptance, 1);
    assert_eq!(record.attempts.load(Ordering::SeqCst), 2);
    let record = Arc::new(Record::default());
    *record.block.lock().unwrap() = true;
    let collector = setup(config(), record.clone());
    collector
        .submit(batch(2), AckPolicy::Enqueued, deadline())
        .await;
    until(|| record.attempts.load(Ordering::SeqCst) > 0).await;
    let report = collector
        .shutdown(Instant::now() + Duration::from_millis(5))
        .await;
    assert_eq!(
        report.unconfirmed_batches + report.dropped_after_acceptance as usize,
        1
    );
    unblock(&record);
    until(|| collector.diagnostics().pending_batches == 0).await;
}
#[tokio::test]
async fn isolate_label_failures_after_metadata_retry_but_never_after_an_unknown_commit() {
    struct FailThenReject {
        calls: Arc<AtomicUsize>,
        first: CommitOutcome,
    }
    impl GroupWriter for FailThenReject {
        fn write_group_detailed(
            &mut self,
            group: &[PreparedBatch],
            _: Instant,
        ) -> Result<(), GroupWriteError> {
            assert_eq!(group.len(), 2);
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(WriteError::new(ErrorKind::Retryable, self.first, "temporary").into());
            }
            Err(GroupWriteError {
                error: WriteError::new(
                    ErrorKind::Permanent,
                    CommitOutcome::NotCommitted,
                    "invalid label",
                ),
                incompatible_batches: BTreeSet::from([group[1].batch().id]),
            })
        }

        fn write_group(&mut self, group: &[PreparedBatch], _: Instant) -> Result<(), WriteError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(group.len(), 1);
            assert_eq!(group[0].batch().id.sequence, 1);
            Ok(())
        }
    }

    for first in [CommitOutcome::NotCommitted, CommitOutcome::Unknown] {
        let calls = Arc::new(AtomicUsize::new(0));
        let collector = Collector::new(
            CollectorConfig {
                group_max_batches: 2,
                group_max_delay_ms: 2_000,
                ..config()
            },
            None,
            vec![Box::new(FailThenReject {
                calls: calls.clone(),
                first,
            })],
        )
        .unwrap();
        let (good, bad) = tokio::join!(
            biased;
            collector.submit(batch(1), AckPolicy::ClickHouseConfirmed, deadline()),
            collector.submit(batch(2), AckPolicy::ClickHouseConfirmed, deadline()),
        );
        assert!(collector.shutdown(deadline()).await.drained);
        let d = collector.diagnostics();
        assert_eq!(d.retries, 1);
        assert_eq!((d.pending_batches, d.pending_bytes), (0, 0));
        assert_eq!((d.retrying_batches, d.retrying_bytes), (0, 0));
        if first == CommitOutcome::Unknown {
            assert_eq!(
                (good.status, bad.status),
                (Status::Unknown as i32, Status::Unknown as i32)
            );
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            assert_eq!(d.dropped_after_acceptance, 2);
            assert_eq!(d.inserted_groups, 0);
        } else {
            assert_eq!(
                (good.status, bad.status),
                (Status::Ok as i32, Status::Unavailable as i32)
            );
            assert_eq!(calls.load(Ordering::SeqCst), 3);
            assert_eq!(d.dropped_after_acceptance, 1);
            assert_eq!((d.inserted_groups, d.inserted_rows), (1, 1));
        }
    }
}

#[tokio::test]
async fn shutdown_during_schema_preflight_prevents_a_late_insert() {
    struct PausedPreflight {
        ready: Option<oneshot::Sender<()>>,
        resume: std::sync::mpsc::Receiver<()>,
    }
    impl GroupWriter for PausedPreflight {
        fn write_group_detailed(
            &mut self,
            group: &[PreparedBatch],
            _: Instant,
        ) -> Result<(), GroupWriteError> {
            self.ready.take().unwrap().send(()).unwrap();
            self.resume.recv_timeout(Duration::from_secs(3)).unwrap();
            Err(GroupWriteError {
                error: WriteError::new(
                    ErrorKind::Permanent,
                    CommitOutcome::NotCommitted,
                    "invalid label",
                ),
                incompatible_batches: BTreeSet::from([group[0].batch().id]),
            })
        }
        fn write_group(&mut self, _: &[PreparedBatch], _: Instant) -> Result<(), WriteError> {
            // Any call would report a successful write after shutdown.
            Ok(())
        }
    }
    let (ready, started) = oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let collector = Collector::new(
        CollectorConfig {
            group_max_batches: 2,
            group_max_delay_ms: 2_000,
            ..config()
        },
        None,
        vec![Box::new(PausedPreflight {
            ready: Some(ready),
            resume: paused,
        })],
    )
    .unwrap();
    for i in 1..=2 {
        let ack = collector
            .submit(batch(i), AckPolicy::Enqueued, deadline())
            .await;
        assert_eq!(ack.status, Status::Ok as i32);
    }
    tokio::time::timeout(Duration::from_secs(3), started)
        .await
        .unwrap()
        .unwrap();
    collector.shutdown(Instant::now()).await;
    resume.send(()).unwrap();
    until(|| collector.diagnostics().pending_batches == 0).await;
    let d = collector.diagnostics();
    assert_eq!(d.clickhouse_confirmed_batches, 0);
    assert_eq!(d.dropped_after_acceptance, 2);
    assert_eq!(d.last_write_error.unwrap().kind, ErrorKind::Timeout);
}

#[tokio::test]
async fn multi_source_group_preserves_rows_and_low_traffic_age_flushes() {
    let record = Arc::new(Record::default());
    let mut cfg = config();
    cfg.group_max_delay_ms = 100;
    let collector = setup(cfg, record.clone());
    let a = batch(1);
    let b = batch(2);
    collector
        .submit(a.clone(), AckPolicy::Enqueued, deadline())
        .await;
    collector
        .submit(b.clone(), AckPolicy::Enqueued, deadline())
        .await;
    until(|| collector.diagnostics().clickhouse_confirmed_batches == 2).await;
    let groups = record.groups.lock().unwrap().clone();
    assert_eq!(groups.len(), 1);
    assert_eq!(&*groups[0][0], &a);
    assert_eq!(&*groups[0][1], &b);
    collector.shutdown(deadline()).await;
}

struct TestServer {
    address: std::net::SocketAddr,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl TestServer {
    async fn start(collector: &Collector, bind: &str) -> Self {
        let listener = TcpListener::bind(bind).await.unwrap();
        // Connect locally even when testing a wildcard bind.
        let address = ([127, 0, 0, 1], listener.local_addr().unwrap().port()).into();
        let (stop, stopped) = oneshot::channel();
        let collector = collector.clone();
        let task = tokio::spawn(async move {
            collector
                .serve(listener, async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        Self {
            address,
            stop,
            task,
        }
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), self.task)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_wildcard_bind_auth_limits_roundtrip_and_hostname() {
    use metrics_summary_sink_remote::{Endpoint, RemoteConfig, RemoteSink};
    let record = Arc::new(Record::default());
    let mut cfg = config();
    cfg.max_encoded_bytes = 4096;
    let collector = setup(cfg, record.clone());
    let server = TestServer::start(&collector, "0.0.0.0:0").await;
    let address = server.address;
    let url = format!("http://{address}/v1/batches");
    let client = reqwest::Client::new();
    assert_eq!(
        client
            .post(&url)
            .body("invalid data")
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        client
            .post(&url)
            .bearer_auth("secret")
            .header("content-type", metrics_summary_protocol::CONTENT_TYPE)
            .header("content-encoding", "gzip")
            .body("invalid data")
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    let payload = metrics_summary_protocol::encode_request(
        &batch(8),
        AckPolicy::Enqueued,
        &collector.config().protocol_limits(),
    )
    .unwrap();
    assert_eq!(payload[0], 0x98, "requests must be MessagePack arrays");
    let mut trailing = payload.clone();
    trailing.push(0xc0);
    for (content_type, body) in [
        ("application/x-protobuf", payload),
        ("application/msgpack", vec![0xc1]),
        ("application/msgpack", trailing),
    ] {
        let response = client
            .post(&url)
            .bearer_auth("secret")
            .header("content-type", content_type)
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400);
        assert_eq!(response.headers()["content-type"], "application/msgpack");
        let bytes = response.bytes().await.unwrap();
        assert_eq!(bytes[0], 0x95, "ACKs must be MessagePack arrays");
        let ack = metrics_summary_protocol::decode_ack(&bytes).unwrap();
        assert_eq!(ack.status, Status::Invalid as i32);
    }
    let mut invalid = batch(9).into_data();
    invalid.rows[0].labels = invalid.rows[0]
        .labels
        .with("route\n".into(), "/health".into());
    let invalid = Batch::from(invalid);
    let invalid = metrics_summary_protocol::encode_wire_request(
        &metrics_summary_protocol::request(&invalid, AckPolicy::Enqueued),
    )
    .unwrap();
    assert_eq!(
        client
            .post(&url)
            .bearer_auth("secret")
            .header("content-type", metrics_summary_protocol::CONTENT_TYPE)
            .body(invalid)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    assert_eq!(collector.diagnostics().accepted_batches, 0);
    assert_eq!(collector.diagnostics().rejected_requests, 6);
    let oversized = client
        .post(&url)
        .bearer_auth("secret")
        .header("content-type", metrics_summary_protocol::CONTENT_TYPE)
        .body(vec![0; 4097])
        .send()
        .await
        .unwrap();
    assert_eq!(oversized.status(), 413);
    assert_eq!(collector.diagnostics().rejected_requests, 7);
    let mut b = batch(1).into_data();
    // An instantaneous collection window is valid and must survive MessagePack.
    b.duration_ns = 0;
    b.rows[0].labels = [
        ("route".into(), "/health".into()),
        ("http.method".into(), "GET".into()),
        ("区域".into(), "华东".into()),
    ]
    .into();
    let b = Batch::from(b);
    let expect = b.clone();
    tokio::task::spawn_blocking(move || {
        let mut cfg = RemoteConfig::new(Endpoint::Http(url));
        cfg.bearer_token = Some("secret".into());
        cfg.ack_policy = AckPolicy::ClickHouseConfirmed;
        let mut sink = RemoteSink::new(cfg).unwrap();
        sink.write(Arc::new(b), deadline()).unwrap();
    })
    .await
    .unwrap();
    assert_eq!(&*record.groups.lock().unwrap()[0][0], &expect);
    assert_eq!(
        record.groups.lock().unwrap()[0][0].source.hostname,
        "machine-42"
    );
    server.stop().await;
    assert!(collector.shutdown(deadline()).await.drained);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tcp_wildcard_bind_half_frame_reconnect_auth_and_large_values_roundtrip() {
    use metrics_summary_sink_remote::{Endpoint, RemoteConfig, RemoteSink};
    let record = Arc::new(Record::default());
    let collector = setup(config(), record.clone());
    let server = TestServer::start(&collector, "0.0.0.0:0").await;
    let address = server.address;
    let mut magic = [0; 4];
    let mut unauthorized = TcpStream::connect(address).await.unwrap();
    unauthorized.write_all(b"MXS1\0\x05wrong").await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), unauthorized.read_exact(&mut magic))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&magic, b"NOPE");
    drop(unauthorized);
    assert_eq!(collector.diagnostics().rejected_requests, 0);
    let mut oversized = TcpStream::connect(address).await.unwrap();
    oversized.write_all(b"MXS1\0\x06secret").await.unwrap();
    oversized.read_exact(&mut magic).await.unwrap();
    oversized.write_u32(u32::MAX).await.unwrap();
    until(|| collector.diagnostics().rejected_requests == 1).await;
    drop(oversized);
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket.write_all(b"MXS1\0\x06secret").await.unwrap();
    socket.read_exact(&mut magic).await.unwrap();
    assert_eq!(&magic, b"MXS1");
    socket.write_u32(100).await.unwrap();
    socket.write_all(&[1, 2, 3]).await.unwrap();
    drop(socket);
    until(|| collector.diagnostics().rejected_requests == 2).await;
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket.write_all(b"MXS1\0\x06secret").await.unwrap();
    socket.read_exact(&mut magic).await.unwrap();
    assert_eq!(&magic, b"MXS1");
    let mut trailing = metrics_summary_protocol::encode_request(
        &batch(8),
        AckPolicy::Enqueued,
        &collector.config().protocol_limits(),
    )
    .unwrap();
    trailing.push(0xc0);
    for body in [vec![0xc1], trailing] {
        socket.write_u32(body.len() as u32).await.unwrap();
        socket.write_all(&body).await.unwrap();
        let length = socket.read_u32().await.unwrap() as usize;
        assert!(length <= metrics_summary_protocol::MAX_ACK_BYTES);
        let mut bytes = vec![0; length];
        socket.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes[0], 0x95, "TCP ACKs must carry MessagePack");
        let ack = metrics_summary_protocol::decode_ack(&bytes).unwrap();
        assert_eq!(ack.status, Status::Invalid as i32);
    }
    assert_eq!(collector.diagnostics().accepted_batches, 0);
    assert_eq!(collector.diagnostics().rejected_requests, 4);
    drop(socket);
    let mut b = batch(1).into_data();
    // Exercise exact unsigned duration transport beyond the signed/Float64 ranges.
    b.duration_ns = u64::MAX;
    b.rows[0].labels = [
        ("route".into(), "/health".into()),
        ("http.method".into(), "GET".into()),
        ("区域".into(), "华东".into()),
    ]
    .into();
    let b = Batch::from(b);
    let expect = b.clone();
    tokio::task::spawn_blocking(move || {
        let mut cfg = RemoteConfig::new(Endpoint::Tcp(address));
        cfg.bearer_token = Some("secret".into());
        cfg.ack_policy = AckPolicy::ClickHouseConfirmed;
        let mut sink = RemoteSink::new(cfg).unwrap();
        sink.write(Arc::new(b.clone()), deadline()).unwrap();
        sink.write(Arc::new(b), deadline()).unwrap();
    })
    .await
    .unwrap();
    assert_eq!(collector.diagnostics().accepted_batches, 1);
    assert_eq!(&*record.groups.lock().unwrap()[0][0], &expect);
    server.stop().await;
    assert!(collector.shutdown(deadline()).await.drained);
}

async fn recorder_near_retained_limit_reaches_collector(use_tcp: bool) {
    use metrics_exporter_summary::{metrics, Builder, Config};
    use metrics_summary_sink_remote::{Endpoint, RemoteConfig, RemoteSink};

    const ROWS: usize = 10_000;
    let record = Arc::new(Record::default());
    let collector = setup(config(), record.clone());
    let server = TestServer::start(&collector, "127.0.0.1:0").await;
    let address = server.address;
    tokio::task::spawn_blocking(move || {
        let endpoint = if use_tcp {
            Endpoint::Tcp(address)
        } else {
            Endpoint::Http(format!("http://{address}/v1/batches"))
        };
        let mut remote = RemoteConfig::new(endpoint);
        remote.bearer_token = Some("secret".into());
        remote.ack_policy = AckPolicy::ClickHouseConfirmed;
        let (recorder, control) = Builder::new(Source {
            application: "a".into(),
            instance: "i".into(),
            hostname: "h".into(),
            attributes: BTreeMap::new(),
        })
        .config(Config {
            collect_interval: None,
            max_write_attempts: 1,
            ..Default::default()
        })
        .build(RemoteSink::new(remote).unwrap())
        .unwrap();
        metrics::with_local_recorder(&recorder, || {
            // Exercise both the row ceiling and >90% of the default byte budget.
            for index in 0..ROWS {
                metrics::counter!(
                    format!("metric{index}"),
                    "host" => "h",
                    "instance" => "i",
                    "pod" => "",
                    "tag" => "",
                    "thread" => "",
                    "uid" => "u".repeat(438),
                    "statusCode" => "",
                    "mount_name" => "",
                    "io" => ""
                )
                .increment(1);
            }
        });
        assert_eq!(control.diagnostics().registered_series, ROWS as u64);
        assert_eq!(control.diagnostics().registrations_rejected, 0);
        let report = control.shutdown(Duration::from_secs(10)).unwrap();
        assert!(
            report.is_success(),
            "{report:?}; {:?}",
            control.last_write_error()
        );
        assert_eq!(report.written_batches, 1);
        assert_eq!(control.diagnostics().retries, 0);
    })
    .await
    .unwrap();
    {
        let groups = record.groups.lock().unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].len(), 1);
        let received = &groups[0][0];
        assert_eq!(received.rows.len(), ROWS);
        let limit = metrics_summary_core::ValidationLimits::default().max_batch_bytes;
        assert!(received.estimated_bytes() <= limit);
        assert!(received.estimated_bytes() >= limit * 9 / 10);
        for row in &received.rows {
            assert_eq!(row.labels.len(), 9);
            assert_eq!(row.value, MetricValue::CounterDelta { delta_value: 1 });
        }
    }
    assert_eq!(collector.diagnostics().clickhouse_confirmed_batches, 1);
    server.stop().await;
    assert!(collector.shutdown(deadline()).await.drained);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_recorder_near_default_retained_limit_roundtrips() {
    recorder_near_retained_limit_reaches_collector(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tcp_recorder_near_default_retained_limit_roundtrips() {
    recorder_near_retained_limit_reaches_collector(true).await;
}

#[tokio::test]
async fn storage_encoding_budget_rejects_single_batch_and_splits_groups() {
    let a = batch(1);
    let size =
        metrics_summary_sink_clickhouse::encoded_batch_bytes(&a, &config().validation).unwrap();
    let mut cfg = config();
    cfg.group_max_encoded_bytes = size - 1;
    let collector = setup(cfg, Arc::new(Record::default()));
    assert_eq!(
        collector
            .submit(a.clone(), AckPolicy::Enqueued, deadline())
            .await
            .status,
        Status::Invalid as i32
    );
    assert_eq!(collector.diagnostics().accepted_batches, 0);
    collector.shutdown(deadline()).await;
    let record = Arc::new(Record::default());
    let mut cfg = config();
    cfg.group_max_encoded_bytes = size + 1;
    let collector = setup(cfg, record.clone());
    collector.submit(a, AckPolicy::Enqueued, deadline()).await;
    collector
        .submit(batch(2), AckPolicy::Enqueued, deadline())
        .await;
    assert!(collector.shutdown(deadline()).await.drained);
    assert_eq!(record.groups.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn diagnostic_error_reason_is_bounded_redacted_and_survives_recovery() {
    struct FailsOnce(bool);
    impl GroupWriter for FailsOnce {
        fn write_group(&mut self, _: &[PreparedBatch], _: Instant) -> Result<(), WriteError> {
            if self.0 {
                self.0 = false;
                Err(WriteError::new(
                    ErrorKind::Retryable,
                    CommitOutcome::Unknown,
                    format!("token secret {}", "详细错误".repeat(2000)),
                ))
            } else {
                Ok(())
            }
        }
    }
    let collector = Collector::new(
        config(),
        Some("secret".into()),
        vec![Box::new(FailsOnce(true))],
    )
    .unwrap();
    assert_eq!(
        collector
            .submit(batch(1), AckPolicy::ClickHouseConfirmed, deadline())
            .await
            .status,
        Status::Ok as i32
    );
    let diagnostic = collector.diagnostics();
    let error = diagnostic.last_write_error.unwrap();
    assert_eq!(error.kind, ErrorKind::Retryable);
    assert_eq!(error.outcome, CommitOutcome::Unknown);
    assert!(error.message.len() <= 1024);
    assert!(!error.message.contains("secret"));
    assert!(error.unix_time_ms > 0);
    assert!(diagnostic.last_confirmed_unix_ms.is_some());
    collector.shutdown(deadline()).await;
}

#[test]
fn extreme_resource_configuration_is_rejected_before_semaphore_construction() {
    for cfg in [
        CollectorConfig {
            max_connections: usize::MAX,
            ..config()
        },
        CollectorConfig {
            max_requests: usize::MAX,
            ..config()
        },
        CollectorConfig {
            request_timeout_ms: u64::MAX,
            ..config()
        },
        CollectorConfig {
            max_encoded_bytes: usize::MAX,
            ..config()
        },
        CollectorConfig {
            max_pending_batches: usize::MAX,
            dedup_capacity: 1,
            ..config()
        },
    ] {
        let result = std::panic::catch_unwind(|| {
            Collector::new(
                cfg,
                None,
                vec![Box::new(Writer(Arc::new(Record::default())))],
            )
        });
        assert!(result.is_ok());
        assert!(result.unwrap().is_err());
    }
}

#[tokio::test]
async fn fragmented_tcp_prefix_and_token_do_not_block_other_connections() {
    let mut cfg = config();
    cfg.max_connections = 2;
    let collector = setup(cfg, Arc::new(Record::default()));
    let server = TestServer::start(&collector, "127.0.0.1:0").await;
    let mut tcp = TcpStream::connect(server.address).await.unwrap();
    tcp.write_all(b"M").await.unwrap();
    until(|| collector.shared().connections.available_permits() == 1).await;

    // One task waits for the rest of the magic while a second one progresses.
    let mut http = TcpStream::connect(server.address).await.unwrap();
    http.write_all(b"GE").await.unwrap();
    until(|| collector.shared().connections.available_permits() == 0).await;
    http.write_all(b"T /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    http.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");

    for chunk in [b"XS".as_slice(), b"1\0\x06sec", b"ret"] {
        tcp.write_all(chunk).await.unwrap();
        tokio::task::yield_now().await;
    }
    let mut reply = [0; 4];
    tcp.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"MXS1");
    server.stop().await;
    assert!(collector.shutdown(deadline()).await.drained);
}

#[tokio::test]
async fn protocol_detection_counts_toward_the_first_http_header_timeout() {
    let (collector, server, mut http) = slow_http_prefix().await;
    // The prefix took 20 of 30 seconds. Leave the header terminator missing.
    http.write_all(b"ET /healthz HTTP/1.1\r\nHost: localhost\r\n")
        .await
        .unwrap();
    elapse_http_time(15).await;
    until(|| collector.shared().connections.available_permits() == 1).await;
    server.stop().await;
    assert!(collector.shutdown(deadline()).await.drained);
}

#[tokio::test]
async fn keep_alive_renews_the_full_http_header_timeout() {
    let (collector, server, mut http) = slow_http_prefix().await;
    http.write_all(b"ET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    const OK: &str = "HTTP/1.1 200 OK\r\n";
    let mut status = [0; OK.len()];
    http.read_exact(&mut status).await.unwrap();
    assert_eq!(&status, OK.as_bytes());

    // The next header has a full 30 seconds, even though the first had only 10 left.
    http.write_all(b"G").await.unwrap();
    elapse_http_time(25).await;
    http.write_all(b"ET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = String::new();
    http.read_to_string(&mut response).await.unwrap();
    assert!(response.contains(OK), "{response}");
    server.stop().await;
    assert!(collector.shutdown(deadline()).await.drained);
}

// Keep real time for socket I/O. With time paused, sleep lets the runtime
// process pending connection tasks and timers before advancing to the wakeup.
async fn elapse_http_time(seconds: u64) {
    tokio::time::pause();
    tokio::time::sleep(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

async fn slow_http_prefix() -> (Collector, TestServer, TcpStream) {
    let mut cfg = config();
    cfg.max_connections = 1;
    cfg.request_timeout_ms = 30_000;
    let collector = setup(cfg, Arc::new(Record::default()));
    let server = TestServer::start(&collector, "127.0.0.1:0").await;
    let mut http = TcpStream::connect(server.address).await.unwrap();
    http.set_nodelay(true).unwrap();
    http.write_all(b"G").await.unwrap();
    until(|| collector.shared().connections.available_permits() == 0).await;
    elapse_http_time(20).await;
    (collector, server, http)
}

#[tokio::test]
async fn partial_handshakes_release_capacity_on_timeout_and_shutdown() {
    let mut cfg = config();
    cfg.max_connections = 1;
    cfg.request_timeout_ms = 100;
    let collector = setup(cfg, Arc::new(Record::default()));
    let server = TestServer::start(&collector, "127.0.0.1:0").await;
    let mut stalled = TcpStream::connect(server.address).await.unwrap();
    stalled.write_all(b"MX").await.unwrap();
    let eof = tokio::time::timeout(Duration::from_secs(3), stalled.read_u8())
        .await
        .unwrap();
    assert_eq!(eof.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
    until(|| collector.shared().connections.available_permits() == 1).await;
    server.stop().await;
    assert!(collector.shutdown(deadline()).await.drained);

    let mut cfg = config();
    cfg.max_connections = 2;
    cfg.request_timeout_ms = 30_000;
    let collector = setup(cfg, Arc::new(Record::default()));
    let server = TestServer::start(&collector, "127.0.0.1:0").await;
    let mut prefix = TcpStream::connect(server.address).await.unwrap();
    prefix.write_all(b"M").await.unwrap();
    let mut token = TcpStream::connect(server.address).await.unwrap();
    token.write_all(b"MXS1\0\x06sec").await.unwrap();
    until(|| collector.shared().connections.available_permits() == 0).await;
    server.stop().await;
    assert_eq!(collector.shared().connections.available_permits(), 2);
    assert!(collector.shutdown(deadline()).await.drained);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completed_http_and_tcp_connections_release_the_single_shared_slot() {
    use metrics_summary_sink_remote::{Endpoint, RemoteConfig, RemoteSink};
    let mut cfg = config();
    cfg.max_connections = 1;
    let collector = setup(cfg, Arc::new(Record::default()));
    let server = TestServer::start(&collector, "127.0.0.1:0").await;
    let address = server.address;
    let client = reqwest::Client::new();
    for _ in 0..32 {
        let response = client
            .get(format!("http://{address}/healthz"))
            .header("connection", "close")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let _ = response.bytes().await.unwrap();
    }
    until(|| collector.shared().connections.available_permits() == 1).await;
    tokio::task::spawn_blocking(move || {
        for sequence in 1..=32 {
            let mut cfg = RemoteConfig::new(Endpoint::Tcp(address));
            cfg.bearer_token = Some("secret".into());
            let mut sink = RemoteSink::new(cfg).unwrap();
            sink.write(Arc::new(batch(sequence)), deadline()).unwrap();
        }
    })
    .await
    .unwrap();
    until(|| collector.shared().connections.available_permits() == 1).await;
    assert_eq!(collector.diagnostics().accepted_batches, 32);
    server.stop().await;
    assert!(collector.shutdown(deadline()).await.drained);
}

#[test]
fn dedup_retries_replace_only_their_own_expiry_and_never_evict_pending() {
    let mut cache = Dedup::default();
    let first = batch(1).id;
    let retry = batch(2).id;
    let pending = batch(3).id;
    let next = batch(4).id;
    let at = Instant::now();
    let ttl = Duration::from_secs(10);
    const CAP: usize = 3;

    for id in [first, retry, pending] {
        assert!(cache.admit(id, [0; 32], CAP).is_some());
    }
    assert!(cache.admit(next, [0; 32], CAP).is_none());
    cache.finish(first, Completion::Written, at);
    for i in 1..100 {
        cache.finish(
            retry,
            Completion::Dropped {
                unknown: false,
                message: String::new(),
            },
            at + Duration::from_millis(i),
        );
        assert!(cache.admit(retry, [0; 32], CAP).is_some());
        assert_eq!(cache.completed.len(), 1);
        assert!(cache.entries.contains_key(&first));
    }

    cache.finish(retry, Completion::Written, at + Duration::from_secs(1));
    assert!(cache.admit(next, [0; 32], CAP).is_some());
    assert!(!cache.entries.contains_key(&first));
    cache.expire(at + ttl + Duration::from_millis(100), ttl);
    assert!(cache.entries.contains_key(&retry));
    cache.expire(at + ttl + Duration::from_secs(1), ttl);
    assert!(!cache.entries.contains_key(&retry));
    assert!(cache.completed.is_empty());
    assert!(cache.entries.contains_key(&pending));
    assert!(cache.entries.contains_key(&next));
}

#[tokio::test]
async fn optional_json_cache_counts_against_the_pending_budget_until_completion() {
    for cache_allowed in [false, true] {
        let b = batch(1);
        let bytes = b.estimated_bytes();
        let cfg = CollectorConfig {
            max_pending_bytes: if cache_allowed { 2 * bytes } else { bytes },
            ..config()
        };
        let record = Arc::new(Record::default());
        *record.block.lock().unwrap() = true;
        let collector = setup(cfg, record.clone());
        let ack = collector.submit(b, AckPolicy::Enqueued, deadline()).await;
        assert_eq!(ack.status, Status::Ok as i32);
        until(|| record.attempts.load(Ordering::SeqCst) == 1).await;
        let pending = collector.diagnostics().pending_bytes;
        if cache_allowed {
            assert!(pending > bytes && pending <= 2 * bytes);
        } else {
            assert_eq!(pending, bytes);
        }
        unblock(&record);
        assert!(collector.shutdown(deadline()).await.drained);
        assert_eq!(collector.diagnostics().pending_bytes, 0);
    }
}
