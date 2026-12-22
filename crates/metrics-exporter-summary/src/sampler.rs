use crate::{
    control::{Command, ControlError, Runtime},
    diagnostics::{add, duration_ns},
    histogram::{Accumulator, MAX_EXACT_DIGEST_COUNT},
    registry::CLOSED,
    writer::{record_drop, Losses, Work},
};
use crossbeam_channel::{Receiver, RecvTimeoutError};
use metrics_summary_core::{Batch, BatchId, MetricValue, Row, MODEL_VERSION};
use std::{
    sync::{atomic::Ordering, Arc},
    time::Instant,
};
use tdigest::TDigest;

pub(crate) fn run(runtime: Arc<Runtime>, commands: Receiver<Command>) {
    let next_deadline = || {
        runtime.shared.config.collect_interval.map(|interval| {
            let delay = runtime.shared.clock.time_until_next_interval(interval);
            Instant::now() + delay
        })
    };
    let mut next = next_deadline();
    let mut previous_finished = runtime.shared.started_at;
    let mut losses = Losses::default();
    loop {
        if runtime.shared.lifecycle.load(Ordering::Acquire) == CLOSED {
            return;
        }
        if !runtime.shared.running() {
            for command in commands.try_iter() {
                if let Command::Flush(ticket) = command {
                    ticket.complete(Err(ControlError::Closing));
                }
            }
            let ticket = runtime.ensure_shutdown();
            runtime.shared.seal_scalars();
            let target = collect(&runtime, &mut previous_finished, &mut losses);
            ticket.set_target(target);
            runtime.queue.barrier(Work::Barrier {
                ticket,
                target,
                losses,
                shutdown: true,
            });
            return;
        }
        let command = match next {
            Some(next) => match commands.recv_deadline(next) {
                Ok(command) => Some(command),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => {
                    runtime.shared.close_admission();
                    continue;
                }
            },
            None => match commands.recv() {
                Ok(command) => Some(command),
                Err(_) => {
                    runtime.shared.close_admission();
                    continue;
                }
            },
        };
        match command {
            Some(Command::Wake) => continue,
            Some(Command::Flush(ticket)) => {
                if !runtime.shared.running() {
                    ticket.complete(Err(ControlError::Closing));
                    continue;
                }
                if Instant::now() >= ticket.deadline {
                    ticket.complete(Err(ControlError::Timeout {
                        target: None,
                        unconfirmed_batches: runtime
                            .shared
                            .diagnostics
                            .queued_batches
                            .load(Ordering::Relaxed),
                    }));
                    continue;
                }
                let target = collect(&runtime, &mut previous_finished, &mut losses);
                ticket.set_target(target);
                runtime.queue.barrier(Work::Barrier {
                    ticket,
                    target,
                    losses,
                    shutdown: false,
                });
            }
            None => {
                collect(&runtime, &mut previous_finished, &mut losses);
            }
        }
        // Re-align after both periodic and manual collections. Skip boundaries
        // crossed during collection instead of replaying missed windows.
        next = next_deadline();
    }
}

// Bound raw scratch space per series. A single larger tail already has its
// own allocation and can be compressed directly, without a second copy.
const TAIL_CHUNK: usize = 4096;

fn summarize(shards: Vec<Accumulator>, compression: usize) -> Result<MetricValue, u64> {
    let count = shards
        .iter()
        .fold(0u64, |n, shard| n.saturating_add(shard.count));
    if count > MAX_EXACT_DIGEST_COUNT {
        return Err(count);
    }
    let mut sum = 0.;
    let mut min = f64::INFINITY;
    let mut max = f64::NEG_INFINITY;
    let mut digests = Vec::new();
    let mut tail = Vec::new();
    let compress = |values| TDigest::new_with_size(compression).merge_unsorted(values);
    for shard in shards {
        sum += shard.sum;
        if !sum.is_finite() {
            return Err(count);
        }
        min = min.min(shard.min);
        max = max.max(shard.max);
        let background = shard.background.map(|target| {
            Arc::try_unwrap(target)
                .expect("compressor fence completed")
                .into_inner()
        });
        let digest = match (shard.digest, background) {
            (Some(inline), worker) => {
                digests.extend(worker);
                Some(*inline)
            }
            (None, worker) => worker,
        };
        if let Some(digest) = digest {
            digests.push(if shard.pending.is_empty() {
                digest
            } else {
                digest.merge_unsorted(shard.pending)
            });
        } else {
            if !tail.is_empty() && tail.len() + shard.pending.len() > TAIL_CHUNK {
                digests.push(compress(std::mem::take(&mut tail)));
            }
            if tail.is_empty() {
                tail = shard.pending;
            } else {
                tail.extend_from_slice(&shard.pending);
            }
        }
    }
    if !tail.is_empty() {
        digests.push(compress(tail));
    }
    let mut digest = if digests.len() == 1 {
        digests.pop().unwrap()
    } else {
        TDigest::merge_digests(digests)
    };
    digest.flush();
    let value = MetricValue::HistogramSummary {
        count,
        sum,
        min,
        p50: digest.estimate_quantile(0.5).ok_or(count)?,
        p90: digest.estimate_quantile(0.9).ok_or(count)?,
        p95: digest.estimate_quantile(0.95).ok_or(count)?,
        p99: digest.estimate_quantile(0.99).ok_or(count)?,
        max,
    };
    value.validate().map_err(|_| count)?;
    Ok(value)
}

fn collect(runtime: &Runtime, previous_finished: &mut Instant, losses: &mut Losses) -> BatchId {
    let shared = &runtime.shared;
    let born = Instant::now();
    let (epoch, mut producers) = {
        let mut registry = shared.registry.lock();
        let epoch = registry.epoch;
        registry.epoch = epoch.checked_add(1).expect("collection sequence exhausted");
        (
            epoch,
            registry.producers.values().cloned().collect::<Vec<_>>(),
        )
    };
    producers.sort_unstable_by_key(|producer| producer.id);
    // Group directly by dense histogram index, preserving producer order.
    // Grow buckets outside the producer lock. Reuse one scratch vector.
    let mut windows: Vec<Vec<Accumulator>> = Vec::new();
    let mut active_histograms = 0;
    let mut swapped = Vec::new();
    let mut retired = Vec::new();
    for producer in &producers {
        if let Some(len) = producer.drain(&mut swapped) {
            retired.push((producer.id, len));
        }
        for (index, state) in swapped.drain(..) {
            if index >= windows.len() {
                windows.resize_with(index + 1, Vec::new);
            }
            let shards = &mut windows[index];
            active_histograms += usize::from(shards.is_empty());
            shards.push(state);
        }
    }
    // Take the series snapshot after the producer scans so it covers even
    // histograms first registered on a live producer during this collection.
    let (series, scalar_count) = {
        let mut registry = shared.registry.lock();
        for (id, len) in retired {
            if registry.producers.remove(&id).is_some() {
                shared
                    .diagnostics
                    .active_shards
                    .fetch_sub(len as u64, Ordering::Relaxed);
            }
        }
        let scalar_count = registry.scalar_count();
        let series = if scalar_count == 0 && active_histograms == 0 {
            Vec::new()
        } else {
            registry.series.values().cloned().collect()
        };
        (series, scalar_count)
    };
    drop(producers);
    // Spare row capacity counts against queue and retention budgets.
    let mut rows: Vec<Row> = Vec::with_capacity(scalar_count + active_histograms);
    if scalar_count > 0 {
        for series in &series {
            if let Some(value) = series.scalar.sample() {
                rows.push(series.row(value));
            }
        }
    }
    if let Some(compressor) = &shared.compressor {
        compressor.fence();
    }
    let id = BatchId {
        source_session_id: shared.session,
        sequence: epoch + 1,
    };
    for series in &series {
        let Some(shards) = series
            .histogram_index
            .and_then(|index| windows.get_mut(index))
        else {
            continue;
        };
        if shards.is_empty() {
            continue;
        }
        match summarize(std::mem::take(shards), shared.config.digest_compression) {
            Ok(value) => rows.push(series.row(value)),
            Err(count) => {
                losses.last_loss_sequence = id.sequence;
                losses.rows = losses.rows.saturating_add(1);
                losses.samples = losses.samples.saturating_add(count);
                add(&shared.diagnostics.dropped_rows, 1);
                add(&shared.diagnostics.dropped_histogram_samples, count);
                add(&shared.diagnostics.arithmetic_overflows, 1);
            }
        }
    }
    rows.sort_unstable_by_key(|row| row.metric_id);
    // Finish this logical observation window after scanning and summarizing.
    // Use a monotonic clock for its span; wall-clock adjustments only affect
    // the timestamp. Advance even when publication later drops this batch.
    let timestamp = shared.clock.unix_nanos();
    let finished = Instant::now();
    let span_ns = duration_ns(finished.saturating_duration_since(*previous_finished));
    *previous_finished = finished;
    let batch = Arc::new(Batch::from(metrics_summary_core::BatchData {
        model_version: MODEL_VERSION,
        id,
        source: shared.source.clone(),
        timestamp,
        duration_ns: span_ns,
        rows,
    }));
    add(&shared.diagnostics.collected_batches, 1);
    if batch
        .validate_for_recorder(&shared.config.validation)
        .is_err()
        || !runtime.queue.push_batch(shared, batch.clone(), born)
    {
        losses.drop_batch(&batch);
        record_drop(shared, &batch);
    }
    let elapsed = born.elapsed();
    shared
        .diagnostics
        .last_collection_ns
        .store(duration_ns(elapsed), Ordering::Relaxed);
    if shared
        .config
        .collect_interval
        .is_some_and(|interval| elapsed > interval)
    {
        add(&shared.diagnostics.collection_overruns, 1);
    }
    id
}
