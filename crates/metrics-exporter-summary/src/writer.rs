use crate::{
    control::{FlushReport, Runtime, Ticket},
    diagnostics::{add, duration_ns},
    registry::Shared,
};
use metrics_summary_core::{Batch, BatchId, CommitOutcome, ErrorKind, Sink, WriteError};
use parking_lot::{Condvar, Mutex};
use std::{
    collections::VecDeque,
    hash::BuildHasher,
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};

#[derive(Default, Clone, Copy)]
pub(crate) struct Losses {
    // Sequences start at one. The sampler and writer process them in order,
    // so each can identify loss in the barrier's target without a history.
    pub last_loss_sequence: u64,
    pub batches: u64,
    pub rows: u64,
    pub samples: u64,
}
impl Losses {
    pub fn drop_batch(&mut self, batch: &Batch) {
        self.last_loss_sequence = batch.id.sequence;
        self.batches = self.batches.saturating_add(1);
        self.rows = self.rows.saturating_add(batch.rows.len() as u64);
        self.samples = self.samples.saturating_add(batch.histogram_samples());
    }
}
pub(crate) enum Work {
    Data {
        batch: Arc<Batch>,
        bytes: usize,
        born: Instant,
    },
    Barrier {
        ticket: Arc<Ticket>,
        target: BatchId,
        losses: Losses,
        shutdown: bool,
    },
}
#[derive(Default)]
pub(crate) struct Queue {
    state: Mutex<QueueState>,
    ready: Condvar,
}
#[derive(Default)]
struct QueueState {
    items: VecDeque<Work>,
    batches: usize,
    bytes: usize,
    aborted: bool,
}
impl Queue {
    pub fn push_batch(&self, shared: &Shared, batch: Arc<Batch>, born: Instant) -> bool {
        let bytes = batch.estimated_bytes();
        let mut state = self.state.lock();
        if state.aborted
            || state.batches >= shared.config.queue_max_batches
            || state.bytes.saturating_add(bytes) > shared.config.queue_max_bytes
        {
            return false;
        }
        state.batches += 1;
        state.bytes += bytes;
        state.items.push_back(Work::Data { batch, bytes, born });
        shared
            .diagnostics
            .queued_batches
            .store(state.batches as u64, Ordering::Relaxed);
        shared
            .diagnostics
            .queued_bytes
            .store(state.bytes as u64, Ordering::Relaxed);
        self.ready.notify_one();
        true
    }
    pub fn barrier(&self, work: Work) {
        let mut state = self.state.lock();
        if state.aborted {
            if let Work::Barrier { ticket, .. } = work {
                ticket.complete(Err(crate::ControlError::WorkerFailed));
            }
        } else {
            state.items.push_back(work);
            self.ready.notify_one();
        }
    }
    fn pop(&self) -> Option<Work> {
        let mut state = self.state.lock();
        loop {
            if let Some(work) = state.items.pop_front() {
                return Some(work);
            }
            if state.aborted {
                return None;
            }
            self.ready.wait(&mut state);
        }
    }
    fn release(&self, shared: &Shared, bytes: usize) {
        let mut state = self.state.lock();
        state.batches = state.batches.saturating_sub(1);
        state.bytes = state.bytes.saturating_sub(bytes);
        shared
            .diagnostics
            .queued_batches
            .store(state.batches as u64, Ordering::Relaxed);
        shared
            .diagnostics
            .queued_bytes
            .store(state.bytes as u64, Ordering::Relaxed);
    }
    pub fn abort(&self, shared: &Shared) {
        let mut state = self.state.lock();
        state.aborted = true;
        for work in state.items.drain(..) {
            match work {
                Work::Data { batch, .. } => record_drop(shared, &batch),
                Work::Barrier { ticket, .. } => {
                    ticket.complete(Err(crate::ControlError::WorkerFailed))
                }
            }
        }
        state.batches = 0;
        state.bytes = 0;
        shared
            .diagnostics
            .queued_batches
            .store(0, Ordering::Relaxed);
        shared.diagnostics.queued_bytes.store(0, Ordering::Relaxed);
        self.ready.notify_all();
    }
}
pub(crate) fn record_drop(shared: &Shared, batch: &Batch) {
    add(&shared.diagnostics.dropped_batches, 1);
    add(&shared.diagnostics.dropped_rows, batch.rows.len() as u64);
    add(
        &shared.diagnostics.dropped_histogram_samples,
        batch.histogram_samples(),
    );
}

pub(crate) fn run(runtime: Arc<Runtime>, mut sink: Box<dyn Sink>) {
    let shared = &runtime.shared;
    let mut losses = Losses::default();
    let mut written = 0u64;
    let mut failed = 0u64;
    let mut unknown = 0u64;
    let mut poisoned = false;
    while let Some(work) = runtime.queue.pop() {
        match work {
            Work::Data { batch, bytes, born } => {
                let started = Instant::now();
                let result = if poisoned {
                    Err(panic_error())
                } else {
                    write_with_retry(shared, &mut *sink, &batch, born, &mut poisoned)
                };
                shared
                    .diagnostics
                    .last_write_ns
                    .store(duration_ns(started.elapsed()), Ordering::Relaxed);
                match result {
                    Ok(()) => {
                        written = written.saturating_add(1);
                        add(&shared.diagnostics.written_batches, 1);
                        shared
                            .diagnostics
                            .last_success_unix_ns
                            .store(shared.clock.unix_nanos().max(0) as u64, Ordering::Relaxed);
                    }
                    Err(error) => {
                        shared.note_error(&error);
                        failed = failed.saturating_add(1);
                        if error.outcome == CommitOutcome::Unknown {
                            unknown = unknown.saturating_add(1);
                        }
                        losses.drop_batch(&batch);
                        record_drop(shared, &batch);
                    }
                }
                runtime.queue.release(shared, bytes);
            }
            Work::Barrier {
                ticket,
                target,
                losses: collection,
                shutdown,
            } => {
                let flush_error = if poisoned {
                    Some(panic_error())
                } else if Instant::now() >= ticket.deadline {
                    Some(WriteError::new(
                        ErrorKind::Timeout,
                        CommitOutcome::Unknown,
                        "sink flush deadline elapsed",
                    ))
                } else {
                    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        sink.flush(ticket.deadline)
                    })) {
                        Ok(result) => result.err(),
                        Err(_) => {
                            poisoned = true;
                            add(&shared.diagnostics.worker_panics, 1);
                            Some(panic_error())
                        }
                    }
                };
                if let Some(error) = &flush_error {
                    shared.note_error(error);
                }
                let report = FlushReport {
                    target,
                    target_succeeded: collection.last_loss_sequence != target.sequence
                        && losses.last_loss_sequence != target.sequence
                        && flush_error.is_none(),
                    completion_boundary: runtime.boundary.clone(),
                    collected_batches: target.sequence,
                    written_batches: written,
                    dropped_batches: losses.batches.saturating_add(collection.batches),
                    dropped_rows: losses.rows.saturating_add(collection.rows),
                    dropped_histogram_samples: losses.samples.saturating_add(collection.samples),
                    failed_batches: failed,
                    unknown_batches: unknown,
                    sink_flush_error: flush_error,
                };
                if shutdown {
                    // Drivers are initialized and destroyed on this same thread,
                    // before Closed is published or the shutdown waiter is released.
                    drop(sink);
                    shared.finish();
                    ticket.complete(Ok(report));
                    return;
                }
                ticket.complete(Ok(report));
            }
        }
    }
}

fn panic_error() -> WriteError {
    WriteError::new(
        ErrorKind::Permanent,
        CommitOutcome::Unknown,
        "sink panicked; further sink calls disabled",
    )
}
fn write_with_retry(
    shared: &Shared,
    sink: &mut dyn Sink,
    batch: &Arc<Batch>,
    born: Instant,
    poisoned: &mut bool,
) -> Result<(), WriteError> {
    let total_deadline = born + shared.config.retry_deadline;
    let mut last = WriteError::new(
        ErrorKind::Timeout,
        CommitOutcome::NotCommitted,
        "batch expired before write",
    );
    let mut outcome_unknown = false;
    for attempt in 0..shared.config.max_write_attempts {
        if Instant::now() >= total_deadline {
            break;
        }
        let deadline = total_deadline.min(Instant::now() + shared.config.write_timeout);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            sink.write(batch.clone(), deadline)
        }));
        match result {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(mut error)) => {
                add(&shared.diagnostics.write_failures, 1);
                outcome_unknown |= error.outcome == CommitOutcome::Unknown;
                if outcome_unknown {
                    error.outcome = CommitOutcome::Unknown;
                }
                shared.note_error(&error);
                let retry = error.is_retryable();
                last = error;
                if !retry {
                    break;
                }
            }
            Err(_) => {
                add(&shared.diagnostics.worker_panics, 1);
                *poisoned = true;
                return Err(panic_error());
            }
        }
        if attempt + 1 == shared.config.max_write_attempts {
            break;
        }
        let wait = retry_delay(&shared.config, batch.id, attempt);
        let remaining = total_deadline.saturating_duration_since(Instant::now());
        if wait >= remaining {
            break;
        }
        add(&shared.diagnostics.retries, 1);
        std::thread::sleep(wait);
    }
    Err(last)
}

fn retry_delay(config: &crate::Config, id: BatchId, attempt: usize) -> Duration {
    let base = config
        .retry_initial_backoff
        .saturating_mul(1u32 << attempt.min(30));
    // Jitter over the top fifth of the capped window. This preserves the
    // original [base, 1.25 * base] range until the ceiling hits the cap.
    let ceiling = base.saturating_add(base / 4).min(config.retry_max_backoff);
    // Aligned sampling can give many recorders the same sequence and attempt.
    let mix = foldhash::fast::FixedState::default().hash_one((id, attempt));
    ceiling - (ceiling / 5).mul_f64((mix % 1000) as f64 / 1000.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Config;
    use uuid::Uuid;

    #[test]
    fn retry_jitter_spreads_sessions_even_at_the_cap() {
        let config = Config::default();
        for (attempt, lower, upper) in [(0, 100, 125), (1, 200, 250), (5, 1600, 2000)] {
            let range = Duration::from_millis(lower)..=Duration::from_millis(upper);
            let delays = (1..=16)
                .map(|session| {
                    let id = BatchId {
                        source_session_id: Uuid::from_u128(session),
                        sequence: 1,
                    };
                    let delay = retry_delay(&config, id, attempt);
                    assert_eq!(retry_delay(&config, id, attempt), delay);
                    assert!(range.contains(&delay));
                    delay
                })
                .collect::<std::collections::BTreeSet<_>>();
            assert!(delays.len() > 1);
        }
    }

    #[test]
    fn retry_delay_stays_positive_and_bounded_at_extreme_limits() {
        let id = BatchId {
            source_session_id: Uuid::nil(),
            sequence: u64::MAX,
        };
        for cap in [Duration::from_nanos(1), Duration::MAX] {
            let config = Config {
                retry_initial_backoff: cap,
                retry_max_backoff: cap,
                ..Config::default()
            };
            let delay = retry_delay(&config, id, usize::MAX);
            assert!((cap - cap / 5..=cap).contains(&delay));
        }
    }
}
