use crate::{
    diagnostics::add,
    registry::{is_suppressed, Series, Shared},
};
use metrics::HistogramFn;
use parking_lot::Mutex;
use std::{
    cell::RefCell,
    collections::{BTreeMap, VecDeque},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Weak,
    },
};
use tdigest::TDigest;
use uuid::Uuid;

const PAGE_SIZE: usize = 64;
pub(crate) const MAX_EXACT_DIGEST_COUNT: u64 = 1 << 53;
thread_local! { static THREAD_STATE: RefCell<ThreadState> = RefCell::default(); }

// TLS never owns pages or shard storage. Even a long-lived, idle thread cannot
// keep a closed recorder's directory (or any of its buffers) alive.
#[derive(Default)]
struct ThreadState {
    sessions: BTreeMap<Uuid, Weak<Producer>>,
}

impl Drop for ThreadState {
    fn drop(&mut self) {
        for producer in self.sessions.values().filter_map(Weak::upgrade) {
            producer.ended.store(true, Ordering::Release);
        }
    }
}

pub(crate) struct Producer {
    pub id: u64,
    ended: AtomicBool,
    directory: Mutex<Directory>,
}

type Page = [Option<Box<Accumulator>>; PAGE_SIZE];

#[derive(Default)]
struct Directory {
    pages: Vec<Option<Box<Page>>>,
    // Exactly one entry per nonempty shard. A record after a swap goes to
    // the back, beyond the prefix that the sampler is currently draining.
    active: VecDeque<usize>,
    len: usize,
}

impl Directory {
    #[cold]
    fn insert(&mut self, handle: &HistogramHandle, observations: u64) -> Option<()> {
        let shared = &handle.shared;
        if shared
            .diagnostics
            .active_shards
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < shared.config.max_shards as u64).then_some(n + 1)
            })
            .is_err()
        {
            add(&shared.diagnostics.shards_rejected, observations);
            return None;
        }
        let index = handle.series.histogram_index.expect("histogram handle");
        let page = index / PAGE_SIZE;
        if self.pages.len() <= page {
            self.pages.resize_with(page + 1, || None);
        }
        let slots = self.pages[page].get_or_insert_with(|| Box::new(std::array::from_fn(|_| None)));
        slots[index % PAGE_SIZE] = Some(Box::default());
        self.len += 1;
        Some(())
    }

    fn get(&mut self, index: usize) -> Option<&mut Accumulator> {
        self.pages.get_mut(index / PAGE_SIZE)?.as_mut()?[index % PAGE_SIZE].as_deref_mut()
    }

    fn activate(
        &mut self,
        handle: &HistogramHandle,
        observations: u64,
    ) -> Option<&mut Accumulator> {
        let index = handle.series.histogram_index.expect("histogram handle");
        if self.get(index).is_none() {
            self.insert(handle, observations)?;
        }
        let Self { pages, active, .. } = self;
        let shard = pages[index / PAGE_SIZE].as_mut().unwrap()[index % PAGE_SIZE]
            .as_mut()
            .unwrap();
        if shard.count == 0 {
            active.push_back(index);
        }
        Some(shard)
    }
}

impl Producer {
    pub fn synchronize(&self) {
        drop(self.directory.lock());
    }

    /// Drain just the active prefix, yielding the lock between chunks. An exit
    /// *after* we freeze this prefix must leave the producer for the next scan.
    pub fn drain(&self, out: &mut Vec<(usize, Accumulator)>) -> Option<usize> {
        let (mut remaining, retired) = {
            let dir = self.directory.lock();
            let ended = self.ended.load(Ordering::Acquire);
            (dir.active.len(), ended.then_some(dir.len))
        };
        out.reserve(remaining);
        while remaining != 0 {
            let mut dir = self.directory.lock();
            let chunk = remaining.min(32);
            for _ in 0..chunk {
                let index = dir.active.pop_front().unwrap();
                let state = std::mem::take(dir.get(index).unwrap());
                out.push((index, state));
            }
            remaining -= chunk;
        }
        retired
    }
}

pub(crate) struct Accumulator {
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    // Sparse shards never allocate a digest. The sampler can compress their
    // tails together instead of constructing a digest per producer.
    pub digest: Option<Box<TDigest>>,
    pub background: Option<crate::compression::Destination>,
    pub pending: Vec<f64>,
}

impl Default for Accumulator {
    fn default() -> Self {
        Self {
            count: 0,
            sum: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            digest: None,
            background: None,
            pending: Vec::new(),
        }
    }
}

impl Accumulator {
    fn compress(&mut self, shared: &Shared) {
        let compression = shared.config.digest_compression;
        if let Some(compressor) = &shared.compressor {
            if compressor.submit(&mut self.pending, &mut self.background, compression) {
                return;
            }
            // Never lock a busy worker's digest from the producer. Merge
            // the two partial digests once on the sampler, after the fence.
            add(&shared.diagnostics.compression_fallbacks, 1);
        }
        let digest = self
            .digest
            .get_or_insert_with(|| Box::new(TDigest::new_with_size(compression)));
        **digest = digest.merge_unsorted(std::mem::take(&mut self.pending));
    }
}

pub(crate) struct HistogramHandle {
    pub shared: Arc<Shared>,
    pub series: Arc<Series>,
}
impl HistogramHandle {
    fn producer(&self, observations: u64) -> Option<Arc<Producer>> {
        let result = THREAD_STATE.try_with(|cell| {
            let Ok(mut tls) = cell.try_borrow_mut() else {
                add(&self.shared.diagnostics.tls_rejections, observations);
                return None;
            };
            if let Some(producer) = tls
                .sessions
                .get(&self.shared.session)
                .and_then(Weak::upgrade)
            {
                return Some(producer);
            }
            tls.sessions
                .retain(|_, producer| producer.strong_count() != 0);
            let producer = self.attach(observations)?;
            tls.sessions
                .insert(self.shared.session, Arc::downgrade(&producer));
            Some(producer)
        });
        result.unwrap_or_else(|_| {
            add(&self.shared.diagnostics.tls_rejections, observations);
            None
        })
    }

    #[cold]
    fn attach(&self, observations: u64) -> Option<Arc<Producer>> {
        let mut registry = self.shared.registry.lock();
        if !self.shared.running() {
            add(&self.shared.diagnostics.closing_rejections, observations);
            return None;
        }
        let id = registry.next_producer_id;
        let Some(next) = id.checked_add(1) else {
            add(&self.shared.diagnostics.tls_rejections, observations);
            return None;
        };
        // Reserve a first shard before publishing the producer. Rejected writes
        // cannot accumulate empty directories outside max_shards.
        let mut directory = Directory::default();
        directory.insert(self, observations)?;
        let producer = Arc::new(Producer {
            id,
            ended: AtomicBool::new(false),
            directory: Mutex::new(directory),
        });
        registry.next_producer_id = next;
        registry.producers.insert(id, producer.clone());
        Some(producer)
    }

    // Specialize away the chunk loop for the single-value facade method.
    #[inline(always)]
    fn record_values(&self, value: f64, mut remaining: usize) {
        if remaining == 0 || is_suppressed() {
            return;
        }
        let diagnostics = &self.shared.diagnostics;
        if !self.shared.running() {
            add(&diagnostics.closing_rejections, remaining as u64);
            return;
        }
        if !value.is_finite() {
            add(&diagnostics.invalid_samples, remaining as u64);
            return;
        }
        let Some(producer) = self.producer(remaining as u64) else {
            return;
        };
        let capacity = self.shared.config.buffer_capacity;
        while remaining > 0 {
            let mut directory = producer.directory.lock();
            if !self.shared.running() {
                add(&diagnostics.closing_rejections, remaining as u64);
                return;
            }
            let Some(state) = directory.activate(self, remaining as u64) else {
                return;
            };
            // Keep the same addition order as record(). Yield to the sampler
            // after at most 64 values or one full buffer, whichever comes first.
            let chunk = remaining.min(64).min(capacity - state.pending.len());
            let mut accepted = 0;
            for _ in 0..chunk {
                let sum = state.sum + value;
                if !sum.is_finite() || state.count >= MAX_EXACT_DIGEST_COUNT {
                    // The rest of this chunk repeats the same rejected addition.
                    add(&diagnostics.arithmetic_overflows, (chunk - accepted) as u64);
                    break;
                }
                state.sum = sum;
                state.count += 1;
                accepted += 1;
            }
            if accepted != 0 {
                if state.pending.capacity() == 0 {
                    state.pending.reserve_exact(capacity);
                }
                if accepted == 1 {
                    state.pending.push(value);
                } else {
                    state.pending.resize(state.pending.len() + accepted, value);
                }
                state.min = state.min.min(value);
                state.max = state.max.max(value);
                if state.pending.len() == capacity {
                    state.compress(&self.shared);
                }
                diagnostics
                    .accepted_histogram_samples
                    .add(producer.id, accepted as u64);
            }
            remaining -= chunk;
        }
    }
}

impl HistogramFn for HistogramHandle {
    fn record(&self, value: f64) {
        self.record_values(value, 1);
    }

    fn record_many(&self, value: f64, count: usize) {
        self.record_values(value, count);
    }
}
