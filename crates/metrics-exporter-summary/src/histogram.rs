use crate::{
    diagnostics::add,
    registry::{Series, Shared},
};
use hashbrown::HashMap;
use metrics::HistogramFn;
use parking_lot::Mutex;
use std::{
    cell::RefCell,
    collections::VecDeque,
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
    sessions: HashMap<Uuid, Weak<Producer>>,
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
    fn insert(&mut self, handle: &HistogramHandle) -> Option<()> {
        let shared = &handle.shared;
        if shared
            .diagnostics
            .active_shards
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < shared.config.max_shards as u64).then_some(n + 1)
            })
            .is_err()
        {
            add(&shared.diagnostics.shards_rejected, 1);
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

    fn activate(&mut self, handle: &HistogramHandle) -> Option<&mut Accumulator> {
        let index = handle.series.histogram_index.expect("histogram handle");
        if self.get(index).is_none() {
            self.insert(handle)?;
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
            pending: Vec::new(),
        }
    }
}

impl Accumulator {
    fn compress(&mut self, compression: usize) {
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
    fn producer(&self) -> Option<Arc<Producer>> {
        let result = THREAD_STATE.try_with(|cell| {
            let Ok(mut tls) = cell.try_borrow_mut() else {
                add(&self.shared.diagnostics.tls_rejections, 1);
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
            let producer = self.attach()?;
            tls.sessions
                .insert(self.shared.session, Arc::downgrade(&producer));
            Some(producer)
        });
        result.unwrap_or_else(|_| {
            add(&self.shared.diagnostics.tls_rejections, 1);
            None
        })
    }

    #[cold]
    fn attach(&self) -> Option<Arc<Producer>> {
        let mut registry = self.shared.registry.lock();
        if !self.shared.running() {
            add(&self.shared.diagnostics.closing_rejections, 1);
            return None;
        }
        let id = registry.next_producer_id;
        let Some(next) = id.checked_add(1) else {
            add(&self.shared.diagnostics.tls_rejections, 1);
            return None;
        };
        // Reserve a first shard before publishing the producer. Rejected writes
        // cannot accumulate empty directories outside max_shards.
        let mut directory = Directory::default();
        directory.insert(self)?;
        let producer = Arc::new(Producer {
            id,
            ended: AtomicBool::new(false),
            directory: Mutex::new(directory),
        });
        registry.next_producer_id = next;
        registry.producers.insert(id, producer.clone());
        Some(producer)
    }
}
impl HistogramFn for HistogramHandle {
    fn record(&self, value: f64) {
        if !self.shared.can_record() {
            return;
        }
        if !value.is_finite() {
            // N.B. Unsynchronized with `close_admission()`: a concurrent nonfinite call at shutdown
            // may increment `invalid_samples` without affecting exported samples or batches.
            add(&self.shared.diagnostics.invalid_samples, 1);
            return;
        }
        let Some(producer) = self.producer() else {
            return;
        };
        let mut directory = producer.directory.lock();
        if !self.shared.running() {
            add(&self.shared.diagnostics.closing_rejections, 1);
            return;
        }
        let Some(state) = directory.activate(self) else {
            return;
        };
        let sum = state.sum + value;
        if !sum.is_finite() || state.count >= MAX_EXACT_DIGEST_COUNT {
            add(&self.shared.diagnostics.arithmetic_overflows, 1);
            return;
        }
        if state.pending.capacity() == 0 {
            state
                .pending
                .reserve_exact(self.shared.config.buffer_capacity);
        }
        state.pending.push(value);
        state.count += 1;
        state.sum = sum;
        state.min = state.min.min(value);
        state.max = state.max.max(value);
        if state.pending.len() >= self.shared.config.buffer_capacity {
            state.compress(self.shared.config.digest_compression);
        }
        self.shared
            .diagnostics
            .accepted_histogram_samples
            .add(producer.id, 1);
    }
    fn record_many(&self, value: f64, count: usize) {
        // Explicitly O(n), matching metrics' default semantics, with lock release
        // between observations so a large call cannot monopolize a shutdown barrier.
        for _ in 0..count {
            self.record(value);
        }
    }
}
