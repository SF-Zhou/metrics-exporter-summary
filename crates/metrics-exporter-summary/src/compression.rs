//! Optional bounded offload. A spare buffer doubles as a permit: at most
//! `compression_blocks` full buffers can be queued or executing at once.

use crate::{config::BuildError, Config};
use crossbeam_channel::{bounded, Receiver, Sender};
use parking_lot::Mutex;
use std::{sync::Arc, thread::JoinHandle};
use tdigest::TDigest;

// Each accumulator owns its destination. Only the compressor mutates it.
// Swapping an accumulator gives later writes a different destination.
pub(crate) type Destination = Arc<Mutex<TDigest>>;

enum Work {
    Block(Destination, Vec<f64>),
    Fence,
    Stop,
    #[cfg(test)]
    Fail,
}

pub(crate) struct Compressor {
    work: Sender<Work>,
    // Used only after join. If the worker panics, surviving metric handles
    // would otherwise retain any blocks still in the bounded queue.
    pending: Receiver<Work>,
    spares: Receiver<Vec<f64>>,
    completed: Receiver<()>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl Compressor {
    pub fn start(config: &Config) -> Result<Option<Self>, BuildError> {
        let blocks = config.compression_blocks;
        if blocks == 0 {
            return Ok(None);
        }
        let capacity = config.buffer_capacity;
        let (recycle, spares) = bounded(blocks);
        for _ in 0..blocks {
            let mut spare = Vec::new();
            spare
                .try_reserve_exact(capacity)
                .map_err(|err| BuildError(format!("compression buffer: {err}")))?;
            recycle.send(spare).unwrap();
        }
        // Reserve separate control slots. Only the sampler issues fences.
        let (work, pending) = bounded(blocks + 2);
        let jobs = pending.clone();
        // A queued fence must not own the acknowledgement sender. If the
        // worker exits before processing a fence, the sampler must wake up
        // even while recorder handles keep the work queue alive.
        let (done, completed) = bounded(1);
        let thread = std::thread::Builder::new()
            .name("summary-compressor".into())
            .spawn(move || {
                crate::registry::suppress();
                while let Ok(job) = jobs.recv() {
                    match job {
                        Work::Block(destination, values) => {
                            {
                                let mut digest = destination.lock();
                                *digest = digest.merge_unsorted(values);
                            }
                            // tdigest consumes the input allocation. Replenish
                            // the pool here, off the recording thread.
                            if recycle.send(Vec::with_capacity(capacity)).is_err() {
                                break;
                            }
                        }
                        Work::Fence => {
                            let _ = done.send(());
                        }
                        Work::Stop => break,
                        #[cfg(test)]
                        Work::Fail => panic!("injected compression failure"),
                    }
                }
            })
            .map_err(|err| BuildError(format!("cannot start compressor: {err}")))?;
        Ok(Some(Self {
            work,
            pending,
            spares,
            completed,
            thread: Mutex::new(Some(thread)),
        }))
    }

    /// Never wait for the worker on a recording thread. On failure the full
    /// buffer stays with the caller for synchronous compression.
    pub fn submit(
        &self,
        pending: &mut Vec<f64>,
        destination: &mut Option<Destination>,
        compression: usize,
    ) -> bool {
        let Ok(spare) = self.spares.try_recv() else {
            return false;
        };
        let target = destination
            .get_or_insert_with(|| Arc::new(Mutex::new(TDigest::new_with_size(compression))));
        let full = std::mem::replace(pending, spare);
        if let Err(error) = self.work.try_send(Work::Block(target.clone(), full)) {
            let Work::Block(_, full) = error.into_inner() else {
                unreachable!()
            };
            *pending = full;
            return false;
        }
        true
    }

    /// Called after all swaps, with no producer locks held. A disconnected
    /// worker makes the sampler fail closed through its normal panic boundary.
    pub fn fence(&self) {
        self.work.send(Work::Fence).expect("compressor exited");
        self.completed
            .recv()
            .expect("compressor failed before fence");
    }

    pub fn stop(&self) {
        if let Some(thread) = self.thread.lock().take() {
            let _ = self.work.send(Work::Stop);
            let _ = thread.join();
            // Handles may live beyond shutdown. Release their buffer pool now.
            self.pending.try_iter().for_each(drop);
            self.spares.try_iter().for_each(drop);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_failure_wakes_the_sampler_and_releases_outstanding_blocks() {
        use crate::{Builder, ControlError};
        use metrics_summary_sink_memory::{MemorySink, Retention};
        let (sink, _) = MemorySink::new(Retention::default()).unwrap();
        let (recorder, control) = Builder::for_service("compressor", "test")
            .unwrap()
            .config(Config {
                collect_interval: None,
                compression_blocks: 2,
                ..Default::default()
            })
            .build(sink)
            .unwrap();
        let worker = recorder.shared.compressor.as_ref().unwrap();
        worker.work.send(Work::Fail).unwrap();
        let mut target = None;
        assert!(worker.submit(&mut vec![1.; 32], &mut target, 100));
        assert!(matches!(
            control.shutdown_default(),
            Err(ControlError::WorkerFailed)
        ));
        assert_eq!(Arc::strong_count(&target.unwrap()), 1);
        assert!(worker.spares.is_empty());
        assert!(worker.pending.is_empty());
    }

    #[test]
    fn a_busy_worker_cannot_block_recorders_or_grow_the_pool() {
        let worker = Compressor::start(&Config {
            buffer_capacity: 2,
            compression_blocks: 1,
            ..Default::default()
        })
        .unwrap()
        .unwrap();
        // Stall the worker deterministically at its first destination.
        let destination = Arc::new(Mutex::new(TDigest::new_with_size(100)));
        let held = destination.lock();
        let mut target = Some(destination.clone());
        let mut pending = vec![1., 3.];
        assert!(worker.submit(&mut pending, &mut target, 100));
        assert!(pending.is_empty());
        pending.extend([5., 7.]);
        assert!(!worker.submit(&mut pending, &mut target, 100));
        assert_eq!(pending, [5., 7.]);
        drop(held);
        worker.fence();
        assert_eq!(destination.lock().count(), 2.);
        assert!(worker.submit(&mut pending, &mut target, 100));
        worker.fence();
        assert_eq!(destination.lock().count(), 4.);
        assert_eq!(worker.spares.len(), 1);
        worker.stop();
        assert!(worker.spares.is_empty());
    }
}
