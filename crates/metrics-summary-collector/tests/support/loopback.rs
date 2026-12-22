//! Run a collector on one ephemeral port while the calling thread uses blocking sinks.
use metrics_summary_collector::{Collector, ShutdownReport};
use std::{
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, runtime::Runtime, sync::oneshot, task::JoinHandle};

pub struct LoopbackServer {
    pub address: SocketAddr,
    runtime: Runtime,
    collector: Collector,
    stop: oneshot::Sender<()>,
    handle: JoinHandle<()>,
}

impl LoopbackServer {
    pub fn start(collector: &Collector) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, rx) = oneshot::channel();
        let server = collector.clone();
        let handle = runtime.spawn(async move {
            server
                .serve(listener, async {
                    let _ = rx.await;
                })
                .await
                .unwrap();
        });
        Self {
            address,
            runtime,
            collector: collector.clone(),
            stop,
            handle,
        }
    }

    pub fn shutdown(self, timeout: Duration) -> ShutdownReport {
        self.stop.send(()).unwrap();
        self.runtime.block_on(async {
            let report = self.collector.shutdown(Instant::now() + timeout).await;
            self.handle.await.unwrap();
            report
        })
    }
}
