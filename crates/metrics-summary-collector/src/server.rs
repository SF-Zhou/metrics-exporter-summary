use super::{tcp, Collector};
use metrics_summary_protocol::TCP_MAGIC;
use std::{future::Future, io, time::Duration};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
    time::{timeout, timeout_at, Instant},
};

enum Protocol {
    Tcp,
    Http([u8; 4]),
}

async fn handshake(collector: &Collector, socket: &mut TcpStream) -> io::Result<Protocol> {
    // Read the complete prefix even when it spans multiple TCP segments.
    let mut prefix = [0; TCP_MAGIC.len()];
    socket.read_exact(&mut prefix).await?;
    if &prefix != TCP_MAGIC {
        return Ok(Protocol::Http(prefix));
    }
    socket.set_nodelay(true)?;
    tcp::authenticate(collector, socket).await?;
    Ok(Protocol::Tcp)
}

impl Collector {
    /// Accept framed TCP and HTTP/1 on one port.
    ///
    /// TCP clients send `MXS1`, a big-endian `u16` token length, and up to 4096
    /// token bytes. After the server replies `MXS1`, requests and acknowledgments
    /// use a big-endian `u32` length followed by a MessagePack payload.
    ///
    /// Other connections go to HTTP/1. Send `application/msgpack`
    /// to `POST /v1/batches` with a bearer token when configured. Success returns
    /// HTTP 202 for enqueue or 200 for storage confirmation. `GET /diagnostics`
    /// uses the same authentication. `GET /healthz` and `GET /readyz` are public.
    ///
    /// Both protocols share connection and request limits. Slow handshakes
    /// count against the connection limit. Individual connection failures do
    /// not stop the listener. Once `shutdown` resolves, stop accepting connections
    /// and allow active requests up to the request timeout to finish. Call
    /// [`Collector::shutdown`] to drain accepted storage work.
    pub async fn serve(
        &self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()>,
    ) -> io::Result<()> {
        let app = super::http::router(self.clone());
        let limit = self.config().max_connections;
        let wait = Duration::from_millis(self.config().request_timeout_ms);
        let mut tasks = JoinSet::new();
        let (close_tx, close_rx) = watch::channel(false);
        tokio::pin!(shutdown);
        loop {
            // Reap completed tasks before accepting more. Their permits count
            // against the collector-wide limit until the results are consumed.
            let (mut socket, _) = tokio::select! {
                biased;
                _ = &mut shutdown => break,
                Some(_) = tasks.join_next(), if !tasks.is_empty() => continue,
                incoming = listener.accept(), if tasks.len() < limit => incoming?,
            };
            let Ok(permit) = self.shared().connections.clone().try_acquire_owned() else {
                continue;
            };
            let deadline = Instant::now() + wait;
            let collector = self.clone();
            let app = app.clone();
            let mut close = close_rx.clone();
            tasks.spawn(async move {
                let protocol = tokio::select! {
                    biased;
                    _ = close.changed() => return permit,
                    result = timeout_at(deadline, handshake(&collector, &mut socket)) => result,
                };
                let Ok(Ok(protocol)) = protocol else {
                    return permit;
                };
                match protocol {
                    Protocol::Tcp => {
                        let _ = tcp::serve(collector, socket, close).await;
                    }
                    Protocol::Http(prefix) => {
                        super::http::serve(app, socket, prefix, close, wait, deadline).await;
                    }
                }
                permit
            });
        }
        drop(listener);
        close_tx.send_replace(true);
        let drain = async { while tasks.join_next().await.is_some() {} };
        if timeout(wait, drain).await.is_err() {
            tasks.shutdown().await;
        }
        Ok(())
    }
}
