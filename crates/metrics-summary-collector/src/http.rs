use super::*;
use axum::{
    body::{to_bytes, Body},
    extract::{Request, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use hyper::rt::{Sleep, Timer};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use std::{
    io,
    pin::Pin,
    sync::atomic::AtomicBool,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, ReadBuf},
    net::TcpStream,
};

// Return the prefix and the next socket bytes in one read. Returning just the
// four bytes forces Hyper to grow its read buffer before parsing a small request.
struct HttpReader<'a, R> {
    prefix: &'a [u8],
    socket: R,
}

impl<R: AsyncRead + Unpin> AsyncRead for HttpReader<'_, R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.prefix.is_empty() {
            return Pin::new(&mut this.socket).poll_read(cx, buf);
        }
        if buf.remaining() <= this.prefix.len() {
            let (part, rest) = this.prefix.split_at(buf.remaining());
            buf.put_slice(part);
            this.prefix = rest;
            return Poll::Ready(Ok(()));
        }
        // A four-byte prefix alone cannot complete an HTTP request. If the
        // next segment is pending, keep the prefix for the next poll.
        let filled = buf.filled().len();
        buf.put_slice(this.prefix);
        let result = Pin::new(&mut this.socket).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(()))) {
            this.prefix = &[];
        } else {
            buf.set_filled(filled);
        }
        result
    }
}

// Hyper starts its first header timer after protocol detection. Cap only that
// timer at the original deadline so keep-alive requests get the full interval.
struct HeaderTimer {
    deadline: Instant,
    first: AtomicBool,
}

impl Timer for HeaderTimer {
    fn now(&self) -> Instant {
        TokioTimer::new().now()
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Sleep>> {
        self.sleep_until(self.now() + duration)
    }

    fn sleep_until(&self, deadline: Instant) -> Pin<Box<dyn Sleep>> {
        let deadline = if self.first.swap(false, Ordering::Relaxed) {
            deadline.min(self.deadline)
        } else {
            deadline
        };
        TokioTimer::new().sleep_until(deadline)
    }

    fn reset(&self, sleep: &mut Pin<Box<dyn Sleep>>, deadline: Instant) {
        TokioTimer::new().reset(sleep, deadline);
    }
}

pub(super) fn router(collector: Collector) -> Router {
    Router::new()
        .route("/v1/batches", post(ingest))
        .route("/healthz", get(health))
        .route("/readyz", get(ready))
        .route("/diagnostics", get(diagnostics))
        .with_state(collector)
}

pub(super) async fn serve(
    app: Router,
    mut socket: TcpStream,
    prefix: [u8; 4],
    mut close: watch::Receiver<bool>,
    timeout: Duration,
    deadline: tokio::time::Instant,
) {
    // Borrow both halves so the prefix can be replayed without a heap buffer.
    let (socket, writer) = socket.split();
    let stream = tokio::io::join(
        HttpReader {
            prefix: &prefix,
            socket,
        },
        writer,
    );
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder
        .timer(HeaderTimer {
            deadline: deadline.into_std(),
            first: AtomicBool::new(true),
        })
        .header_read_timeout(timeout)
        .max_headers(32)
        .max_buf_size(16 * 1024);
    let service = TowerToHyperService::new(app);
    let connection = builder.serve_connection(TokioIo::new(stream), service);
    tokio::pin!(connection);
    tokio::select! {
        _ = &mut connection => {}
        _ = close.changed() => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
    }
}

fn authorized(collector: &Collector, request: &Request) -> bool {
    let token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    collector.authenticate(token)
}
fn reply(ack: metrics_summary_protocol::wire::Ack) -> Response {
    let status = match Status::try_from(ack.status).unwrap_or(Status::Invalid) {
        Status::Ok => {
            if ack.ack_policy == AckPolicy::Enqueued as i32 {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            }
        }
        Status::Overloaded => StatusCode::TOO_MANY_REQUESTS,
        Status::Unauthorized => StatusCode::UNAUTHORIZED,
        Status::Invalid => StatusCode::BAD_REQUEST,
        Status::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        Status::Unknown => StatusCode::GATEWAY_TIMEOUT,
    };
    match metrics_summary_protocol::encode_ack(&ack) {
        Ok(bytes) => (
            status,
            [(header::CONTENT_TYPE, metrics_summary_protocol::CONTENT_TYPE)],
            bytes,
        )
            .into_response(),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "ACK encoding failed").into_response(),
    }
}
async fn ingest(State(collector): State<Collector>, request: Request) -> Response {
    if !authorized(&collector, &request) {
        return reply(collector.reject(
            None,
            AckPolicy::Enqueued,
            Status::Unauthorized,
            "authentication required",
        ));
    }
    let Ok(_permit) = collector.shared().requests.clone().try_acquire_owned() else {
        return reply(collector.reject(
            None,
            AckPolicy::Enqueued,
            Status::Overloaded,
            "too many requests",
        ));
    };
    if collector.is_closing() {
        return reply(collector.reject(
            None,
            AckPolicy::Enqueued,
            Status::Unavailable,
            "collector closing",
        ));
    }
    if request
        .headers()
        .get(header::CONTENT_ENCODING)
        .is_some_and(|h| h != "identity")
    {
        return reply(collector.reject(
            None,
            AckPolicy::Enqueued,
            Status::Invalid,
            "compression is not supported in wire v1",
        ));
    }
    if request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .and_then(|v| v.split(';').next())
        != Some(metrics_summary_protocol::CONTENT_TYPE)
    {
        return reply(collector.reject(
            None,
            AckPolicy::Enqueued,
            Status::Invalid,
            "application/msgpack required",
        ));
    }
    let deadline = Instant::now() + Duration::from_millis(collector.config().request_timeout_ms);
    let body = match tokio::time::timeout_at(
        tokio::time::Instant::from_std(deadline),
        to_bytes(request.into_body(), collector.config().max_encoded_bytes),
    )
    .await
    {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => {
            collector.record_rejection();
            return (StatusCode::PAYLOAD_TOO_LARGE, "encoded body limit exceeded").into_response();
        }
        Err(_) => {
            collector.record_rejection();
            return (StatusCode::REQUEST_TIMEOUT, "body receive timeout").into_response();
        }
    };
    reply(collector.receive(body, deadline).await)
}
async fn health() -> Response {
    (StatusCode::OK, "ok").into_response()
}
async fn ready(State(collector): State<Collector>) -> Response {
    let state = collector.shared().state.lock().unwrap();
    if state.closing
        || state.pending_batches >= collector.config().max_pending_batches
        || state.pending_bytes >= collector.config().max_pending_bytes
    {
        (StatusCode::SERVICE_UNAVAILABLE, "closing or overloaded").into_response()
    } else {
        (StatusCode::OK, "ready").into_response()
    }
}
async fn diagnostics(State(collector): State<Collector>, request: Request) -> Response {
    if !authorized(&collector, &request) {
        return (StatusCode::UNAUTHORIZED, "authentication required").into_response();
    }
    let Ok(_permit) = collector.shared().requests.clone().try_acquire_owned() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    (
        [(header::CONTENT_TYPE, "application/json")],
        Body::from(serde_json::to_vec(&collector.diagnostics()).expect("diagnostic serialization")),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Waker;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn prefix_and_next_segment_reach_hyper_in_one_read() {
        let (mut client, socket) = tokio::io::duplex(64);
        let mut reader = HttpReader {
            prefix: b"GET ",
            socket,
        };
        let mut bytes = [0; 64];
        let mut buf = ReadBuf::new(&mut bytes);
        let mut cx = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut reader)
            .poll_read(&mut cx, &mut buf)
            .is_pending());
        assert!(buf.filled().is_empty());

        client
            .write_all(b"/healthz HTTP/1.1\r\n\r\n")
            .await
            .unwrap();
        let n = reader.read(&mut bytes).await.unwrap();
        assert_eq!(&bytes[..n], b"GET /healthz HTTP/1.1\r\n\r\n");
        client.write_all(b"next").await.unwrap();
        let n = reader.read(&mut bytes).await.unwrap();
        assert_eq!(&bytes[..n], b"next");
    }
}
