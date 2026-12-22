use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

// The shared listener has already consumed the MXS1 prefix.
pub(super) async fn authenticate(
    collector: &Collector,
    socket: &mut TcpStream,
) -> std::io::Result<()> {
    let len = socket.read_u16().await? as usize;
    if len > 4096 {
        socket.write_all(b"NOPE").await?;
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "handshake rejected",
        ));
    }
    let mut token = vec![0; len];
    socket.read_exact(&mut token).await?;
    if !collector.authenticate(std::str::from_utf8(&token).ok()) {
        socket.write_all(b"NOPE").await?;
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "authentication failed",
        ));
    }
    socket.write_all(metrics_summary_protocol::TCP_MAGIC).await
}

pub(super) async fn serve(
    collector: Collector,
    mut socket: TcpStream,
    mut close_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let timeout = Duration::from_millis(collector.config().request_timeout_ms);
    loop {
        let deadline = Instant::now() + timeout;
        if *close_rx.borrow() {
            return Ok(());
        }
        let length = tokio::select! {
            _ = close_rx.changed() => return Ok(()),
            result = tokio::time::timeout_at(deadline.into(), socket.read_u32()) => {
                result.map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "frame deadline"))?? as usize
            }
        };
        if length > collector.config().max_encoded_bytes {
            collector.record_rejection();
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "frame too large",
            ));
        }
        let _permit = collector
            .shared()
            .requests
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                collector.record_rejection();
                std::io::Error::new(std::io::ErrorKind::WouldBlock, "request budget exhausted")
            })?;
        let mut body = vec![0; length];
        tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline),
            socket.read_exact(&mut body),
        )
        .await
        .unwrap_or_else(|_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "frame deadline",
            ))
        })
        .inspect_err(|_| collector.record_rejection())?;
        let ack = collector.receive(body, deadline).await;
        let bytes = metrics_summary_protocol::encode_ack(&ack).map_err(|error| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
        })?;
        tokio::time::timeout(timeout, async {
            socket.write_u32(bytes.len() as u32).await?;
            socket.write_all(&bytes).await
        })
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "ACK deadline"))??;
    }
}
