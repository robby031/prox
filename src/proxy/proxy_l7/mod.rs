mod handler;
mod headers;
mod rate_limit;
mod response;
mod router;
mod sign;
pub mod tls;
pub use router::L7Router;

use crate::proxy::proxy_l7::handler::access_log;
use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(100);
const GRACEFUL_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn run(
    listen_addr: &str,
    router: Arc<ArcSwap<L7Router>>,
    tls: Option<(TlsAcceptor, u64)>,
    shutdown: CancellationToken,
    max_connections: usize,
    header_read_timeout_sec: u64,
) -> Result<()> {
    let listener = TcpListener::bind(listen_addr).await?;
    tracing::info!("L7 proxy listening on {listen_addr}");
    let tracker = TaskTracker::new();
    let limit = Arc::new(Semaphore::new(max_connections));

    loop {
        let (accepted, permit) = tokio::select! {
            _ = shutdown.cancelled() => break,
            res = async {
                let permit = Arc::clone(&limit)
                    .acquire_owned()
                    .await
                    .expect("semaphore is never closed");
                (listener.accept().await, permit)
            } => res,
        };

        let (stream, peer) = match accepted {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!("failed accept: {e}");
                tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                continue;
            }
        };

        let router = Arc::clone(&router);
        let shutdown = shutdown.clone();
        let tracker = tracker.clone();
        let tls = tls.clone();
        let read_timeout = header_read_timeout_sec;

        tracker.clone().spawn(async move {
            let permit = Arc::new(permit);
            match tls {
                Some((acceptor, tls_handshake_timeout)) => {
                    match timeout(
                        Duration::from_secs(tls_handshake_timeout),
                        acceptor.accept(stream),
                    )
                    .await
                    {
                        Ok(Ok(s)) => {
                            serve_conn(
                                s,
                                router,
                                peer.ip(),
                                "https",
                                shutdown,
                                read_timeout,
                                permit,
                                tracker,
                            )
                            .await
                        }
                        Ok(Err(e)) => tracing::warn!("TLS handshake failed: {e}"),
                        Err(_) => tracing::warn!("TLS handshake timeout"),
                    }
                }
                None => {
                    serve_conn(
                        stream,
                        router,
                        peer.ip(),
                        "http",
                        shutdown,
                        read_timeout,
                        permit,
                        tracker,
                    )
                    .await
                }
            }
        });
    }

    drop(listener);
    tracker.close();
    if tokio::time::timeout(GRACEFUL_SHUTDOWN_TIMEOUT, tracker.wait())
        .await
        .is_err()
    {
        tracing::warn!("L7: time limit expired, remaining connections terminated");
    }
    Ok(())
}

async fn serve_conn<S>(
    stream: S,
    router: Arc<ArcSwap<L7Router>>,
    ip: std::net::IpAddr,
    proto: &'static str,
    shutdown: CancellationToken,
    read_timeout: u64,
    permit: Arc<OwnedSemaphorePermit>,
    tracker: TaskTracker,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let service = service_fn(move |req| {
        access_log(
            router.load_full(),
            req,
            ip,
            proto,
            Arc::clone(&permit),
            tracker.clone(),
        )
    });
    let conn = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(read_timeout))
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades();
    tokio::pin!(conn);

    let result = tokio::select! {
        res = conn.as_mut() => res,
        _ = shutdown.cancelled() => {
            conn.as_mut().graceful_shutdown();
            conn.as_mut().await
        }
    };
    if let Err(err) = result {
        tracing::warn!("L7 connection error: {err}");
    }
}

fn parse_headers(raw: &HashMap<String, String>) -> Result<HeaderMap> {
    let mut map = HeaderMap::new();
    for (k, v) in raw {
        let name = HeaderName::from_bytes(k.as_bytes())
            .with_context(|| format!("invalid header name: {k}"))?;
        let value =
            HeaderValue::from_str(v).with_context(|| format!("invalid header value: {k}"))?;
        map.insert(name, value);
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lb::{Balance, round_robin::RoundRobin};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    const WS_REQUEST: &[u8] = b"GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";

    async fn read_headers(stream: &mut TcpStream) -> String {
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            stream.read_exact(&mut byte).await.unwrap();
            bytes.push(byte[0]);
        }
        String::from_utf8(bytes).unwrap()
    }

    #[tokio::test]
    async fn websocket_keeps_connection_slot_and_drains_on_shutdown() {
        let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = backend.local_addr().unwrap();
        let backend_task = tokio::spawn(async move {
            loop {
                let (mut stream, _) = backend.accept().await.unwrap();
                tokio::spawn(async move {
                    let request = read_headers(&mut stream).await;
                    if request.to_ascii_lowercase().contains("upgrade: websocket") {
                        stream.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n").await.unwrap();
                        let mut bytes = [0; 32];
                        loop {
                            let len = stream.read(&mut bytes).await.unwrap();
                            if len == 0 {
                                break;
                            }
                            stream.write_all(&bytes[..len]).await.unwrap();
                        }
                    } else {
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                            .await
                            .unwrap();
                    }
                });
            }
        });

        let address = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = address.local_addr().unwrap();
        drop(address);
        let pool = Arc::new(RoundRobin::new(
            "test",
            vec![backend_addr.to_string()],
            1000,
            Balance::RoundRobin,
        ));
        let router = Arc::new(ArcSwap::from_pointee(
            L7Router::new(vec![], pool, 1000, 1, HashMap::new(), None, None, 3600).unwrap(),
        ));
        let shutdown = CancellationToken::new();
        let proxy_task = tokio::spawn({
            let shutdown = shutdown.clone();
            async move { run(&proxy_addr.to_string(), router, None, shutdown, 1, 10).await }
        });

        let mut first = timeout(Duration::from_secs(2), async {
            loop {
                match TcpStream::connect(proxy_addr).await {
                    Ok(stream) => break stream,
                    Err(_) => tokio::task::yield_now().await,
                }
            }
        })
        .await
        .unwrap();
        first.write_all(WS_REQUEST).await.unwrap();
        assert!(read_headers(&mut first).await.starts_with("HTTP/1.1 101"));

        let mut second = TcpStream::connect(proxy_addr).await.unwrap();
        second.write_all(WS_REQUEST).await.unwrap();
        let mut byte = [0];
        assert!(
            timeout(Duration::from_millis(100), second.read(&mut byte))
                .await
                .is_err()
        );

        drop(first);
        assert!(
            timeout(Duration::from_secs(2), read_headers(&mut second))
                .await
                .unwrap()
                .starts_with("HTTP/1.1 101")
        );

        shutdown.cancel();
        let mut proxy_task = proxy_task;
        assert!(
            timeout(Duration::from_millis(100), &mut proxy_task)
                .await
                .is_err()
        );
        second.write_all(b"ping").await.unwrap();
        let mut echoed = [0; 4];
        second.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"ping");
        drop(second);
        timeout(Duration::from_secs(2), proxy_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        backend_task.abort();
    }
}
