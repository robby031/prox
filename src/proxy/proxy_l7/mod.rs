mod handler;
mod headers;
mod health;
mod rate_limit;
mod response;
pub mod router;
mod sign;
#[cfg(test)]
mod tests;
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

pub async fn run(
    listen_addr: &str,
    router: Arc<ArcSwap<L7Router>>,
    tls: Option<(TlsAcceptor, u64)>,
    shutdown: CancellationToken,
    max_connections: usize,
    header_read_timeout_sec: u64,
    max_body_bytes: usize,
    graceful_shutdown_timeout_sec: u64,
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
                                max_body_bytes,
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
                        max_body_bytes,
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
    if tokio::time::timeout(
        Duration::from_secs(graceful_shutdown_timeout_sec),
        tracker.wait(),
    )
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
    max_body_bytes: usize,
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
            max_body_bytes,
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
