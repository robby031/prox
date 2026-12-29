mod errors;
mod handler;
mod headers;
mod health;
mod rate_limit;
mod response;
pub mod router;
mod sign;
pub mod tls;
pub use router::L7Router;

#[cfg(test)]
mod tests;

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

pub struct RunContext<'a> {
    pub listen_addr: &'a str,
    pub router: Arc<ArcSwap<L7Router>>,
    pub tls: Option<(TlsAcceptor, u64)>,
    pub shutdown: CancellationToken,
    pub max_connections: usize,
    pub header_read_timeout_sec: u64,
    pub max_body_bytes: usize,
    pub graceful_shutdown_timeout_sec: u64,
}

pub struct ServerContext {
    pub router: Arc<ArcSwap<L7Router>>,
    pub ip: std::net::IpAddr,
    pub proto: &'static str,
    pub shutdown: CancellationToken,
    pub read_timeout: u64,
    pub max_body_bytes: usize,
    pub permit: Arc<OwnedSemaphorePermit>,
    pub tracker: TaskTracker,
}

pub async fn run(ctx: RunContext<'_>) -> Result<()> {
    let listener = TcpListener::bind(ctx.listen_addr).await?;
    tracing::info!("L7 proxy listening on {}", ctx.listen_addr);
    let tracker = TaskTracker::new();
    let limit = Arc::new(Semaphore::new(ctx.max_connections));

    loop {
        let (accepted, permit) = tokio::select! {
            _ = ctx.shutdown.cancelled() => break,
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

        let router = Arc::clone(&ctx.router);
        let shutdown = ctx.shutdown.clone();
        let tracker = tracker.clone();
        let tls = ctx.tls.clone();
        let read_timeout = ctx.header_read_timeout_sec;

        tracker.clone().spawn(async move {
            let permit = Arc::new(permit);
            let ctx_conn = ServerContext {
                router,
                ip: peer.ip(),
                proto: "https",
                shutdown,
                read_timeout,
                max_body_bytes: ctx.max_body_bytes,
                permit,
                tracker,
            };
            match tls {
                Some((acceptor, tls_handshake_timeout)) => {
                    match timeout(
                        Duration::from_secs(tls_handshake_timeout),
                        acceptor.accept(stream),
                    )
                    .await
                    {
                        Ok(Ok(s)) => serve_conn(s, ctx_conn).await,
                        Ok(Err(e)) => tracing::warn!("TLS handshake failed: {e}"),
                        Err(_) => tracing::warn!("TLS handshake timeout"),
                    }
                }
                None => serve_conn(stream, ctx_conn).await,
            }
        });
    }

    drop(listener);
    tracker.close();
    if tokio::time::timeout(
        Duration::from_secs(ctx.graceful_shutdown_timeout_sec),
        tracker.wait(),
    )
    .await
    .is_err()
    {
        tracing::warn!("L7: time limit expired, remaining connections terminated");
    }
    Ok(())
}

async fn serve_conn<S>(stream: S, ctx: ServerContext)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let service = service_fn(move |req| {
        access_log(
            ctx.router.load_full(),
            req,
            ctx.ip,
            ctx.proto,
            ctx.max_body_bytes,
            Arc::clone(&ctx.permit),
            ctx.tracker.clone(),
        )
    });
    let conn = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(ctx.read_timeout))
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades();
    tokio::pin!(conn);

    let result = tokio::select! {
        res = conn.as_mut() => res,
        _ = ctx.shutdown.cancelled() => {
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
