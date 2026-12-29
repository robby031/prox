mod access_log;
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

use crate::proxy::proxy_l7::access_log::access_log;
use crate::proxy::proxy_l7::headers::strip_hop_by_hop;
use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use hyper::Version;
use hyper::header::{HOST, HeaderMap, HeaderName, HeaderValue};
use hyper::server::conn::{http1, http2};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use std::collections::HashMap;
use std::convert::Infallible;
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
                        Ok(Ok(s)) => {
                            let is_h2 = s.get_ref().1.alpn_protocol() == Some(b"h2");
                            serve_conn(s, ctx_conn, is_h2).await
                        }
                        Ok(Err(e)) => tracing::warn!("TLS handshake failed: {e}"),
                        Err(_) => tracing::warn!("TLS handshake timeout"),
                    }
                }
                None => serve_conn(stream, ctx_conn, false).await,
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

async fn serve_conn<S>(stream: S, ctx: ServerContext, is_h2: bool)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let service = service_fn(move |mut req| {
        let is_h2 = req.version() == Version::HTTP_2;
        if is_h2 {
            let host = req
                .uri()
                .authority()
                .and_then(|host| HeaderValue::from_str(host.as_str()).ok());
            req.headers_mut().remove(HOST);
            if let Some(host) = host {
                req.headers_mut().insert(HOST, host);
            }
        }
        let router = ctx.router.load_full();
        let ip = ctx.ip;
        let proto = ctx.proto;
        let max_body_bytes = ctx.max_body_bytes;
        let permit = Arc::clone(&ctx.permit);
        let tracker = ctx.tracker.clone();
        async move {
            let mut response =
                access_log(router, req, ip, proto, max_body_bytes, permit, tracker).await?;
            if is_h2 {
                strip_hop_by_hop(response.headers_mut());
            }
            Ok::<_, Infallible>(response)
        }
    });
    let result = if is_h2 {
        let conn = http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(stream), service);
        tokio::pin!(conn);
        tokio::select! {
            res = conn.as_mut() => res,
            _ = ctx.shutdown.cancelled() => {
                conn.as_mut().graceful_shutdown();
                conn.as_mut().await
            }
        }
    } else {
        let conn = http1::Builder::new()
            .timer(TokioTimer::new())
            .header_read_timeout(Duration::from_secs(ctx.read_timeout))
            .serve_connection(TokioIo::new(stream), service)
            .with_upgrades();
        tokio::pin!(conn);
        tokio::select! {
            res = conn.as_mut() => res,
            _ = ctx.shutdown.cancelled() => {
                conn.as_mut().graceful_shutdown();
                conn.as_mut().await
            }
        }
    };
    if let Err(err) = result {
        tracing::warn!("L7 connection error: {err}");
    }
}

pub(crate) fn validate_config_assets(l7: &crate::config::l7::L7Config) -> Result<()> {
    parse_headers(&l7.headers.values)?;
    for route in &l7.routes {
        parse_headers(&route.headers)?;
        parse_headers(&route.response_headers)?;
    }
    if let Some(tls) = &l7.tls {
        tls::load_tls_acceptor(tls)?;
    }
    if let Some(ca) = &l7.backend_ca_cert {
        response::build_client(Some(ca))?;
    }
    response::ErrorPages::load(&l7.error_pages)?;
    Ok(())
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
