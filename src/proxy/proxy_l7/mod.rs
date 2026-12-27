mod handler;
mod headers;
mod response;
mod router;
mod sign;
pub mod tls;
pub use router::L7Router;

use anyhow::{Context, Result};
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::proxy::proxy_l7::handler::access_log;

fn prefix_matches(path: &str, prefix: &str) -> bool {
    path.strip_prefix(prefix)
        .is_some_and(|sisa| sisa.is_empty() || sisa.starts_with('/') || prefix.ends_with('/'))
}

pub async fn run(
    listen_addr: &str,
    router: Arc<L7Router>,
    tls: Option<TlsAcceptor>,
    shutdown: CancellationToken,
) -> Result<()> {
    let listener = TcpListener::bind(listen_addr).await?;
    tracing::info!("L7 proxy listening on {listen_addr}");
    let tracker = TaskTracker::new();

    loop {
        let accepted = tokio::select! {
            _ = shutdown.cancelled() => break,
            res = listener.accept() => res,
        };

        let (stream, peer) = match accepted {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!("failed accept: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };

        let router = Arc::clone(&router);
        let shutdown = shutdown.clone();
        let tls = tls.clone();

        tracker.spawn(async move {
            match tls {
                Some(acceptor) => {
                    match timeout(Duration::from_secs(5), acceptor.accept(stream)).await {
                        Ok(Ok(s)) => serve_conn(s, router, peer.ip(), "https", shutdown).await,
                        Ok(Err(e)) => tracing::warn!("TLS handshake failed: {e}"),
                        Err(_) => tracing::warn!("TLS handshake timeout"),
                    }
                }
                None => serve_conn(stream, router, peer.ip(), "http", shutdown).await,
            }
        });
    }
    drop(listener);
    tracker.close();
    if tokio::time::timeout(Duration::from_secs(10), tracker.wait())
        .await
        .is_err()
    {
        tracing::warn!("L7: time limit expired, remaining connections terminated");
    }
    Ok(())
}

async fn serve_conn<S>(
    stream: S,
    router: Arc<L7Router>,
    ip: std::net::IpAddr,
    proto: &'static str,
    shutdown: CancellationToken,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let service = service_fn(move |req| access_log(Arc::clone(&router), req, ip, proto));
    let conn = http1::Builder::new()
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
    use crate::proxy::proxy_l7::headers::strip_hop_by_hop;
    use crate::proxy::proxy_l7::sign::sign;

    #[test]
    fn hop_by_hop_removed() {
        let mut h = HeaderMap::new();
        h.insert("connection", HeaderValue::from_static("x-rahasia"));
        h.insert("x-rahasia", HeaderValue::from_static("123"));
        h.insert("x-biasa", HeaderValue::from_static("ok"));

        strip_hop_by_hop(&mut h);

        assert!(!h.contains_key("connection"));
        assert!(!h.contains_key("x-rahasia"));
        assert!(h.contains_key("x-biasa"));
    }

    #[test]
    fn signature_changes_when_input_changes() {
        let a = sign(b"s", 1, "GET", "/a");
        assert_eq!(a, sign(b"s", 1, "GET", "/a"));
        assert_ne!(a, sign(b"s", 1, "GET", "/b"));
        assert_ne!(a, sign(b"lain", 1, "GET", "/a"));
    }

    #[test]
    fn prefix_matches_segment_boundary() {
        assert!(prefix_matches("/api", "/api"));
        assert!(prefix_matches("/api/users", "/api"));
        assert!(!prefix_matches("/apixyz", "/api"));
        assert!(!prefix_matches("/", "/api"));
        assert!(prefix_matches("/apapun", "/"));
    }
}
