mod sign;
pub mod tls;

use crate::config::config_l7::RouteConfig;
use crate::lb::health;
use crate::lb::round_robin::RoundRobin;
use crate::proxy::proxy_l7::sign::sign;
use anyhow::{Context, Result};
use http_body_util::Empty;
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::{Body as _, Bytes, Incoming};
use hyper::header::{CONNECTION, HeaderMap, HeaderName, HeaderValue, UPGRADE};
use hyper::http::request::Parts;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::TokioExecutor;
use hyper_util::rt::TokioIo;
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncWrite, copy_bidirectional};
use tokio::net::TcpListener;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

type HttpClient = Client<HttpConnector, RespBody>;
type RespBody = BoxBody<Bytes, hyper::Error>;

#[derive(Clone)]
struct RoutePool {
    prefix: String,
    lb: Arc<RoundRobin>,
    timeout: Duration,
    max_attempt: usize,
    headers: HeaderMap,
}

#[derive(Clone)]
struct Backend(String);

const X_FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");
const X_FORWARDED_PROTO: HeaderName = HeaderName::from_static("x-forwarded-proto");
const X_PROXY: HeaderName = HeaderName::from_static("x-proxy");
const X_PROXY_TIMESTAMP: HeaderName = HeaderName::from_static("x-proxy-timestamp");
const X_PROXY_SIGNATURE: HeaderName = HeaderName::from_static("x-proxy-signature");

pub struct L7Router {
    routes: Vec<RoutePool>,
    fallback: Arc<RoundRobin>,
    fallback_timeout: Duration,
    fallback_max_attempt: usize,
    fallback_headers: HeaderMap,
    secret: Option<String>,
    client: HttpClient,
}

impl L7Router {
    pub fn new(
        routes_cfg: Vec<RouteConfig>,
        fallback: Arc<RoundRobin>,
        fallback_timeout_ms: u64,
        fallback_max_attempt: usize,
        fallback_headers: HashMap<String, String>,
        secret: Option<String>,
    ) -> Result<Self> {
        let mut routes = routes_cfg
            .into_iter()
            .map(|r| {
                let headers = parse_headers(&r.headers)?;
                let lb = Arc::new(RoundRobin::new(r.prefix.clone(), r.backends, r.timeout_ms));

                health::spawn(Arc::clone(&lb));

                Ok(RoutePool {
                    headers,
                    lb,
                    prefix: r.prefix,
                    timeout: Duration::from_millis(r.timeout_ms),
                    max_attempt: r.max_attempt,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        // Prefix terpanjang di depan biar matching akurat.
        routes.sort_by(|a, b| b.prefix.len().cmp(&a.prefix.len()));

        Ok(Self {
            routes,
            fallback,
            fallback_timeout: Duration::from_millis(fallback_timeout_ms),
            fallback_max_attempt: fallback_max_attempt,
            fallback_headers: parse_headers(&fallback_headers)?,
            secret: secret,
            client: Client::builder(TokioExecutor::new()).build_http(),
        })
    }

    fn select_pool(&self, path: &str) -> (&Arc<RoundRobin>, Duration, usize, &HeaderMap) {
        for route in &self.routes {
            if prefix_matches(path, &route.prefix) {
                return (&route.lb, route.timeout, route.max_attempt, &route.headers);
            }
        }
        (
            &self.fallback,
            self.fallback_timeout,
            self.fallback_max_attempt,
            &self.fallback_headers,
        )
    }
}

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

fn build_headers(
    parts: &Parts,
    extra: &HeaderMap,
    addr: &str,
    client_ip: std::net::IpAddr,
    proto: &'static str,
    secret: Option<&str>,
) -> HeaderMap {
    let mut headers = parts.headers.clone();
    strip_hop_by_hop(&mut headers);

    for (name, value) in extra {
        headers.insert(name.clone(), value.clone());
    }
    if let Ok(host) = HeaderValue::from_str(addr) {
        headers.insert(hyper::header::HOST, host);
    }
    if let Ok(ip) = HeaderValue::from_str(&client_ip.to_string()) {
        headers.append(X_FORWARDED_FOR, ip);
    }
    headers.insert(X_FORWARDED_PROTO, HeaderValue::from_static(proto));

    // Buang kiriman client agar tidak bisa dipalsukan.
    headers.remove(X_PROXY_TIMESTAMP);
    headers.remove(X_PROXY_SIGNATURE);

    if let Some(secret) = secret {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let path_query = parts.uri.path_and_query().map_or("/", |p| p.as_str());
        let sig = sign(secret.as_bytes(), ts, parts.method.as_str(), path_query);

        headers.insert(X_PROXY_TIMESTAMP, HeaderValue::from(ts));
        if let Ok(value) = HeaderValue::from_str(&sig) {
            headers.insert(X_PROXY_SIGNATURE, value);
        }
    }

    headers
}

async fn access_log(
    router: Arc<L7Router>,
    req: Request<Incoming>,
    client_ip: std::net::IpAddr,
    proto: &'static str,
) -> Result<Response<RespBody>, Infallible> {
    let start = std::time::Instant::now();
    let method = req.method().clone();
    let path = req.uri().path().to_string(); // tanpa query, bisa berisi token
    let pool = router.select_pool(&path).0.name().to_string();

    let res = handle_request(router, req, client_ip, proto).await?;

    let backend = res
        .extensions()
        .get::<Backend>()
        .map_or("-", |b| b.0.as_str());
    tracing::info!(
        client = %client_ip,
        %method,
        path,
        pool,
        backend,
        status = res.status().as_u16(),
        ms = start.elapsed().as_millis() as u64,
    );
    Ok(res)
}

async fn handle_request(
    router: Arc<L7Router>,
    req: Request<Incoming>,
    client_ip: std::net::IpAddr,
    proto: &'static str,
) -> Result<Response<RespBody>, Infallible> {
    let mut req = req;
    let is_ws = req
        .headers()
        .get(UPGRADE)
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"));
    let mut client_upgrade = is_ws.then(|| hyper::upgrade::on(&mut req));

    let (parts, body) = req.into_parts();
    let path = parts.uri.path();
    let (lb, req_timeout, pool_max_attempt, extra_headers) = router.select_pool(path);

    let is_idempotent = matches!(parts.method, Method::GET | Method::HEAD | Method::OPTIONS);
    let max_attempts = if is_idempotent && body.is_end_stream() {
        pool_max_attempt
    } else {
        1
    };

    let mut body = Some(body.boxed());
    let mut last_error = (StatusCode::BAD_GATEWAY, "upstream error");
    let path_query = parts.uri.path_and_query().map_or("/", |p| p.as_str());

    for attempt in 1..=max_attempts {
        let addr = lb.pick();
        let Ok(uri) = format!("http://{addr}{path_query}").parse::<Uri>() else {
            return Ok(text_response(
                StatusCode::BAD_GATEWAY,
                "invalid backend address",
            ));
        };

        let out_body = body.take().unwrap_or_else(|| {
            Empty::<Bytes>::new()
                .map_err(|never| match never {})
                .boxed()
        });

        let mut out = Request::new(out_body);
        *out.method_mut() = parts.method.clone();
        *out.uri_mut() = uri;
        *out.headers_mut() = build_headers(
            &parts,
            extra_headers,
            addr,
            client_ip,
            proto,
            router.secret.as_deref(),
        );

        if is_ws {
            out.headers_mut()
                .insert(CONNECTION, HeaderValue::from_static("upgrade"));
            out.headers_mut()
                .insert(UPGRADE, HeaderValue::from_static("websocket"));
        }

        match timeout(req_timeout, router.client.request(out)).await {
            Ok(Ok(mut res)) if is_ws && res.status() == StatusCode::SWITCHING_PROTOCOLS => {
                let backend_upgrade = hyper::upgrade::on(&mut res);
                if let Some(client_upgrade) = client_upgrade.take() {
                    tokio::spawn(async move {
                        match tokio::try_join!(client_upgrade, backend_upgrade) {
                            Ok((client, backend)) => {
                                let mut client = TokioIo::new(client);
                                let mut backend = TokioIo::new(backend);
                                if let Err(e) = copy_bidirectional(&mut client, &mut backend).await
                                {
                                    tracing::warn!("websocket terputus: {e}");
                                }
                            }
                            Err(e) => tracing::warn!("websocket upgrade gagal: {e}"),
                        }
                    });
                }
                res.extensions_mut().insert(Backend(addr.to_string()));
                return Ok(res.map(|b| b.boxed()));
            }

            Ok(Ok(mut res)) => {
                strip_hop_by_hop(res.headers_mut());
                res.extensions_mut().insert(Backend(addr.to_string()));
                res.headers_mut()
                    .insert(X_PROXY, HeaderValue::from_static("prox"));
                return Ok(res.map(|b| b.boxed()));
            }
            Ok(Err(err)) => {
                if err.is_connect() {
                    lb.mark_down(addr);
                }
                tracing::warn!(
                    "L7 upstream error from {addr} (attempt {attempt}/{max_attempts}): {err}"
                );
                last_error = (StatusCode::BAD_GATEWAY, "upstream error");
            }
            Err(_) => {
                tracing::warn!("L7 timeout from {addr} (attempt {attempt}/{max_attempts})");
                last_error = (StatusCode::GATEWAY_TIMEOUT, "upstream timeout");
            }
        }
    }

    Ok(text_response(last_error.0, last_error.1))
}

// Response internal prox
fn text_response(status: StatusCode, msg: &str) -> Response<RespBody> {
    let body = Full::new(Bytes::from(msg.to_string()))
        .map_err(|never| match never {})
        .boxed();

    Response::builder()
        .status(status)
        .header("content-type", "text/plain; charset=utf-8")
        .body(body)
        .unwrap()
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

fn strip_hop_by_hop(headers: &mut HeaderMap) {
    let listed: Vec<HeaderName> = headers
        .get_all(hyper::header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|name| name.trim().parse().ok())
        .collect();

    for name in listed {
        headers.remove(name);
    }

    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
