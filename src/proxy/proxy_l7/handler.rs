use crate::proxy::proxy_l7::L7Router;
use crate::proxy::proxy_l7::errors::ProxError;
use crate::proxy::proxy_l7::headers::{
    HeaderContext, build_headers, resolve_request_id, strip_hop_by_hop,
};
use crate::proxy::proxy_l7::response::{ReqBody, RespBody, tracked_body};

use anyhow::Result;
use http_body_util::{BodyExt, Empty, LengthLimitError, Limited};
use hyper::body::{Body as _, Bytes, Incoming};
use hyper::header::{CONNECTION, CONTENT_LENGTH, HeaderName, HeaderValue, RETRY_AFTER, UPGRADE};
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::io::copy_bidirectional;
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::timeout;
use tokio_util::task::TaskTracker;

#[derive(Clone)]
struct Backend(String);

const WS_CONNECTION_UPGRADE: HeaderValue = HeaderValue::from_static("upgrade");
const WS_UPGRADE_PROTOCOL: HeaderValue = HeaderValue::from_static("websocket");
const X_PROXY: HeaderName = HeaderName::from_static("x-proxy");
const X_PROXY_VALUE: HeaderValue = HeaderValue::from_static("prox");
const CONNECTION_CLOSE: HeaderValue = HeaderValue::from_static("close");

pub async fn access_log(
    router: Arc<L7Router>,
    req: Request<Incoming>,
    client_ip: std::net::IpAddr,
    proto: &'static str,
    max_body_bytes: usize,
    permit: Arc<OwnedSemaphorePermit>,
    tracker: TaskTracker,
) -> Result<Response<RespBody>, Infallible> {
    let start = std::time::Instant::now();
    let method = req.method().clone();
    let request_id = resolve_request_id(req.headers());
    let path = req.uri().path().to_string();
    let pool = router
        .select_pool(&path, req.headers())
        .0
        .name()
        .to_string();
    let response_headers = router.response_headers(&path, req.headers());

    let mut res = if !router.allows_ip(&path, req.headers(), client_ip) {
        router.error_pages.respond(ProxError::IpAccessDenied)
    } else {
        match router.check_rate_limit(&path, req.headers(), client_ip) {
            Ok(()) => {
                handle_request(
                    Arc::clone(&router),
                    req,
                    client_ip,
                    proto,
                    &request_id,
                    max_body_bytes,
                    permit,
                    tracker,
                )
                .await?
            }
            Err(seconds) => {
                let mut response = router.error_pages.respond(ProxError::RateLimitExceeded);
                response
                    .headers_mut()
                    .insert(RETRY_AFTER, HeaderValue::from(seconds));
                response
            }
        }
    };

    if let Some(response_headers) = response_headers {
        for (name, value) in response_headers {
            res.headers_mut().insert(name.clone(), value.clone());
        }
    }

    metrics::counter!("prox_http_requests_total", "pool" => pool.clone(), "status" => res.status().as_u16().to_string()).increment(1);
    metrics::histogram!("prox_http_request_duration_seconds", "pool" => pool.clone())
        .record(start.elapsed().as_secs_f64());

    let backend = res
        .extensions()
        .get::<Backend>()
        .map_or("-", |b| b.0.as_str());
    tracing::info!(
        client = %client_ip,
        request_id = request_id.to_str().unwrap_or("-"),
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
    request_id: &HeaderValue,
    max_body_bytes: usize,
    permit: Arc<OwnedSemaphorePermit>,
    tracker: TaskTracker,
) -> Result<Response<RespBody>, Infallible> {
    let mut req = req;
    if req
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .is_some_and(|l| l > max_body_bytes as u64)
    {
        return Ok(body_too_large_response(&router));
    }
    let is_ws = req
        .headers()
        .get(UPGRADE)
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"));
    let mut client_upgrade = is_ws.then(|| hyper::upgrade::on(&mut req));

    let (parts, body) = req.into_parts();
    let path = parts.uri.path();
    let (lb, req_timeout, pool_max_attempt, extra_headers, stripped_prefix) =
        router.select_pool(path, &parts.headers);

    let is_idempotent = matches!(parts.method, Method::GET | Method::HEAD | Method::OPTIONS);
    let max_attempts = if is_idempotent && body.is_end_stream() {
        pool_max_attempt
    } else {
        1
    };

    let body_too_large = Arc::new(AtomicBool::new(false));
    let overflowed = Arc::clone(&body_too_large);
    let body: ReqBody = Limited::new(body, max_body_bytes)
        .map_err(move |err| {
            if err.downcast_ref::<LengthLimitError>().is_some() {
                overflowed.store(true, Ordering::Relaxed);
            }
            err
        })
        .boxed();
    let mut body = Some(body);
    let mut last_error = ProxError::UpstreamError;
    let path_query = forward_path_query(&parts.uri, stripped_prefix);

    for att in 1..=max_attempts {
        let Some((addr, guard)) = lb.reserve_available() else {
            let mut response = router
                .error_pages
                .respond(ProxError::AllBackendsCollingDown);
            response.headers_mut().insert(CONNECTION, CONNECTION_CLOSE);
            return Ok(response);
        };
        let backend_url = if addr.starts_with("http://") || addr.starts_with("https://") {
            format!("{addr}{path_query}")
        } else {
            format!("http://{addr}{path_query}")
        };
        let Ok(uri) = backend_url.parse::<Uri>() else {
            return Ok(router.error_pages.respond(ProxError::InvalidBackendAddress));
        };
        let Some(authority) = uri
            .authority()
            .map(|authority| authority.as_str().to_string())
        else {
            return Ok(router.error_pages.respond(ProxError::InvalidBackendAddress));
        };

        let ctx = HeaderContext {
            addr: &authority,
            client_ip,
            proto,
            path_query: &path_query,
            stripped_prefix,
            secret: router.secret.as_deref(),
            request_id,
        };

        let out_body = body.take().unwrap_or_else(|| {
            Empty::<Bytes>::new()
                .map_err(|never| match never {})
                .boxed()
        });

        let mut out = Request::new(out_body);
        *out.method_mut() = parts.method.clone();
        *out.uri_mut() = uri;
        *out.headers_mut() = build_headers(&parts, extra_headers, &ctx);

        if is_ws {
            out.headers_mut().insert(CONNECTION, WS_CONNECTION_UPGRADE);
            out.headers_mut().insert(UPGRADE, WS_UPGRADE_PROTOCOL);
        }

        let result = timeout(req_timeout, router.client.request(out)).await;
        if body_too_large.load(Ordering::Relaxed) {
            return Ok(body_too_large_response(&router));
        }
        match result {
            Ok(Ok(mut res)) if is_ws && res.status() == StatusCode::SWITCHING_PROTOCOLS => {
                guard.record_success();
                let backend_upgrade = hyper::upgrade::on(&mut res);
                if let Some(client_upgrade) = client_upgrade.take() {
                    tracker.spawn(async move {
                        let _permit = permit;
                        let _guard = guard;
                        match tokio::try_join!(client_upgrade, backend_upgrade) {
                            Ok((client, backend)) => {
                                let mut client = TokioIo::new(client);
                                let mut backend = TokioIo::new(backend);
                                if let Err(e) = copy_bidirectional(&mut client, &mut backend).await
                                {
                                    tracing::warn!("websocket disconnected: {e}");
                                }
                            }
                            Err(e) => tracing::warn!("websocket upgrade failed: {e}"),
                        }
                    });
                }
                res.extensions_mut().insert(Backend(addr.to_string()));
                return Ok(res.map(|b| b.boxed()));
            }

            Ok(Ok(mut res)) => {
                let server_error = res.status().is_server_error();
                if server_error {
                    guard.record_failure();
                } else if !guard.is_probe() || res.body().is_end_stream() {
                    guard.record_success();
                }
                strip_hop_by_hop(res.headers_mut());
                res.extensions_mut().insert(Backend(addr.to_string()));
                res.headers_mut().insert(X_PROXY, X_PROXY_VALUE);
                return Ok(res.map(|b| tracked_body(b, guard, !server_error)));
            }
            Ok(Err(err)) => {
                guard.record_failure();
                if err.is_connect() {
                    lb.mark_down(addr);
                }
                tracing::warn!(
                    "L7 upstream error from {addr} (attempt {att}/{max_attempts}): {err}"
                );
                last_error = ProxError::UpstreamError;
            }
            Err(_) => {
                guard.record_failure();
                tracing::warn!("L7 timeout from {addr} (attempt {att}/{max_attempts})");
                last_error = ProxError::UpstreamTimeout;
            }
        }
    }

    Ok(router.error_pages.respond(last_error))
}

fn body_too_large_response(router: &L7Router) -> Response<RespBody> {
    let mut response = router.error_pages.respond(ProxError::RequestBodyTooLarge);
    response.headers_mut().insert(CONNECTION, CONNECTION_CLOSE);
    response
}

fn forward_path_query(uri: &Uri, prefix: Option<&str>) -> String {
    let path = uri.path();
    let p = prefix.map_or(path, |prefix| path.strip_prefix(prefix).unwrap_or(path));
    let mut forwarded = if p.is_empty() {
        "/".to_string()
    } else if p.starts_with('/') {
        p.to_string()
    } else {
        format!("/{p}")
    };
    if let Some(query) = uri.query() {
        forwarded.push('?');
        forwarded.push_str(query);
    }
    forwarded
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_route_prefix_and_keeps_query() {
        for (uri, prefix, expected) in [
            ("/api/users", Some("/api"), "/users"),
            ("/api", Some("/api"), "/"),
            ("/api/users?page=2", Some("/api"), "/users?page=2"),
            ("/users?page=2", Some("/"), "/users?page=2"),
            ("/api/users?page=2", None, "/api/users?page=2"),
        ] {
            assert_eq!(forward_path_query(&uri.parse().unwrap(), prefix), expected);
        }
    }
}
