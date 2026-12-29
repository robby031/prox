use crate::proxy::proxy_l7::L7Router;
use crate::proxy::proxy_l7::errors::ProxError;
use crate::proxy::proxy_l7::handler::{Backend, handle_request};
use crate::proxy::proxy_l7::headers::resolve_request_id;
use crate::proxy::proxy_l7::response::RespBody;

use anyhow::Result;
use hyper::body::Incoming;
use hyper::header::{HeaderValue, RETRY_AFTER};
use hyper::{Request, Response};
use std::convert::Infallible;
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::task::TaskTracker;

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
    let req_id = resolve_request_id(req.headers());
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
                    &req_id,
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
    metrics::histogram!(
        "prox_http_request_duration_seconds", "pool" => pool.clone())
    .record(start.elapsed().as_secs_f64());

    let backend = res
        .extensions()
        .get::<Backend>()
        .map_or("-", |b| b.0.as_str());
    tracing::info!(
        client = %client_ip,
        request_id = req_id.to_str().unwrap_or("-"),
        %method,
        path,
        pool,
        backend,
        status = res.status().as_u16(),
        ms = start.elapsed().as_millis() as u64,
    );
    Ok(res)
}
