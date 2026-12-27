use crate::config::config_l7::RouteConfig;
use crate::lb::health;
use crate::lb::round_robin::RoundRobin;
use crate::proxy::proxy_l7::parse_headers;
use crate::proxy::proxy_l7::response::HttpClient;

use anyhow::Result;
use hyper::header::HeaderMap;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone)]
struct RoutePool {
    prefix: String,
    lb: Arc<RoundRobin>,
    timeout: Duration,
    max_attempt: usize,
    headers: HeaderMap,
}

pub struct L7Router {
    routes: Vec<RoutePool>,
    fallback: Arc<RoundRobin>,
    fallback_timeout: Duration,
    fallback_max_attempt: usize,
    fallback_headers: HeaderMap,
    pub secret: Option<String>,
    pub client: HttpClient,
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

    pub fn select_pool(&self, path: &str) -> (&Arc<RoundRobin>, Duration, usize, &HeaderMap) {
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

pub fn prefix_matches(path: &str, prefix: &str) -> bool {
    path.strip_prefix(prefix)
        .is_some_and(|sisa| sisa.is_empty() || sisa.starts_with('/') || prefix.ends_with('/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_matches_segment_boundary() {
        assert!(prefix_matches("/api", "/api"));
        assert!(prefix_matches("/api/users", "/api"));
        assert!(!prefix_matches("/apixyz", "/api"));
        assert!(!prefix_matches("/", "/api"));
        assert!(prefix_matches("/apapun", "/"));
    }
}
