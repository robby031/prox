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
use tokio::task::JoinHandle;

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
    health_tasks: Vec<JoinHandle<()>>,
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

        let fallback_headers = parse_headers(&fallback_headers)?;
        let mut health_tasks = vec![health::spawn(Arc::clone(&fallback))];
        health_tasks.extend(
            routes
                .iter()
                .map(|route| health::spawn(Arc::clone(&route.lb))),
        );

        Ok(Self {
            routes,
            fallback,
            fallback_timeout: Duration::from_millis(fallback_timeout_ms),
            fallback_max_attempt: fallback_max_attempt,
            fallback_headers,
            secret: secret,
            client: Client::builder(TokioExecutor::new()).build_http(),
            health_tasks,
        })
    }

    pub fn stop_health(&self) {
        for task in &self.health_tasks {
            task.abort();
        }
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

impl Drop for L7Router {
    fn drop(&mut self) {
        self.stop_health();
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

    #[tokio::test]
    async fn stopping_router_stops_pool_health_checks() {
        let fallback = Arc::new(RoundRobin::new("fallback", vec!["127.0.0.1:1".into()], 100));
        let route = RouteConfig {
            prefix: "/api".into(),
            backends: vec!["127.0.0.1:2".into()],
            timeout_ms: 100,
            max_attempt: 1,
            headers: HashMap::new(),
        };
        let router = L7Router::new(vec![route], fallback, 100, 1, HashMap::new(), None).unwrap();

        router.stop_health();
        for task in &router.health_tasks {
            for _ in 0..10 {
                if task.is_finished() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(task.is_finished());
        }
    }
}
