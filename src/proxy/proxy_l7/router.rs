use crate::config::l7::circuit_breaker::CircuitBreakerConfig;
use crate::config::l7::rate_limit::RateLimitConfig;
use crate::config::l7::route::RouteConfig;
use crate::lb::round_robin::RoundRobin;
use crate::proxy::proxy_l7::health;
use crate::proxy::proxy_l7::parse_headers;
use crate::proxy::proxy_l7::rate_limit::RateLimit;
use crate::proxy::proxy_l7::response::{ErrorPages, HttpClient, build_client};

use anyhow::Result;
use hyper::header::{HOST, HeaderMap};
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

struct RoutePool {
    prefix: String,
    strip_prefix: bool,
    host: Option<String>,
    lb: Arc<RoundRobin>,
    timeout: Duration,
    max_attempt: usize,
    headers: HeaderMap,
    rate_limit: Option<RateLimit>,
    health_path: String,
}

pub struct L7Router {
    routes: Vec<RoutePool>,
    fallback: Arc<RoundRobin>,
    fallback_timeout: Duration,
    fallback_max_attempt: usize,
    fallback_headers: HeaderMap,
    pub secret: Option<String>,
    pub client: HttpClient,
    pub error_pages: ErrorPages,
    rate_limit: Option<RateLimit>,
    health_tasks: Vec<JoinHandle<()>>,
}

impl L7Router {
    pub fn new(
        routes_cfg: Vec<RouteConfig>,
        fallback: Arc<RoundRobin>,
        fallback_timeout_ms: u64,
        fallback_max_attempt: usize,
        fallback_headers: HashMap<String, String>,
        rate_limit_cfg: Option<RateLimitConfig>,
        secret: Option<String>,
        interval_health: u64,
        backend_ca_cert: Option<&str>,
        health_path: &str,
        circuit_breaker_cfg: Option<CircuitBreakerConfig>,
        error_page_paths: &HashMap<String, String>,
    ) -> Result<Self> {
        let mut routes = routes_cfg
            .into_iter()
            .map(|r| {
                let headers = parse_headers(&r.headers)?;
                let host = r
                    .host
                    .map(|host| host.trim().to_ascii_lowercase())
                    .filter(|host| !host.is_empty());
                let name = host
                    .as_ref()
                    .map_or_else(|| r.prefix.clone(), |host| format!("{host}{}", r.prefix));
                let circuit_breaker = r
                    .circuit_breaker
                    .or_else(|| circuit_breaker_cfg.clone())
                    .map(|config| config.settings());
                let lb = Arc::new(RoundRobin::new_with_options(
                    name,
                    r.backends,
                    r.backup_backends,
                    &r.backend_weights,
                    r.timeout_ms,
                    r.balance,
                    circuit_breaker,
                ));
                let timeout = Duration::from_millis(r.timeout_ms);

                Ok(RoutePool {
                    headers,
                    rate_limit: r
                        .rate_limit
                        .or_else(|| rate_limit_cfg.clone())
                        .map(RateLimit::new),
                    health_path: r.health_path.unwrap_or_else(|| health_path.to_string()),
                    lb,
                    prefix: r.prefix,
                    strip_prefix: r.strip_prefix,
                    host,
                    timeout: timeout,
                    max_attempt: r.max_attempt,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        routes.sort_by(|a, b| {
            b.host
                .is_some()
                .cmp(&a.host.is_some())
                .then_with(|| b.prefix.len().cmp(&a.prefix.len()))
        });

        let fallback_timeout = Duration::from_millis(fallback_timeout_ms);
        let fallback_headers = parse_headers(&fallback_headers)?;
        let client = build_client(backend_ca_cert)?;
        let error_pages = ErrorPages::load(error_page_paths)?;
        let rate_limit = rate_limit_cfg.map(RateLimit::new);
        let mut health_tasks = vec![health::spawn(
            Arc::clone(&fallback),
            client.clone(),
            interval_health,
            health_path.to_string(),
            fallback_timeout,
        )];
        health_tasks.extend(routes.iter().map(|route| {
            health::spawn(
                Arc::clone(&route.lb),
                client.clone(),
                interval_health,
                route.health_path.clone(),
                route.timeout,
            )
        }));

        Ok(Self {
            routes,
            fallback,
            fallback_timeout,
            fallback_max_attempt: fallback_max_attempt,
            fallback_headers,
            secret: secret,
            client: client,
            error_pages,
            rate_limit,
            health_tasks,
        })
    }

    pub fn stop_tasks(&self) {
        for task in &self.health_tasks {
            task.abort();
        }
        if let Some(rate_limit) = &self.rate_limit {
            rate_limit.stop();
        }
        for route in &self.routes {
            if let Some(rate_limit) = &route.rate_limit {
                rate_limit.stop();
            }
        }
    }

    pub fn check_rate_limit(
        &self,
        path: &str,
        headers: &HeaderMap,
        ip: IpAddr,
    ) -> std::result::Result<(), u64> {
        self.find_route(path, headers)
            .and_then(|route| route.rate_limit.as_ref())
            .or_else(|| self.rate_limit.as_ref())
            .map_or(Ok(()), |limit| limit.check(ip))
    }

    pub fn select_pool(
        &self,
        path: &str,
        headers: &HeaderMap,
    ) -> (&Arc<RoundRobin>, Duration, usize, &HeaderMap, Option<&str>) {
        if let Some(route) = self.find_route(path, headers) {
            return (
                &route.lb,
                route.timeout,
                route.max_attempt,
                &route.headers,
                route.strip_prefix.then_some(route.prefix.as_str()),
            );
        }
        (
            &self.fallback,
            self.fallback_timeout,
            self.fallback_max_attempt,
            &self.fallback_headers,
            None,
        )
    }

    fn find_route(&self, path: &str, headers: &HeaderMap) -> Option<&RoutePool> {
        let host = headers
            .get(HOST)
            .and_then(|value| value.to_str().ok())
            .map(host_name);
        self.routes.iter().find(|route| {
            route
                .host
                .as_deref()
                .is_none_or(|expected| host.is_some_and(|host| host.eq_ignore_ascii_case(expected)))
                && prefix_matches(path, &route.prefix)
        })
    }
}

fn host_name(value: &str) -> &str {
    let value = value.trim();
    if value.starts_with('[') {
        value.find(']').map_or(value, |end| &value[..=end])
    } else {
        value.split_once(':').map_or(value, |(host, _)| host)
    }
}

impl Drop for L7Router {
    fn drop(&mut self) {
        self.stop_tasks();
    }
}

pub fn prefix_matches(path: &str, prefix: &str) -> bool {
    path.strip_prefix(prefix).is_some_and(|remains| {
        remains.is_empty() || remains.starts_with('/') || prefix.ends_with('/')
    })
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

    #[test]
    fn host_name_ignores_port() {
        assert_eq!(host_name("API.Localhost:8080"), "API.Localhost");
        assert_eq!(host_name("[::1]:8080"), "[::1]");
    }

    #[tokio::test]
    async fn host_routes_win_before_generic_routes() {
        let route = |host: Option<&str>, prefix: &str| RouteConfig {
            prefix: prefix.into(),
            strip_prefix: false,
            host: host.map(str::to_string),
            backends: vec!["127.0.0.1:1".into()],
            backup_backends: Vec::new(),
            backend_weights: HashMap::new(),
            balance: crate::lb::Balance::RoundRobin,
            timeout_ms: 100,
            max_attempt: 1,
            headers: HashMap::new(),
            rate_limit: None,
            health_path: None,
            circuit_breaker: None,
        };
        let routes = vec![
            route(None, "/"),
            route(None, "/api"),
            route(None, "/api/deep"),
            route(Some("api.localhost"), "/"),
            route(Some("api.localhost"), "/api"),
            route(Some("other.localhost"), "/"),
            route(Some(""), "/public"),
        ];
        let fallback = Arc::new(RoundRobin::new(
            "l7",
            vec!["127.0.0.1:1".into()],
            100,
            crate::lb::Balance::RoundRobin,
        ));
        let router = L7Router::new(
            routes,
            fallback,
            100,
            1,
            HashMap::new(),
            None,
            None,
            5,
            None,
            "/",
            None,
            &HashMap::new(),
        )
        .unwrap();
        assert!(router.routes.iter().all(|route| route.health_path == "/"));
        let mut headers = HeaderMap::new();
        headers.insert(HOST, "API.LOCALHOST:8080".parse().unwrap());

        assert_eq!(
            router.select_pool("/api/test", &headers).0.name(),
            "api.localhost/api"
        );
        assert_eq!(
            router.select_pool("/api/deep", &headers).0.name(),
            "api.localhost/api"
        );
        assert_eq!(
            router.select_pool("/other", &headers).0.name(),
            "api.localhost/"
        );
        headers.insert(HOST, "unknown.localhost".parse().unwrap());
        assert_eq!(router.select_pool("/api/test", &headers).0.name(), "/api");
        assert_eq!(router.select_pool("/public", &headers).0.name(), "/public");
        assert_eq!(router.select_pool("/other", &headers).0.name(), "/");
    }

    #[tokio::test]
    async fn selected_route_exposes_prefix_to_strip() {
        let route = RouteConfig {
            prefix: "/api".into(),
            strip_prefix: true,
            host: None,
            backends: vec!["127.0.0.1:1".into()],
            backup_backends: Vec::new(),
            backend_weights: HashMap::new(),
            balance: crate::lb::Balance::RoundRobin,
            timeout_ms: 100,
            max_attempt: 1,
            headers: HashMap::new(),
            rate_limit: None,
            health_path: Some("/ready".into()),
            circuit_breaker: None,
        };
        let fallback = Arc::new(RoundRobin::new(
            "l7",
            vec!["127.0.0.1:1".into()],
            100,
            crate::lb::Balance::RoundRobin,
        ));
        let router = L7Router::new(
            vec![route],
            fallback,
            100,
            1,
            HashMap::new(),
            None,
            None,
            5,
            None,
            "/health",
            None,
            &HashMap::new(),
        )
        .unwrap();

        assert_eq!(
            router.select_pool("/api/users", &HeaderMap::new()).4,
            Some("/api")
        );
        assert_eq!(router.select_pool("/other", &HeaderMap::new()).4, None);
        assert_eq!(router.routes[0].health_path, "/ready");
    }

    #[tokio::test]
    async fn route_rate_limit_overrides_independent_fallback() {
        let route = |prefix: &str, host: Option<&str>, rate_limit| RouteConfig {
            prefix: prefix.into(),
            strip_prefix: false,
            host: host.map(str::to_string),
            backends: vec!["127.0.0.1:1".into()],
            backup_backends: Vec::new(),
            backend_weights: HashMap::new(),
            balance: crate::lb::Balance::RoundRobin,
            timeout_ms: 100,
            max_attempt: 1,
            headers: HashMap::new(),
            rate_limit,
            health_path: None,
            circuit_breaker: None,
        };
        let routes = vec![
            route("/api", None, None),
            route(
                "/api",
                Some("limited.localhost"),
                Some(RateLimitConfig {
                    requests_per_sec: 1,
                    burst: 2,
                    interval_clean_up: 60,
                }),
            ),
        ];
        let fallback = Arc::new(RoundRobin::new(
            "l7",
            vec!["127.0.0.1:1".into()],
            100,
            crate::lb::Balance::RoundRobin,
        ));
        let router = L7Router::new(
            routes,
            fallback,
            100,
            1,
            HashMap::new(),
            Some(RateLimitConfig {
                requests_per_sec: 1,
                burst: 1,
                interval_clean_up: 60,
            }),
            None,
            5,
            None,
            "/",
            None,
            &HashMap::new(),
        )
        .unwrap();
        let ip = "127.0.0.1".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(HOST, "limited.localhost".parse().unwrap());

        assert_eq!(router.check_rate_limit("/api/users", &headers, ip), Ok(()));
        assert_eq!(router.check_rate_limit("/api/users", &headers, ip), Ok(()));
        assert_eq!(router.check_rate_limit("/api/users", &headers, ip), Err(1));

        headers.insert(HOST, "other.localhost".parse().unwrap());
        assert_eq!(router.check_rate_limit("/api/users", &headers, ip), Ok(()));
        assert_eq!(router.check_rate_limit("/api/users", &headers, ip), Err(1));
        assert_eq!(router.check_rate_limit("/unmatched", &headers, ip), Ok(()));
        assert_eq!(router.check_rate_limit("/unmatched", &headers, ip), Err(1));
    }

    #[tokio::test]
    async fn stopping_router_stops_pool_health_checks() {
        let fallback = Arc::new(RoundRobin::new(
            "fallback",
            vec!["127.0.0.1:1".into()],
            100,
            crate::lb::Balance::RoundRobin,
        ));
        let route = RouteConfig {
            prefix: "/api".into(),
            strip_prefix: false,
            host: None,
            backends: vec!["127.0.0.1:2".into()],
            backup_backends: Vec::new(),
            backend_weights: HashMap::new(),
            balance: crate::lb::Balance::RoundRobin,
            timeout_ms: 100,
            max_attempt: 1,
            headers: HashMap::new(),
            rate_limit: None,
            health_path: None,
            circuit_breaker: None,
        };
        let router = L7Router::new(
            vec![route],
            fallback,
            100,
            1,
            HashMap::new(),
            None,
            None,
            5,
            None,
            "/",
            None,
            &HashMap::new(),
        )
        .unwrap();

        router.stop_tasks();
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
