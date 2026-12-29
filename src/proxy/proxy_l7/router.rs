use crate::config::l7::circuit_breaker::CircuitBreakerConfig;
use crate::config::l7::rate_limit::RateLimitConfig;
use crate::config::l7::route::{RouteConfig, parse_ip_net};
use crate::lb::round_robin::RoundRobin;
use crate::proxy::proxy_l7::health;
use crate::proxy::proxy_l7::parse_headers;
use crate::proxy::proxy_l7::rate_limit::RateLimit;
use crate::proxy::proxy_l7::response::{ErrorPages, HttpClient, build_client};

use anyhow::Result;
use hyper::header::{HOST, HeaderMap};
use ipnet::IpNet;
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
    response_headers: HeaderMap,
    allow_ips: Vec<IpNet>,
    deny_ips: Vec<IpNet>,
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

pub struct RouterContext<'a> {
    pub routes_cfg: Vec<RouteConfig>,
    pub fallback: Arc<RoundRobin>,
    pub fallback_timeout_ms: u64,
    pub fallback_max_attempt: usize,
    pub fallback_headers: HashMap<String, String>,
    pub rate_limit_cfg: Option<RateLimitConfig>,
    pub secret: Option<String>,
    pub interval_health: u64,
    pub backend_ca_cert: Option<&'a str>,
    pub health_path: &'a str,
    pub circuit_breaker_cfg: Option<CircuitBreakerConfig>,
    pub error_page_paths: &'a HashMap<String, String>,
}

impl L7Router {
    pub fn new(ctx: RouterContext<'_>) -> Result<Self> {
        let mut routes = ctx
            .routes_cfg
            .into_iter()
            .map(|r| {
                let headers = parse_headers(&r.headers)?;
                let response_headers = parse_headers(&r.response_headers)?;
                let allow_ips = r
                    .allow_ips
                    .iter()
                    .map(|ip| parse_ip_net(ip))
                    .collect::<Result<Vec<_>>>()?;
                let deny_ips = r
                    .deny_ips
                    .iter()
                    .map(|ip| parse_ip_net(ip))
                    .collect::<Result<Vec<_>>>()?;
                let rate_limit = r
                    .rate_limit
                    .or_else(|| ctx.rate_limit_cfg.clone())
                    .map(RateLimit::new);
                let health_path = r.health_path.unwrap_or_else(|| ctx.health_path.to_string());
                let host = r
                    .host
                    .map(|h| h.trim().to_ascii_lowercase())
                    .filter(|h| !h.is_empty());
                let name = host
                    .as_ref()
                    .map_or_else(|| r.prefix.clone(), |host| format!("{host}{}", r.prefix));
                let circuit_breaker = r
                    .circuit_breaker
                    .or_else(|| ctx.circuit_breaker_cfg.clone())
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
                    response_headers,
                    allow_ips,
                    deny_ips,
                    rate_limit,
                    health_path,
                    lb,
                    prefix: r.prefix,
                    strip_prefix: r.strip_prefix,
                    host,
                    timeout,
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

        let fallback_timeout = Duration::from_millis(ctx.fallback_timeout_ms);
        let fallback_headers = parse_headers(&ctx.fallback_headers)?;
        let client = build_client(ctx.backend_ca_cert)?;
        let error_pages = ErrorPages::load(ctx.error_page_paths)?;
        let rate_limit = ctx.rate_limit_cfg.map(RateLimit::new);
        let mut health_tasks = vec![health::spawn(
            Arc::clone(&ctx.fallback),
            client.clone(),
            ctx.interval_health,
            ctx.health_path.to_string(),
            fallback_timeout,
        )];
        health_tasks.extend(routes.iter().map(|r| {
            health::spawn(
                Arc::clone(&r.lb),
                client.clone(),
                ctx.interval_health,
                r.health_path.clone(),
                r.timeout,
            )
        }));

        Ok(Self {
            routes,
            fallback: ctx.fallback,
            fallback_timeout,
            fallback_max_attempt: ctx.fallback_max_attempt,
            fallback_headers,
            secret: ctx.secret,
            client,
            error_pages,
            rate_limit,
            health_tasks,
        })
    }

    pub fn stop_tasks(&self) {
        for t in &self.health_tasks {
            t.abort();
        }
        if let Some(rate_limit) = &self.rate_limit {
            rate_limit.stop();
        }
        for r in &self.routes {
            if let Some(rate_limit) = &r.rate_limit {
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
            .and_then(|r| r.rate_limit.as_ref())
            .or(self.rate_limit.as_ref())
            .map_or(Ok(()), |l| l.check(ip))
    }

    pub fn allows_ip(&self, path: &str, headers: &HeaderMap, ip: IpAddr) -> bool {
        let mapped_ip = match ip {
            IpAddr::V6(addr) => addr.to_ipv4_mapped().map(IpAddr::V4),
            _ => None,
        };
        let matches_ip = |net: &IpNet| {
            net.contains(&ip) || mapped_ip.is_some_and(|mapped| net.contains(&mapped))
        };
        self.find_route(path, headers).is_none_or(|route| {
            !route.deny_ips.iter().any(matches_ip)
                && (route.allow_ips.is_empty() || route.allow_ips.iter().any(matches_ip))
        })
    }

    pub fn select_pool(
        &self,
        path: &str,
        headers: &HeaderMap,
    ) -> (&Arc<RoundRobin>, Duration, usize, &HeaderMap, Option<&str>) {
        if let Some(r) = self.find_route(path, headers) {
            return (
                &r.lb,
                r.timeout,
                r.max_attempt,
                &r.headers,
                r.strip_prefix.then_some(r.prefix.as_str()),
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

    pub fn response_headers(&self, path: &str, headers: &HeaderMap) -> Option<&HeaderMap> {
        self.find_route(path, headers).map(|r| &r.response_headers)
    }

    fn find_route(&self, path: &str, headers: &HeaderMap) -> Option<&RoutePool> {
        let host = headers
            .get(HOST)
            .and_then(|v| v.to_str().ok())
            .map(host_name);
        self.routes.iter().find(|r| {
            r.host
                .as_deref()
                .is_none_or(|expected| host.is_some_and(|h| h.eq_ignore_ascii_case(expected)))
                && prefix_matches(path, &r.prefix)
        })
    }
}

fn host_name(host_name: &str) -> &str {
    let v = host_name.trim();
    if v.starts_with('[') {
        v.find(']').map_or(v, |end| &v[..=end])
    } else {
        v.split_once(':').map_or(v, |(h, _)| h)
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

    fn route(host: Option<&str>, prefix: &str) -> RouteConfig {
        RouteConfig {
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
            response_headers: HashMap::new(),
            allow_ips: Vec::new(),
            deny_ips: Vec::new(),
            rate_limit: None,
            health_path: None,
            circuit_breaker: None,
        }
    }

    fn fallback() -> Arc<RoundRobin> {
        Arc::new(RoundRobin::new(
            "l7",
            vec!["127.0.0.1:1".into()],
            100,
            crate::lb::Balance::RoundRobin,
        ))
    }

    fn router(
        routes: Vec<RouteConfig>,
        fallback: Arc<RoundRobin>,
        rate_limit: Option<RateLimitConfig>,
    ) -> L7Router {
        let ctx = RouterContext {
            routes_cfg: routes,
            fallback,
            fallback_timeout_ms: 100,
            fallback_max_attempt: 1,
            fallback_headers: HashMap::new(),
            rate_limit_cfg: rate_limit,
            secret: None,
            interval_health: 5,
            backend_ca_cert: None,
            health_path: "/",
            circuit_breaker_cfg: None,
            error_page_paths: &HashMap::new(),
        };
        L7Router::new(ctx).unwrap()
    }

    #[test]
    fn route_matching_helpers_respect_segment_boundaries_and_ports() {
        assert!(prefix_matches("/api", "/api"));
        assert!(prefix_matches("/api/users", "/api"));
        assert!(!prefix_matches("/apixyz", "/api"));
        assert!(!prefix_matches("/", "/api"));
        assert!(prefix_matches("/apapun", "/"));

        assert_eq!(host_name("API.Localhost:8080"), "API.Localhost");
        assert_eq!(host_name("[::1]:8080"), "[::1]");
    }

    #[tokio::test]
    async fn route_ip_rules_use_peer_ip_and_deny_takes_precedence() {
        let mut admin = route(Some("admin.localhost"), "/admin");
        admin.allow_ips = vec!["192.0.2.0/24".into(), "2001:db8::/32".into()];
        admin.deny_ips = vec!["192.0.2.3".into(), "::ffff:192.0.2.4/128".into()];
        let mut denied = route(None, "/blocked");
        denied.deny_ips = vec!["203.0.113.0/24".into()];
        let router = router(vec![admin, denied], fallback(), None);
        let mut headers = HeaderMap::new();
        headers.insert(HOST, "admin.localhost".parse().unwrap());
        headers.insert("x-forwarded-for", "192.0.2.2".parse().unwrap());

        assert!(router.allows_ip("/admin", &headers, "192.0.2.2".parse().unwrap()));
        assert!(router.allows_ip("/admin", &headers, "::ffff:192.0.2.2".parse().unwrap()));
        assert!(!router.allows_ip("/admin", &headers, "192.0.2.3".parse().unwrap()));
        assert!(!router.allows_ip("/admin", &headers, "::ffff:192.0.2.4".parse().unwrap()));
        assert!(!router.allows_ip("/admin", &headers, "198.51.100.1".parse().unwrap()));
        assert!(router.allows_ip("/admin", &headers, "2001:db8::1".parse().unwrap()));
        assert!(!router.allows_ip("/admin", &headers, "2001:db9::1".parse().unwrap()));
        assert!(router.allows_ip("/public", &headers, "198.51.100.1".parse().unwrap()));

        headers.insert(HOST, "other.localhost".parse().unwrap());
        assert!(router.allows_ip("/admin", &headers, "198.51.100.1".parse().unwrap()));
        assert!(!router.allows_ip("/blocked", &headers, "203.0.113.1".parse().unwrap()));
        assert!(router.allows_ip("/blocked", &headers, "198.51.100.1".parse().unwrap()));
    }

    #[tokio::test]
    async fn host_routes_and_route_settings_are_selected() {
        let mut api = route(None, "/api");
        api.strip_prefix = true;
        api.health_path = Some("/ready".into());
        let routes = vec![
            route(None, "/"),
            api,
            route(None, "/api/deep"),
            route(Some("api.localhost"), "/"),
            route(Some("api.localhost"), "/api"),
            route(Some("other.localhost"), "/"),
            route(Some(""), "/public"),
        ];
        let router = router(routes, fallback(), None);
        assert_eq!(
            router
                .routes
                .iter()
                .filter(|route| route.health_path == "/")
                .count(),
            router.routes.len() - 1
        );
        let api = router
            .routes
            .iter()
            .find(|route| route.host.is_none() && route.prefix == "/api")
            .unwrap();
        assert_eq!(api.health_path, "/ready");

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
        let (pool, _, _, _, stripped) = router.select_pool("/api/test", &headers);
        assert_eq!(pool.name(), "/api");
        assert_eq!(stripped, Some("/api"));
        assert_eq!(router.select_pool("/public", &headers).0.name(), "/public");
        let (pool, _, _, _, stripped) = router.select_pool("/other", &headers);
        assert_eq!(pool.name(), "/");
        assert_eq!(stripped, None);
    }

    #[tokio::test]
    async fn route_rate_limit_overrides_independent_fallback() {
        let mut limited = route(Some("limited.localhost"), "/api");
        limited.rate_limit = Some(RateLimitConfig {
            requests_per_sec: 1,
            burst: 2,
            interval_clean_up: 60,
        });
        let routes = vec![route(None, "/api"), limited];
        let router = router(
            routes,
            fallback(),
            Some(RateLimitConfig {
                requests_per_sec: 1,
                burst: 1,
                interval_clean_up: 60,
            }),
        );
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
        let mut route = route(None, "/api");
        route.backends = vec!["127.0.0.1:2".into()];
        let router = router(vec![route], fallback, None);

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
