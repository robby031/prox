pub mod circuit_breaker;
mod headers;
mod http_redirect;
pub mod rate_limit;
pub mod route;
pub(crate) mod tls;

use crate::config::l7::circuit_breaker::CircuitBreakerConfig;
use crate::config::l7::headers::HeadersConfig;
use crate::config::l7::http_redirect::HttpRedirectConfig;
use crate::config::l7::rate_limit::RateLimitConfig;
use crate::config::l7::route::RouteConfig;
use crate::config::l7::tls::TlsConfig;
use crate::config::validate_backend_weights;
use crate::lb::Balance;
use anyhow::{Context, Result, ensure};
use hyper::Uri;
use serde::Deserialize;
use std::collections::HashMap;

#[derive(Debug, Clone, Deserialize)]
pub struct L7Config {
    pub listen_addr: String,
    pub backends: Vec<String>,
    #[serde(default)]
    pub backup_backends: Vec<String>,
    #[serde(default)]
    pub backend_weights: HashMap<String, u32>,
    #[serde(default)]
    pub balance: Balance,
    #[serde(default = "super::default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_attempt")]
    pub max_attempt: usize,
    #[serde(default)]
    pub routes: Vec<RouteConfig>,
    #[serde(default)]
    pub headers: HeadersConfig,
    pub rate_limit: Option<RateLimitConfig>,
    pub circuit_breaker: Option<CircuitBreakerConfig>,
    #[serde(default)]
    pub error_pages: HashMap<String, String>,
    pub tls: Option<TlsConfig>,
    pub http_redirect: Option<HttpRedirectConfig>,
    pub backend_ca_cert: Option<String>,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    #[serde(default = "default_max_body_bytes")]
    pub max_body_bytes: usize,
    #[serde(default = "super::default_interval_sec")]
    pub interval_health: u64,
    #[serde(default = "default_health_path")]
    pub health_path: String,
    #[serde(default = "super::default_graceful_shutdown_timeout_sec")]
    pub graceful_shutdown_timeout_sec: u64,
}

pub fn default_max_connections() -> usize {
    1024
}

pub fn default_max_body_bytes() -> usize {
    10 * 1024 * 1024
}

pub fn default_health_path() -> String {
    "/".to_string()
}

pub fn default_max_attempt() -> usize {
    2
}

impl L7Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.backends.is_empty(),
            "config.l7.backends cannot be empty"
        );
        validate_backend_weights(&self.backends, &self.backup_backends, &self.backend_weights)?;
        ensure!(self.timeout_ms > 0, "config.l7.timeout_ms must be > 0");
        if let Some(redirect) = &self.http_redirect {
            ensure!(
                self.tls.is_some(),
                "config.l7.http_redirect requires config.l7.tls"
            );
            redirect
                .listen_addr
                .parse::<std::net::SocketAddr>()
                .context("invalid config.l7.http_redirect.listen_addr")?;
            ensure!(
                redirect.https_port > 0,
                "config.l7.http_redirect.https_port must be > 0"
            );
        }
        ensure!(
            self.interval_health > 0,
            "config.l7.interval_health must be > 0"
        );
        validate_health_path(&self.health_path)?;
        ensure!(
            self.headers.header_read_timeout_sec > 0,
            "config.l7.headers.header_read_timeout_sec must be > 0"
        );
        ensure!(self.max_attempt > 0, "config.l7.max_attempt must be > 0");
        ensure!(
            self.max_body_bytes > 0,
            "config.l7.max_body_bytes must be > 0"
        );
        ensure!(
            self.graceful_shutdown_timeout_sec > 0,
            "config.l7.graceful_shutdown_timeout_sec must be > 0"
        );
        for backend in self.backends.iter().chain(&self.backup_backends) {
            validate_backend(backend)?;
        }
        if let Some(rate_limit) = &self.rate_limit {
            rate_limit.validate("config.l7.rate_limit")?;
        }
        if let Some(circuit_breaker) = &self.circuit_breaker {
            circuit_breaker.validate("config.l7.circuit_breaker")?;
        }
        for route in &self.routes {
            route.validate()?;
        }
        Ok(())
    }
}

pub fn validate_backend(backend: &str) -> Result<()> {
    let authority = backend
        .strip_prefix("http://")
        .or_else(|| backend.strip_prefix("https://"))
        .unwrap_or(backend);
    ensure!(
        !authority.contains(['/', '?', '#', '@']),
        "invalid L7 backend: {backend}"
    );
    let url = if authority == backend {
        format!("http://{backend}")
    } else {
        backend.to_string()
    };
    let uri = url
        .parse::<Uri>()
        .with_context(|| format!("invalid L7 backend: {backend}"))?;
    ensure!(
        matches!(uri.scheme_str(), Some("http" | "https"))
            && uri.host().is_some_and(|host| !host.is_empty()),
        "invalid L7 backend: {backend}"
    );
    Ok(())
}

pub fn validate_health_path(path: &str) -> Result<()> {
    let uri = path
        .parse::<Uri>()
        .with_context(|| format!("invalid health_path: {path}"))?;
    ensure!(
        path.starts_with('/') && uri.scheme().is_none() && uri.authority().is_none(),
        "invalid health_path: {path}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{L7Config, validate_backend, validate_health_path};

    #[test]
    fn backend_accepts_http_and_https_origins() {
        for backend in [
            "localhost:3000",
            "http://localhost:3000",
            "https://localhost:3001",
        ] {
            assert!(validate_backend(backend).is_ok(), "{backend}");
        }
        for backend in [
            "https://localhost:3001/path",
            "ftp://localhost:3000",
            "https://",
            "http://:3000",
            "https://user@localhost:3000",
        ] {
            assert!(validate_backend(backend).is_err(), "{backend}");
        }
    }

    #[test]
    fn defaults_and_validates_request_limits() {
        let config: L7Config =
            toml::from_str("listen_addr = '127.0.0.1:8080'\nbackends = ['127.0.0.1:3000']")
                .unwrap();
        assert_eq!(config.max_body_bytes, 10 * 1024 * 1024);
        assert_eq!(config.graceful_shutdown_timeout_sec, 10);

        let config: L7Config = toml::from_str(
            "listen_addr = '127.0.0.1:8080'\nbackends = ['127.0.0.1:3000']\nmax_body_bytes = 0",
        )
        .unwrap();
        assert!(config.validate().is_err());
    }

    #[test]
    fn redirect_requires_tls_and_valid_port() {
        let base = "listen_addr = '127.0.0.1:443'\nbackends = ['127.0.0.1:3000']";
        let redirect = "[http_redirect]\nlisten_addr = '127.0.0.1:80'";
        let config: L7Config = toml::from_str(&format!("{base}\n{redirect}")).unwrap();
        assert!(config.validate().is_err());

        let tls = "[tls]\ncert = 'cert.pem'\nkey = 'key.pem'";
        let config: L7Config = toml::from_str(&format!("{base}\n{tls}\n{redirect}")).unwrap();
        config.validate().unwrap();
        assert_eq!(config.http_redirect.unwrap().https_port, 443);

        let config: L7Config =
            toml::from_str(&format!("{base}\n{tls}\n{redirect}\nhttps_port = 0")).unwrap();
        assert!(config.validate().is_err());
    }

    #[test]
    fn health_path_must_be_a_local_path() {
        for path in ["/", "/health", "/health?ready=1"] {
            assert!(validate_health_path(path).is_ok(), "{path}");
        }
        for path in ["health", "http://localhost/health", ""] {
            assert!(validate_health_path(path).is_err(), "{path}");
        }
    }

    #[test]
    fn validates_backup_and_weight_config() {
        let config: L7Config = toml::from_str(
            "listen_addr = '127.0.0.1:8080'\nbackends = ['127.0.0.1:3000']\nbackup_backends = ['https://backup.local:443']\n[backend_weights]\n'127.0.0.1:3000' = 3",
        ).unwrap();
        config.validate().unwrap();
        assert_eq!(config.backend_weights["127.0.0.1:3000"], 3);

        for config in [
            "backends = ['a:1']\nbackup_backends = ['a:1']",
            "backends = ['a:1']\n[backend_weights]\n'a:1' = 0",
            "backends = ['a:1']\n[backend_weights]\n'other:2' = 2",
            "backends = ['a:1']\nbackup_backends = ['ftp://other:2']",
        ] {
            let config: L7Config =
                toml::from_str(&format!("listen_addr = '127.0.0.1:8080'\n{config}")).unwrap();
            assert!(config.validate().is_err());
        }
    }
}
