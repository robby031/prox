use crate::lb::Balance;
use anyhow::{Result, ensure};
use serde::Deserialize;
use std::collections::HashMap;

#[derive(Debug, Clone, Deserialize)]
pub struct L7Config {
    pub listen_addr: String,
    pub backends: Vec<String>,
    #[serde(default)]
    pub balance: Balance,
    #[serde(default = "super::default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_attempt")]
    pub max_attempt: usize,
    #[serde(default)]
    pub routes: Vec<RouteConfig>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    pub rate_limit: Option<RateLimitConfig>,
    pub tls: Option<TlsConfig>,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    #[serde(default = "super::default_interval_sec")]
    pub interval_health: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RouteConfig {
    pub prefix: String,
    #[serde(default)]
    pub strip_prefix: bool,
    pub host: Option<String>,
    pub backends: Vec<String>,
    #[serde(default)]
    pub balance: Balance,
    #[serde(default = "super::default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_attempt")]
    pub max_attempt: usize,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    pub rate_limit: Option<RateLimitConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TlsConfig {
    pub cert: String,
    pub key: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RateLimitConfig {
    pub requests_per_second: u32,
    pub burst: u32,
    #[serde(default = "default_interval_clean_up")]
    pub interval_clean_up: u64,
}

fn default_max_attempt() -> usize {
    2
}

fn default_max_connections() -> usize {
    1024
}

fn default_interval_clean_up() -> u64 {
    60
}

impl L7Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.backends.is_empty(),
            "config.l7.backends cannot be empty"
        );
        ensure!(self.timeout_ms > 0, "config.l7.timeout_ms must be > 0");
        ensure!(
            self.interval_health > 0,
            "config.l7.interval_health must be > 0"
        );
        ensure!(self.max_attempt > 0, "config.l7.max_attempt must be > 0");
        if let Some(rate_limit) = &self.rate_limit {
            rate_limit.validate("config.l7.rate_limit")?;
        }
        for route in &self.routes {
            route.validate()?;
        }
        Ok(())
    }
}

impl RateLimitConfig {
    pub fn validate(&self, name: &str) -> Result<()> {
        ensure!(
            self.requests_per_second > 0,
            "{name}.requests_per_second must be > 0"
        );
        ensure!(
            self.requests_per_second <= 1_000_000_000,
            "{name}.requests_per_second must be <= 1000000000"
        );
        ensure!(self.burst > 0, "{name}.burst must be > 0");
        Ok(())
    }
}

impl RouteConfig {
    pub fn validate(&self) -> Result<()> {
        let p = &self.prefix;
        ensure!(p.starts_with('/'), "route prefix must start with '/': {p}");
        ensure!(!self.backends.is_empty(), "route {p}: backends empty");
        ensure!(self.timeout_ms > 0, "route {p}: timeout_ms must be > 0");
        ensure!(self.max_attempt > 0, "route {p}: max_attempt must be > 0");
        if let Some(rate_limit) = &self.rate_limit {
            rate_limit.validate(&format!("route {p} rate_limit"))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_rate_limit_config() {
        for (rate, burst) in [(0, 1), (1_000_000_001, 1), (1, 0)] {
            let config: L7Config = toml::from_str(&format!(
                "listen_addr = '127.0.0.1:8080'\nbackends = ['127.0.0.1:3000']\n[rate_limit]\nrequests_per_second = {rate}\nburst = {burst}"
            ))
            .unwrap();
            assert!(config.validate().is_err());
        }
    }

    #[test]
    fn route_does_not_strip_prefix_by_default() {
        let route: RouteConfig =
            toml::from_str("prefix = '/api'\nbackends = ['127.0.0.1:3000']").unwrap();
        assert!(!route.strip_prefix);
        assert_eq!(route.balance, Balance::RoundRobin);
    }

    #[test]
    fn fallback_and_route_have_independent_balance() {
        let config: L7Config = toml::from_str(
            "listen_addr = '127.0.0.1:8080'\nbackends = ['127.0.0.1:3000']\n[[routes]]\nprefix = '/api'\nbackends = ['127.0.0.1:4000']\nbalance = 'least_conn'",
        )
        .unwrap();
        assert_eq!(config.balance, Balance::RoundRobin);
        assert_eq!(config.routes[0].balance, Balance::LeastConn);
    }

    #[test]
    fn route_rate_limit_is_optional_and_validated() {
        let config: L7Config = toml::from_str(
            "listen_addr = '127.0.0.1:8080'\nbackends = ['127.0.0.1:3000']\n[rate_limit]\nrequests_per_second = 10\nburst = 20\n[[routes]]\nprefix = '/api'\nbackends = ['127.0.0.1:4000']\nrate_limit = { requests_per_second = 5, burst = 10 }\n[[routes]]\nprefix = '/other'\nbackends = ['127.0.0.1:5000']",
        )
        .unwrap();
        assert_eq!(config.routes[0].rate_limit.as_ref().unwrap().burst, 10);
        assert!(config.routes[1].rate_limit.is_none());
        config.validate().unwrap();

        for (rate, burst) in [(0, 1), (1_000_000_001, 1), (1, 0)] {
            let config: L7Config = toml::from_str(&format!(
                "listen_addr = '127.0.0.1:8080'\nbackends = ['127.0.0.1:3000']\n[[routes]]\nprefix = '/api'\nbackends = ['127.0.0.1:4000']\nrate_limit = {{ requests_per_second = {rate}, burst = {burst} }}"
            ))
            .unwrap();
            assert!(config.validate().is_err());
        }
    }
}
