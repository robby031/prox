pub mod rate_limit;
pub mod route;
mod tls;

use crate::config::default::{
    default_interval_sec, default_max_attempt, default_max_connections, default_timeout_ms,
};
use crate::config::l7::rate_limit::RateLimitConfig;
use crate::config::l7::route::RouteConfig;
use crate::config::l7::tls::TlsConfig;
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
    #[serde(default = "default_timeout_ms")]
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
    #[serde(default = "default_interval_sec")]
    pub interval_health: u64,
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

    #[test]
    fn tls_handshake_timeout_is_configured_under_tls() {
        let config: L7Config = toml::from_str(
            "listen_addr = '127.0.0.1:8080'\nbackends = ['127.0.0.1:3000']\n[tls]\ncert = 'cert.pem'\nkey = 'key.pem'",
        )
        .unwrap();
        assert_eq!(config.tls.unwrap().tls_handshake_timeout, 5);

        let config: L7Config = toml::from_str(
            "listen_addr = '127.0.0.1:8080'\nbackends = ['127.0.0.1:3000']\n[tls]\ncert = 'cert.pem'\nkey = 'key.pem'\ntls_handshake_timeout = 10",
        )
        .unwrap();
        assert_eq!(config.tls.unwrap().tls_handshake_timeout, 10);
    }
}
