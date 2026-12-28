mod headers;
pub mod rate_limit;
pub mod route;
mod tls;

use crate::config::default::{
    default_interval_sec, default_max_attempt, default_max_connections, default_timeout_ms,
};
use crate::config::l7::headers::HeadersConfig;
use crate::config::l7::rate_limit::RateLimitConfig;
use crate::config::l7::route::RouteConfig;
use crate::config::l7::tls::TlsConfig;
use crate::lb::Balance;
use anyhow::{Result, ensure};
use serde::Deserialize;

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
    pub headers: HeadersConfig,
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
        ensure!(
            self.headers.header_read_timeout_sec > 0,
            "config.l7.headers.header_read_timeout_sec must be > 0"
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
