use anyhow::{Result, ensure};
use serde::Deserialize;
use std::collections::HashMap;

#[derive(Debug, Clone, Deserialize)]
pub struct L7Config {
    pub listen_addr: String,
    pub backends: Vec<String>,
    #[serde(default = "super::default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_attempt")]
    pub max_attempt: usize,
    #[serde(default)]
    pub routes: Vec<RouteConfig>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    pub tls: Option<TlsConfig>,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RouteConfig {
    pub prefix: String,
    pub host: Option<String>,
    pub backends: Vec<String>,
    #[serde(default = "super::default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_attempt")]
    pub max_attempt: usize,
    #[serde(default)]
    pub headers: HashMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TlsConfig {
    pub cert: String,
    pub key: String,
}

fn default_max_attempt() -> usize {
    2
}

fn default_max_connections() -> usize {
    1024
}

impl L7Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.backends.is_empty(),
            "config.l7.backends cannot be empty"
        );
        ensure!(self.timeout_ms > 0, "config.l7.timeout_ms must be > 0");
        ensure!(self.max_attempt > 0, "config.l7.max_attempt must be > 0");

        for route in &self.routes {
            let p = &route.prefix;
            ensure!(p.starts_with('/'), "route prefix must start with '/': {p}");
            ensure!(!route.backends.is_empty(), "route {p}: backends empty");
            ensure!(route.timeout_ms > 0, "route {p}: timeout_ms must be > 0");
            ensure!(route.max_attempt > 0, "route {p}: max_attempt must be > 0");
        }
        Ok(())
    }
}
