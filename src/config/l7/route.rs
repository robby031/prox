use crate::config::default::{default_max_attempt, default_timeout_ms};
use crate::config::l7::circuit_breaker::CircuitBreakerConfig;
use crate::config::l7::rate_limit::RateLimitConfig;
use crate::config::l7::{validate_backend, validate_health_path};
use crate::config::validate_backend_weights;
use crate::lb::Balance;
use anyhow::{Context, Result, ensure};
use ipnet::IpNet;
use serde::Deserialize;
use std::collections::HashMap;
use std::net::IpAddr;

#[derive(Debug, Clone, Deserialize)]
pub struct RouteConfig {
    pub prefix: String,
    #[serde(default)]
    pub strip_prefix: bool,
    pub host: Option<String>,
    pub backends: Vec<String>,
    #[serde(default)]
    pub backup_backends: Vec<String>,
    #[serde(default)]
    pub backend_weights: HashMap<String, u32>,
    #[serde(default)]
    pub balance: Balance,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_max_attempt")]
    pub max_attempt: usize,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub response_headers: HashMap<String, String>,
    #[serde(default)]
    pub allow_ips: Vec<String>,
    #[serde(default)]
    pub deny_ips: Vec<String>,
    pub rate_limit: Option<RateLimitConfig>,
    pub circuit_breaker: Option<CircuitBreakerConfig>,
    pub health_path: Option<String>,
}

impl RouteConfig {
    pub fn validate(&self) -> Result<()> {
        let p = &self.prefix;
        ensure!(p.starts_with('/'), "route prefix must start with '/': {p}");
        ensure!(!self.backends.is_empty(), "route {p}: backends empty");
        validate_backend_weights(&self.backends, &self.backup_backends, &self.backend_weights)?;
        for backend in self.backends.iter().chain(&self.backup_backends) {
            validate_backend(backend)?;
        }
        if let Some(path) = &self.health_path {
            validate_health_path(path)?;
        }
        for ip in &self.allow_ips {
            parse_ip_net(ip)
                .with_context(|| format!("route {p}: invalid allow_ips entry: {ip}"))?;
        }
        for ip in &self.deny_ips {
            parse_ip_net(ip).with_context(|| format!("route {p}: invalid deny_ips entry: {ip}"))?;
        }
        ensure!(self.timeout_ms > 0, "route {p}: timeout_ms must be > 0");
        ensure!(self.max_attempt > 0, "route {p}: max_attempt must be > 0");
        if let Some(rate_limit) = &self.rate_limit {
            rate_limit.validate(&format!("route {p} rate_limit"))?;
        }
        if let Some(circuit_breaker) = &self.circuit_breaker {
            circuit_breaker.validate(&format!("route {p} circuit_breaker"))?;
        }
        Ok(())
    }
}

pub(crate) fn parse_ip_net(value: &str) -> Result<IpNet> {
    if let Ok(ip) = value.parse::<IpAddr>() {
        Ok(IpNet::from(ip))
    } else {
        Ok(value.parse::<IpNet>()?)
    }
}

#[cfg(test)]
mod tests {
    use super::RouteConfig;

    #[test]
    fn validates_allow_and_deny_ips() {
        let base = "prefix = '/admin'\nbackends = ['127.0.0.1:3000']";
        let route: RouteConfig = toml::from_str(&format!(
            "{base}\nallow_ips = ['127.0.0.1', '2001:db8::/32']\ndeny_ips = ['192.0.2.0/24']"
        ))
        .unwrap();
        route.validate().unwrap();

        for field in ["allow_ips", "deny_ips"] {
            let route: RouteConfig =
                toml::from_str(&format!("{base}\n{field} = ['192.0.2.0/33']")).unwrap();
            assert!(route.validate().is_err());
        }
    }
}
