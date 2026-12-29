use crate::config::default::{
    default_graceful_shutdown_timeout_sec, default_interval_sec, default_timeout_ms,
};
use crate::config::validate_backend_weights;
use crate::lb::Balance;
use anyhow::{Result, ensure};
use serde::Deserialize;
use std::collections::HashMap;

#[derive(Debug, Clone, Deserialize)]
pub struct L4Config {
    pub listen_addr: String,
    pub backends: Vec<String>,
    #[serde(default)]
    pub backup_backends: Vec<String>,
    #[serde(default)]
    pub backend_weights: HashMap<String, u32>,
    #[serde(default)]
    pub balance: Balance,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_interval_sec")]
    pub interval_health: u64,
    #[serde(default = "default_graceful_shutdown_timeout_sec")]
    pub graceful_shutdown_timeout_sec: u64,
}

impl L4Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.backends.is_empty(),
            "config.l4.backends cannot be empty"
        );
        validate_backend_weights(&self.backends, &self.backup_backends, &self.backend_weights)?;
        ensure!(self.timeout_ms > 0, "config.l4.timeout_ms must be > 0");
        ensure!(
            self.graceful_shutdown_timeout_sec > 0,
            "config.l4.graceful_shutdown_timeout_sec must be > 0"
        );
        ensure!(
            self.interval_health > 0,
            "config.l4.interval_health must be > 0"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn balance_defaults_to_round_robin() {
        let config: L4Config =
            toml::from_str("listen_addr = '127.0.0.1:9000'\nbackends = ['127.0.0.1:3000']")
                .unwrap();
        assert_eq!(config.balance, Balance::RoundRobin);
        assert_eq!(config.graceful_shutdown_timeout_sec, 10);

        let config: L4Config = toml::from_str(
            "listen_addr = '127.0.0.1:9000'\nbackends = ['127.0.0.1:3000']\nbalance = 'least_conn'",
        )
        .unwrap();
        assert_eq!(config.balance, Balance::LeastConn);
    }

    #[test]
    fn validates_graceful_shutdown_timeout() {
        let config: L4Config = toml::from_str(
            "listen_addr = '127.0.0.1:9000'\nbackends = ['127.0.0.1:3000']\ngraceful_shutdown_timeout_sec = 0",
        )
        .unwrap();
        assert!(config.validate().is_err());
    }

    #[test]
    fn validates_backup_and_weight_config() {
        let config: L4Config = toml::from_str(
            "listen_addr = '127.0.0.1:9000'\nbackends = ['127.0.0.1:3000']\nbackup_backends = ['127.0.0.1:3001']\n[backend_weights]\n'127.0.0.1:3000' = 2",
        ).unwrap();
        config.validate().unwrap();
        assert_eq!(config.backend_weights["127.0.0.1:3000"], 2);
    }
}
