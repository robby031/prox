pub mod config_l4;
pub mod config_l7;

use anyhow::{Context, Result, ensure};
use config_l4::L4Config;
use config_l7::L7Config;
use serde::Deserialize;
use std::fs;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub config: ConfigSections,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ConfigSections {
    pub l4: Option<L4Config>,
    pub l7: Option<L7Config>,
    #[serde(default)]
    pub metrics: MetricsConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MetricsConfig {
    #[serde(default = "default_metrics_listen_addr")]
    pub listen_addr: String,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            listen_addr: default_metrics_listen_addr(),
        }
    }
}

fn default_metrics_listen_addr() -> String {
    "127.0.0.1:9100".to_string()
}

fn default_timeout_ms() -> u64 {
    2000
}

fn default_interval_sec() -> u64 {
    5
}

impl Config {
    pub fn load(path: &str) -> Result<Self> {
        let txt = fs::read_to_string(path)
            .with_context(|| format!("failed to read config file: {path}"))?;
        let config: Config = toml::from_str(&txt).context("invalid config.toml format")?;

        let ConfigSections { l4, l7, metrics } = &config.config;
        ensure!(
            l4.is_some() || l7.is_some(),
            "fill [config.l4] and/or [config.l7]"
        );

        if let Some(l4) = l4 {
            l4.validate()?;
        }

        if let Some(l7) = l7 {
            l7.validate()?;
        }

        metrics
            .listen_addr
            .parse::<std::net::SocketAddr>()
            .context("invalid config.metrics.listen_addr")?;

        Ok(config)
    }
}
