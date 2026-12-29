pub mod l4;
pub mod l7;
pub mod metrics;

use crate::config::metrics::MetricsConfig;
use anyhow::{Context, Result, ensure};
use l4::L4Config;
use l7::L7Config;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;

pub fn default_graceful_shutdown_timeout_sec() -> u64 {
    10
}

pub fn default_timeout_ms() -> u64 {
    2000
}

pub fn default_interval_sec() -> u64 {
    5
}

pub fn validate_backend_weights(
    backends: &[String],
    backups: &[String],
    weights: &HashMap<String, u32>,
) -> Result<()> {
    let mut addresses = HashSet::new();
    for address in backends.iter().chain(backups) {
        ensure!(addresses.insert(address), "duplicate backend: {address}");
    }
    for (address, weight) in weights {
        ensure!(
            addresses.contains(address),
            "weight refers to unknown backend: {address}"
        );
        ensure!(*weight > 0, "backend weight must be > 0: {address}");
    }
    Ok(())
}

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

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let txt = fs::read_to_string(path)
            .with_context(|| format!("failed to read config file: {}", path.display()))?;
        let config: Config = toml::from_str(&txt).context("invalid config format")?;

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
