use crate::config::default::default_interval_clean_up;
use anyhow::{Result, ensure};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct RateLimitConfig {
    pub requests_per_second: u32,
    pub burst: u32,
    #[serde(default = "default_interval_clean_up")]
    pub interval_clean_up: u64,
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
