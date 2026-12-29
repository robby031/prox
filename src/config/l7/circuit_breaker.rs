use anyhow::{Result, ensure};
use serde::Deserialize;
use std::time::Duration;

#[derive(Debug, Clone, Deserialize)]
pub struct CircuitBreakerConfig {
    pub failure_threshold: u32,
    pub cooldown_sec: u64,
}

impl CircuitBreakerConfig {
    pub fn settings(&self) -> (u32, Duration) {
        (
            self.failure_threshold,
            Duration::from_secs(self.cooldown_sec),
        )
    }

    pub fn validate(&self, name: &str) -> Result<()> {
        ensure!(
            self.failure_threshold > 0,
            "{name}.failure_threshold must be > 0"
        );
        ensure!(self.cooldown_sec > 0, "{name}.cooldown_sec must be > 0");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_breaker_limits() {
        let config: CircuitBreakerConfig =
            toml::from_str("failure_threshold = 3\ncooldown_sec = 30").unwrap();
        assert!(config.validate("circuit_breaker").is_ok());

        let config: CircuitBreakerConfig =
            toml::from_str("failure_threshold = 0\ncooldown_sec = 30").unwrap();
        assert!(config.validate("circuit_breaker").is_err());

        let config: CircuitBreakerConfig =
            toml::from_str("failure_threshold = 3\ncooldown_sec = 0").unwrap();
        assert!(config.validate("circuit_breaker").is_err());
    }
}
