use anyhow::{Result, ensure};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct L4Config {
    pub listen_addr: String,
    pub backends: Vec<String>,
    #[serde(default = "super::default_timeout_ms")]
    pub timeout_ms: u64,
}

impl L4Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.backends.is_empty(),
            "config.l4.backends cannot be empty"
        );
        ensure!(self.timeout_ms > 0, "config.l4.timeout_ms must be > 0");
        Ok(())
    }
}
