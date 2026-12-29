use serde::Deserialize;
use std::collections::HashMap;

#[derive(Debug, Clone, Deserialize)]
pub struct HeadersConfig {
    #[serde(default = "default_header_read_timeout_sec")]
    pub header_read_timeout_sec: u64,
    #[serde(flatten)]
    pub values: HashMap<String, String>,
}

pub fn default_header_read_timeout_sec() -> u64 {
    10
}

impl Default for HeadersConfig {
    fn default() -> Self {
        Self {
            header_read_timeout_sec: default_header_read_timeout_sec(),
            values: HashMap::new(),
        }
    }
}
