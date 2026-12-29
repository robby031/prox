use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct MetricsConfig {
    #[serde(default = "default_metrics_listen_addr")]
    pub listen_addr: String,
}

pub fn default_metrics_listen_addr() -> String {
    "127.0.0.1:9100".to_string()
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            listen_addr: default_metrics_listen_addr(),
        }
    }
}
