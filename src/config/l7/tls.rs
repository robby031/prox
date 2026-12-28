use crate::config::default::default_handshake_timeout;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct TlsConfig {
    pub cert: String,
    pub key: String,
    #[serde(default = "default_handshake_timeout")]
    pub tls_handshake_timeout: u64,
}
