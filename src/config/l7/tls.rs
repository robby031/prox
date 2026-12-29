use crate::config::default::default_handshake_timeout;
use serde::Deserialize;
use std::collections::HashMap;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct TlsConfig {
    pub cert: String,
    pub key: String,
    #[serde(default)]
    pub sni: HashMap<String, TlsCertificateConfig>,
    #[serde(default = "default_handshake_timeout")]
    pub tls_handshake_timeout: u64,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct TlsCertificateConfig {
    pub cert: String,
    pub key: String,
}

#[cfg(test)]
mod tests {
    use super::TlsConfig;

    #[test]
    fn parses_sni_certificates() {
        let tls: TlsConfig = toml::from_str(
            "cert = 'default.pem'\nkey = 'default-key.pem'\n[sni]\n'api.example.com' = { cert = 'api.pem', key = 'api-key.pem' }",
        )
        .unwrap();

        assert_eq!(tls.sni["api.example.com"].cert, "api.pem");
        assert_eq!(tls.sni["api.example.com"].key, "api-key.pem");
    }
}
