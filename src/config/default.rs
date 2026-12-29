pub fn default_max_connections() -> usize {
    1024
}

pub fn default_max_body_bytes() -> usize {
    10 * 1024 * 1024
}

pub fn default_graceful_shutdown_timeout_sec() -> u64 {
    10
}

pub fn default_handshake_timeout() -> u64 {
    5
}

pub fn default_header_read_timeout_sec() -> u64 {
    10
}

pub fn default_interval_clean_up() -> u64 {
    60
}

pub fn default_metrics_listen_addr() -> String {
    "127.0.0.1:9100".to_string()
}

pub fn default_timeout_ms() -> u64 {
    2000
}

pub fn default_interval_sec() -> u64 {
    5
}

pub fn default_health_path() -> String {
    "/".to_string()
}

pub fn default_max_attempt() -> usize {
    2
}
