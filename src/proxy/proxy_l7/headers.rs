use crate::proxy::proxy_l7::sign::sign;
use hyper::header::HeaderName;
use hyper::http::request::Parts;
use hyper::{HeaderMap, header::HeaderValue};
use std::time::{SystemTime, UNIX_EPOCH};

const X_FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");
const X_FORWARDED_HOST: HeaderName = HeaderName::from_static("x-forwarded-host");
const X_FORWARDED_PREFIX: HeaderName = HeaderName::from_static("x-forwarded-prefix");
const X_FORWARDED_PROTO: HeaderName = HeaderName::from_static("x-forwarded-proto");
const X_PROXY_TIMESTAMP: HeaderName = HeaderName::from_static("x-proxy-timestamp");
const X_PROXY_SIGNATURE: HeaderName = HeaderName::from_static("x-proxy-signature");
pub const X_PROXY: HeaderName = HeaderName::from_static("x-proxy");

pub fn strip_hop_by_hop(headers: &mut HeaderMap) {
    let listed: Vec<HeaderName> = headers
        .get_all(hyper::header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|name| name.trim().parse().ok())
        .collect();

    for name in listed {
        headers.remove(name);
    }

    for name in [
        "connection",
        "keep-alive",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

pub fn build_headers(
    parts: &Parts,
    extra: &HeaderMap,
    addr: &str,
    client_ip: std::net::IpAddr,
    proto: &'static str,
    path_query: &str,
    stripped_prefix: Option<&str>,
    secret: Option<&str>,
) -> HeaderMap {
    let mut headers = parts.headers.clone();
    let original_host = parts.headers.get(hyper::header::HOST).cloned();
    strip_hop_by_hop(&mut headers);

    for (name, value) in extra {
        headers.insert(name.clone(), value.clone());
    }
    if let Ok(host) = HeaderValue::from_str(addr) {
        headers.insert(hyper::header::HOST, host);
    }
    headers.remove(X_FORWARDED_HOST);
    if let Some(host) = original_host {
        headers.insert(X_FORWARDED_HOST, host);
    }
    headers.remove(X_FORWARDED_PREFIX);
    if let Some(prefix) = stripped_prefix.and_then(|prefix| HeaderValue::from_str(prefix).ok()) {
        headers.insert(X_FORWARDED_PREFIX, prefix);
    }
    if let Ok(ip) = HeaderValue::from_str(&client_ip.to_string()) {
        headers.append(X_FORWARDED_FOR, ip);
    }
    headers.insert(X_FORWARDED_PROTO, HeaderValue::from_static(proto));

    // Buang kiriman client agar tidak bisa dipalsukan.
    headers.remove(X_PROXY_TIMESTAMP);
    headers.remove(X_PROXY_SIGNATURE);

    if let Some(secret) = secret {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let sig = sign(secret.as_bytes(), ts, parts.method.as_str(), path_query);

        headers.insert(X_PROXY_TIMESTAMP, HeaderValue::from(ts));
        if let Ok(value) = HeaderValue::from_str(&sig) {
            headers.insert(X_PROXY_SIGNATURE, value);
        }
    }

    headers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hop_by_hop_removed() {
        let mut h = HeaderMap::new();
        h.insert("connection", HeaderValue::from_static("x-rahasia"));
        h.insert("x-rahasia", HeaderValue::from_static("123"));
        h.insert("x-biasa", HeaderValue::from_static("ok"));

        strip_hop_by_hop(&mut h);

        assert!(!h.contains_key("connection"));
        assert!(!h.contains_key("x-rahasia"));
        assert!(h.contains_key("x-biasa"));
    }

    #[test]
    fn signature_changes_when_input_changes() {
        let a = sign(b"s", 1, "GET", "/a");
        assert_eq!(a, sign(b"s", 1, "GET", "/a"));
        assert_ne!(a, sign(b"s", 1, "GET", "/b"));
        assert_ne!(a, sign(b"lain", 1, "GET", "/a"));
    }

    #[test]
    fn forwarded_host_uses_original_host() {
        let request = hyper::Request::builder()
            .uri("/")
            .header(hyper::header::HOST, "API.Localhost:8080")
            .header(X_FORWARDED_HOST, "spoofed.localhost")
            .body(())
            .unwrap();
        let (parts, _) = request.into_parts();
        let headers = build_headers(
            &parts,
            &HeaderMap::new(),
            "127.0.0.1:3000",
            "127.0.0.1".parse().unwrap(),
            "http",
            "/",
            None,
            None,
        );

        assert_eq!(headers.get(hyper::header::HOST).unwrap(), "127.0.0.1:3000");
        assert_eq!(headers.get(X_FORWARDED_HOST).unwrap(), "API.Localhost:8080");
    }

    #[test]
    fn forwarded_prefix_and_signature_use_backend_path() {
        let request = hyper::Request::builder()
            .uri("/api/users?page=2")
            .header(X_FORWARDED_PREFIX, "/spoofed")
            .body(())
            .unwrap();
        let (parts, _) = request.into_parts();
        let headers = build_headers(
            &parts,
            &HeaderMap::new(),
            "127.0.0.1:3000",
            "127.0.0.1".parse().unwrap(),
            "http",
            "/users?page=2",
            Some("/api"),
            Some("secret"),
        );
        let timestamp: u64 = headers
            .get(X_PROXY_TIMESTAMP)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let signature = headers.get(X_PROXY_SIGNATURE).unwrap().to_str().unwrap();

        assert_eq!(headers.get(X_FORWARDED_PREFIX).unwrap(), "/api");
        assert_eq!(
            signature,
            sign(b"secret", timestamp, "GET", "/users?page=2")
        );
        assert_ne!(
            signature,
            sign(b"secret", timestamp, "GET", "/api/users?page=2")
        );

        let unstripped = build_headers(
            &parts,
            &HeaderMap::new(),
            "127.0.0.1:3000",
            "127.0.0.1".parse().unwrap(),
            "http",
            "/api/users?page=2",
            None,
            None,
        );
        assert!(!unstripped.contains_key(X_FORWARDED_PREFIX));
    }
}
