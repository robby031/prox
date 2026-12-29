use crate::proxy::proxy_l7::sign::sign;
use hyper::header::HeaderName;
use hyper::http::request::Parts;
use hyper::{HeaderMap, header::HeaderValue};
use std::time::{SystemTime, UNIX_EPOCH};

const X_FORWARDED_FOR: HeaderName = HeaderName::from_static("x-forwarded-for");
const X_FORWARDED_HOST: HeaderName = HeaderName::from_static("x-forwarded-host");
const X_FORWARDED_PREFIX: HeaderName = HeaderName::from_static("x-forwarded-prefix");
const X_FORWARDED_PROTO: HeaderName = HeaderName::from_static("x-forwarded-proto");
const X_REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");
const X_PROXY_TIMESTAMP: HeaderName = HeaderName::from_static("x-proxy-timestamp");
const X_PROXY_SIGNATURE: HeaderName = HeaderName::from_static("x-proxy-signature");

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

pub struct HeaderContext<'a> {
    pub addr: &'a str,
    pub client_ip: std::net::IpAddr,
    pub proto: &'static str,
    pub path_query: &'a str,
    pub stripped_prefix: Option<&'a str>,
    pub secret: Option<&'a str>,
    pub request_id: &'a HeaderValue,
}

pub fn resolve_request_id(headers: &HeaderMap) -> HeaderValue {
    headers
        .get(X_REQUEST_ID)
        .filter(|value| {
            value
                .to_str()
                .is_ok_and(|id| !id.trim().is_empty() && id.len() <= 128)
        })
        .cloned()
        .unwrap_or_else(|| HeaderValue::from_str(&uuid::Uuid::new_v4().to_string()).unwrap())
}

pub fn build_headers(parts: &Parts, extra: &HeaderMap, ctx: &HeaderContext<'_>) -> HeaderMap {
    let mut headers = parts.headers.clone();
    let original_host = parts.headers.get(hyper::header::HOST).cloned();
    strip_hop_by_hop(&mut headers);

    for (name, value) in extra {
        headers.insert(name.clone(), value.clone());
    }
    if let Ok(host) = HeaderValue::from_str(ctx.addr) {
        headers.insert(hyper::header::HOST, host);
    }
    headers.remove(X_FORWARDED_HOST);
    if let Some(host) = original_host {
        headers.insert(X_FORWARDED_HOST, host);
    }
    headers.remove(X_FORWARDED_PREFIX);
    if let Some(prefix) = ctx
        .stripped_prefix
        .and_then(|prefix| HeaderValue::from_str(prefix).ok())
    {
        headers.insert(X_FORWARDED_PREFIX, prefix);
    }
    if let Ok(ip) = HeaderValue::from_str(&ctx.client_ip.to_string()) {
        headers.append(X_FORWARDED_FOR, ip);
    }
    headers.insert(X_FORWARDED_PROTO, HeaderValue::from_static(ctx.proto));
    headers.insert(X_REQUEST_ID, ctx.request_id.clone());

    // Buang kiriman client agar tidak bisa dipalsukan.
    headers.remove(X_PROXY_TIMESTAMP);
    headers.remove(X_PROXY_SIGNATURE);

    if let Some(secret) = ctx.secret {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let sig = sign(secret.as_bytes(), ts, parts.method.as_str(), ctx.path_query);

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
    fn forwarded_headers_and_signature_follow_backend_path() {
        let request = hyper::Request::builder()
            .uri("/api/users?page=2")
            .header(hyper::header::HOST, "API.Localhost:8080")
            .header(X_FORWARDED_HOST, "spoofed.localhost")
            .header(X_FORWARDED_PREFIX, "/spoofed")
            .header(X_FORWARDED_PROTO, "https")
            .header(X_REQUEST_ID, "client-123")
            .body(())
            .unwrap();
        let (parts, _) = request.into_parts();
        let request_id = resolve_request_id(&parts.headers);

        let ctx = HeaderContext {
            addr: "127.0.0.1:3000",
            client_ip: "127.0.0.1".parse().unwrap(),
            proto: "http",
            path_query: "/users?page=2",
            stripped_prefix: Some("/api"),
            secret: Some("secret"),
            request_id: &request_id,
        };

        let mut extra = HeaderMap::new();
        extra.insert(X_FORWARDED_PROTO, HeaderValue::from_static("https"));
        extra.insert(
            X_REQUEST_ID,
            HeaderValue::from_static("configured-override"),
        );
        let headers = build_headers(&parts, &extra, &ctx);
        let timestamp: u64 = headers
            .get(X_PROXY_TIMESTAMP)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let signature = headers.get(X_PROXY_SIGNATURE).unwrap().to_str().unwrap();

        assert_eq!(headers.get(hyper::header::HOST).unwrap(), "127.0.0.1:3000");
        assert_eq!(headers.get(X_FORWARDED_HOST).unwrap(), "API.Localhost:8080");
        assert_eq!(headers.get(X_FORWARDED_PREFIX).unwrap(), "/api");
        assert_eq!(headers.get(X_FORWARDED_PROTO).unwrap(), "http");
        assert_eq!(headers.get(X_REQUEST_ID).unwrap(), "client-123");
        assert_eq!(
            signature,
            sign(b"secret", timestamp, "GET", "/users?page=2")
        );
        assert_ne!(
            signature,
            sign(b"secret", timestamp, "GET", "/api/users?page=2")
        );

        let a = sign(b"s", 1, "GET", "/a");
        assert_eq!(a, sign(b"s", 1, "GET", "/a"));
        assert_ne!(a, sign(b"s", 1, "GET", "/b"));
        assert_ne!(a, sign(b"lain", 1, "GET", "/a"));

        let ctx = HeaderContext {
            addr: "127.0.0.1:3000",
            client_ip: "127.0.0.1".parse().unwrap(),
            proto: "http",
            path_query: "/users?page=2",
            stripped_prefix: None,
            secret: None,
            request_id: &request_id,
        };

        let unstripped = build_headers(&parts, &HeaderMap::new(), &ctx);
        assert!(!unstripped.contains_key(X_FORWARDED_PREFIX));
    }

    #[test]
    fn request_id_is_generated_when_missing_or_empty() {
        let mut headers = HeaderMap::new();
        let first = resolve_request_id(&headers);
        let second = resolve_request_id(&headers);
        assert!(uuid::Uuid::parse_str(first.to_str().unwrap()).is_ok());
        assert_ne!(first, second);

        headers.insert(X_REQUEST_ID, HeaderValue::from_static(" "));
        assert!(uuid::Uuid::parse_str(resolve_request_id(&headers).to_str().unwrap()).is_ok());

        headers.insert(X_REQUEST_ID, HeaderValue::from_static("client-123"));
        assert_eq!(resolve_request_id(&headers), "client-123");
    }
}
