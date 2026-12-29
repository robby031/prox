use super::{L7Router, response, run};
use crate::config::l7::route::RouteConfig;
use crate::config::l7::tls::TlsConfig;
use crate::lb::Balance;
use crate::lb::round_robin::RoundRobin;
use crate::proxy::proxy_l7::RunContext;
use crate::proxy::proxy_l7::router::RouterContext;
use arc_swap::ArcSwap;
use http_body_util::{BodyExt, Empty, Full};
use hyper::Request;
use hyper::Response;
use hyper::body::Bytes;
use hyper::client::conn::http2;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls;
use tokio_util::sync::CancellationToken;

const WS_REQUEST: &[u8] = b"GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
const WS_HANDSHAKE: &[u8] = b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n";

type ProxyTask = JoinHandle<anyhow::Result<()>>;

async fn read_headers<S: AsyncRead + Unpin>(stream: &mut S) -> String {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte).await.unwrap();
        bytes.push(byte[0]);
    }
    String::from_utf8(bytes).unwrap()
}

async fn accept_websocket<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S) {
    stream.write_all(WS_HANDSHAKE).await.unwrap();
    let mut bytes = [0; 32];
    loop {
        let len = stream.read(&mut bytes).await.unwrap();
        if len == 0 {
            break;
        }
        stream.write_all(&bytes[..len]).await.unwrap();
    }
}

async fn unused_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

async fn connect_when_ready(addr: SocketAddr) -> TcpStream {
    timeout(Duration::from_secs(2), async {
        loop {
            match TcpStream::connect(addr).await {
                Ok(stream) => break stream,
                Err(_) => tokio::task::yield_now().await,
            }
        }
    })
    .await
    .unwrap()
}

fn router(
    pool: Arc<RoundRobin>,
    timeout_ms: u64,
    health_path: &str,
    backend_ca_cert: Option<&str>,
) -> Arc<ArcSwap<L7Router>> {
    let ctx = RouterContext {
        routes_cfg: vec![],
        fallback: pool,
        fallback_timeout_ms: timeout_ms,
        fallback_max_attempt: 1,
        fallback_headers: HashMap::new(),
        rate_limit_cfg: None,
        secret: None,
        interval_health: 3600,
        backend_ca_cert,
        health_path,
        circuit_breaker_cfg: None,
        error_page_paths: &HashMap::new(),
    };
    Arc::new(ArcSwap::from_pointee(L7Router::new(ctx).unwrap()))
}

async fn spawn_proxy(
    router: Arc<ArcSwap<L7Router>>,
    max_connections: usize,
    max_body_bytes: usize,
) -> (SocketAddr, CancellationToken, ProxyTask) {
    let addr = unused_addr().await;
    let shutdown = CancellationToken::new();
    let task = tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            let listen_addr = addr.to_string();
            let ctx = RunContext {
                listen_addr: &listen_addr,
                router,
                tls: None,
                shutdown,
                max_connections,
                header_read_timeout_sec: 10,
                max_body_bytes,
                graceful_shutdown_timeout_sec: 10,
            };
            run(ctx).await
        }
    });
    (addr, shutdown, task)
}

async fn send_request(addr: SocketAddr, request: &[u8]) -> String {
    let mut client = connect_when_ready(addr).await;
    client.write_all(request).await.unwrap();
    timeout(Duration::from_secs(2), read_headers(&mut client))
        .await
        .unwrap()
}

async fn stop_proxy(shutdown: CancellationToken, task: ProxyTask) {
    shutdown.cancel();
    timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn request_id_is_forwarded_to_backend() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend.local_addr().unwrap();
    let (ids, mut received) = tokio::sync::mpsc::unbounded_channel();
    let backend_task = tokio::spawn(async move {
        loop {
            let (stream, _) = backend.accept().await.unwrap();
            let ids = ids.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let ids = ids.clone();
                    async move {
                        if req.uri().path() == "/trace" {
                            ids.send(req.headers().get("x-request-id").unwrap().clone())
                                .unwrap();
                        }
                        Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())))
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });

    let pool = Arc::new(RoundRobin::new(
        "test",
        vec![backend_addr.to_string()],
        1000,
        Balance::RoundRobin,
    ));
    let (addr, shutdown, task) = spawn_proxy(router(pool, 1000, "/", None), 10, 1024).await;
    let provided = send_request(
        addr,
        b"GET /trace HTTP/1.1\r\nHost: localhost\r\nX-Request-Id: client-123\r\n\r\n",
    )
    .await;
    assert!(provided.starts_with("HTTP/1.1 200"));
    assert_eq!(
        timeout(Duration::from_secs(2), received.recv())
            .await
            .unwrap()
            .unwrap(),
        "client-123"
    );

    let generated = send_request(addr, b"GET /trace HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert!(generated.starts_with("HTTP/1.1 200"));
    let id = timeout(Duration::from_secs(2), received.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(uuid::Uuid::parse_str(id.to_str().unwrap()).is_ok());

    stop_proxy(shutdown, task).await;
    backend_task.abort();
}

#[tokio::test]
async fn route_ip_rules_reject_before_forwarding() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend.local_addr().unwrap();
    let admin_calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&admin_calls);
    let backend_task = tokio::spawn(async move {
        loop {
            let (stream, _) = backend.accept().await.unwrap();
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    if req.uri().path().starts_with("/admin") {
                        seen.fetch_add(1, Ordering::Relaxed);
                    }
                    async { Ok::<_, Infallible>(Response::new(Full::new(Bytes::new()))) }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });

    let route: RouteConfig = toml::from_str(&format!(
        "prefix = '/admin'\nbackends = ['{backend_addr}']\nallow_ips = ['192.0.2.0/24']\nresponse_headers = {{ x-admin = 'protected' }}"
    )).unwrap();
    route.validate().unwrap();
    let ctx = RouterContext {
        routes_cfg: vec![route],
        fallback: Arc::new(RoundRobin::new(
            "fallback",
            vec![backend_addr.to_string()],
            1000,
            Balance::RoundRobin,
        )),
        fallback_timeout_ms: 1000,
        fallback_max_attempt: 1,
        fallback_headers: HashMap::new(),
        rate_limit_cfg: None,
        secret: None,
        interval_health: 3600,
        backend_ca_cert: None,
        health_path: "/",
        circuit_breaker_cfg: None,
        error_page_paths: &HashMap::new(),
    };
    let router = Arc::new(ArcSwap::from_pointee(L7Router::new(ctx).unwrap()));
    let (addr, shutdown, task) = spawn_proxy(router, 10, 1024).await;

    let denied = send_request(
        addr,
        b"GET /admin/users HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 192.0.2.2\r\n\r\n",
    )
    .await
    .to_ascii_lowercase();
    assert!(denied.starts_with("http/1.1 403"), "{denied}");
    assert!(denied.contains("x-admin: protected\r\n"), "{denied}");
    assert_eq!(admin_calls.load(Ordering::Relaxed), 0);

    let public = send_request(addr, b"GET /public HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
    assert!(public.starts_with("HTTP/1.1 200"), "{public}");

    stop_proxy(shutdown, task).await;
    backend_task.abort();
}

#[tokio::test]
async fn route_response_headers_override_backend_and_cover_errors() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend.local_addr().unwrap();
    let backend_task = tokio::spawn(async move {
        loop {
            let (stream, _) = backend.accept().await.unwrap();
            tokio::spawn(async move {
                let service = service_fn(|req: Request<hyper::body::Incoming>| async move {
                    let status = if req.uri().path() == "/api/fail" {
                        hyper::StatusCode::INTERNAL_SERVER_ERROR
                    } else {
                        hyper::StatusCode::OK
                    };
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(status)
                            .header("x-policy", "backend")
                            .header(
                                "access-control-allow-origin",
                                "https://backend-one.example.com",
                            )
                            .header(
                                "access-control-allow-origin",
                                "https://backend-two.example.com",
                            )
                            .body(Full::new(Bytes::new()))
                            .unwrap(),
                    )
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });

    let route: RouteConfig = toml::from_str(&format!(
        "prefix = '/api'\nbackends = ['{backend_addr}']\nresponse_headers = {{ x-policy = 'route', strict-transport-security = 'max-age=31536000', access-control-allow-origin = 'https://app.example.com' }}\nrate_limit = {{ requests_per_sec = 1, burst = 2 }}"
    )).unwrap();
    route.validate().unwrap();
    let ctx = RouterContext {
        routes_cfg: vec![route],
        fallback: Arc::new(RoundRobin::new(
            "fallback",
            vec![backend_addr.to_string()],
            1000,
            Balance::RoundRobin,
        )),
        fallback_timeout_ms: 1000,
        fallback_max_attempt: 1,
        fallback_headers: HashMap::new(),
        rate_limit_cfg: None,
        secret: None,
        interval_health: 3600,
        backend_ca_cert: None,
        health_path: "/",
        circuit_breaker_cfg: None,
        error_page_paths: &HashMap::new(),
    };
    let router = Arc::new(ArcSwap::from_pointee(L7Router::new(ctx).unwrap()));
    let (addr, shutdown, task) = spawn_proxy(router, 10, 1024).await;

    for (path, status) in [
        ("/api/ok", "http/1.1 200"),
        ("/api/fail", "http/1.1 500"),
        ("/api/limited", "http/1.1 429"),
    ] {
        let response = send_request(
            addr,
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").as_bytes(),
        )
        .await
        .to_ascii_lowercase();
        assert!(response.starts_with(status), "{response}");
        assert!(response.contains("x-policy: route\r\n"), "{response}");
        assert!(
            response.contains("strict-transport-security: max-age=31536000\r\n"),
            "{response}"
        );
        assert!(
            response.contains("access-control-allow-origin: https://app.example.com\r\n"),
            "{response}"
        );
        assert_eq!(
            response.matches("access-control-allow-origin:").count(),
            1,
            "{response}"
        );
    }

    let response = send_request(addr, b"GET /other HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .to_ascii_lowercase();
    assert!(response.starts_with("http/1.1 200"), "{response}");
    assert!(response.contains("x-policy: backend\r\n"), "{response}");
    assert_eq!(
        response.matches("access-control-allow-origin:").count(),
        2,
        "{response}"
    );
    assert!(
        !response.contains("strict-transport-security"),
        "{response}"
    );

    stop_proxy(shutdown, task).await;
    backend_task.abort();
}

#[tokio::test]
async fn serves_http2_over_tls_and_keeps_http1_available() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend.local_addr().unwrap();
    let backend_task = tokio::spawn(async move {
        loop {
            let (stream, _) = backend.accept().await.unwrap();
            tokio::spawn(async move {
                let service = service_fn(|req: Request<hyper::body::Incoming>| async move {
                    let host = req
                        .headers()
                        .get("x-forwarded-host")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("-");
                    let proto = req
                        .headers()
                        .get("x-forwarded-proto")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("-");
                    let body = format!("{}|{host}|{proto}", req.uri());
                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(body))))
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    let pool = Arc::new(RoundRobin::new(
        "test",
        vec![backend_addr.to_string()],
        1000,
        Balance::RoundRobin,
    ));
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    std::fs::write(&cert_path, identity.cert.pem()).unwrap();
    std::fs::write(&key_path, identity.signing_key.serialize_pem()).unwrap();
    let tls = TlsConfig {
        cert: cert_path.to_str().unwrap().into(),
        key: key_path.to_str().unwrap().into(),
        sni: HashMap::new(),
        tls_handshake_timeout: 5,
    };
    let acceptor = super::tls::load_tls_acceptor(&tls).unwrap();
    let proxy_addr = unused_addr().await;
    let shutdown = CancellationToken::new();
    let proxy_task = tokio::spawn({
        let shutdown = shutdown.clone();
        let router = router(pool, 1000, "/", None);
        async move {
            let listen_addr = proxy_addr.to_string();
            run(RunContext {
                listen_addr: &listen_addr,
                router,
                tls: Some((acceptor, 5)),
                shutdown,
                max_connections: 10,
                header_read_timeout_sec: 10,
                max_body_bytes: 1024,
                graceful_shutdown_timeout_sec: 10,
            })
            .await
        }
    });

    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(
            identity.cert.der().to_vec(),
        ))
        .unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let mut http1_config = config.clone();
    http1_config.alpn_protocols = vec![b"http/1.1".to_vec()];
    let connector = TlsConnector::from(Arc::new(config));
    let stream = connect_when_ready(proxy_addr).await;
    let tls_stream = connector
        .connect("localhost".try_into().unwrap(), stream)
        .await
        .unwrap();
    assert_eq!(
        tls_stream.get_ref().1.alpn_protocol(),
        Some(b"h2".as_slice())
    );

    let (mut sender, connection) = http2::handshake(TokioExecutor::new(), TokioIo::new(tls_stream))
        .await
        .unwrap();
    let connection_task = tokio::spawn(connection);
    for path in ["/hello?x=1", "/again"] {
        let request = Request::builder()
            .uri(format!("https://localhost:{}{path}", proxy_addr.port()))
            .body(Full::new(Bytes::new()))
            .unwrap();
        let response = sender.send_request(request).await.unwrap();
        assert_eq!(response.status(), hyper::StatusCode::OK);
        assert_eq!(response.version(), hyper::Version::HTTP_2);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            body,
            format!("{path}|localhost:{}|https", proxy_addr.port())
        );
    }
    let request = Request::builder()
        .method("POST")
        .uri(format!("https://localhost:{}/too-large", proxy_addr.port()))
        .header(hyper::header::CONTENT_LENGTH, "1025")
        .body(Full::new(Bytes::from(vec![0; 1025])))
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(response.status(), hyper::StatusCode::PAYLOAD_TOO_LARGE);
    assert!(!response.headers().contains_key(hyper::header::CONNECTION));
    response.into_body().collect().await.unwrap();

    let request = Request::builder()
        .uri(format!(
            "https://localhost:{}/after-error",
            proxy_addr.port()
        ))
        .body(Full::new(Bytes::new()))
        .unwrap();
    assert_eq!(
        sender.send_request(request).await.unwrap().status(),
        hyper::StatusCode::OK
    );
    drop(sender);
    connection_task.abort();

    let connector = TlsConnector::from(Arc::new(http1_config));
    let mut http1_stream = connector
        .connect(
            "localhost".try_into().unwrap(),
            connect_when_ready(proxy_addr).await,
        )
        .await
        .unwrap();
    assert_eq!(
        http1_stream.get_ref().1.alpn_protocol(),
        Some(b"http/1.1".as_slice())
    );
    http1_stream
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    assert!(
        read_headers(&mut http1_stream)
            .await
            .starts_with("HTTP/1.1 200")
    );
    drop(http1_stream);
    stop_proxy(shutdown, proxy_task).await;
    backend_task.abort();
}

#[tokio::test]
async fn websocket_keeps_connection_slot_and_drains_on_shutdown() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend.local_addr().unwrap();
    let backend_task = tokio::spawn(async move {
        loop {
            let (mut stream, _) = backend.accept().await.unwrap();
            tokio::spawn(async move {
                let request = read_headers(&mut stream).await;
                if request.to_ascii_lowercase().contains("upgrade: websocket") {
                    accept_websocket(&mut stream).await;
                } else {
                    stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                        .await
                        .unwrap();
                }
            });
        }
    });
    let pool = Arc::new(RoundRobin::new(
        "test",
        vec![backend_addr.to_string()],
        1000,
        Balance::RoundRobin,
    ));
    let (proxy_addr, shutdown, proxy_task) =
        spawn_proxy(router(pool, 1000, "/", None), 1, 1024).await;

    let mut first = connect_when_ready(proxy_addr).await;
    first.write_all(WS_REQUEST).await.unwrap();
    assert!(read_headers(&mut first).await.starts_with("HTTP/1.1 101"));

    let mut second = TcpStream::connect(proxy_addr).await.unwrap();
    second.write_all(WS_REQUEST).await.unwrap();
    let mut byte = [0];
    assert!(
        timeout(Duration::from_millis(100), second.read(&mut byte))
            .await
            .is_err()
    );

    drop(first);
    let headers = timeout(Duration::from_secs(2), read_headers(&mut second))
        .await
        .unwrap();
    assert!(headers.starts_with("HTTP/1.1 101"));

    shutdown.cancel();
    let mut proxy_task = proxy_task;
    assert!(
        timeout(Duration::from_millis(100), &mut proxy_task)
            .await
            .is_err()
    );
    second.write_all(b"ping").await.unwrap();
    let mut echoed = [0; 4];
    second.read_exact(&mut echoed).await.unwrap();
    assert_eq!(&echoed, b"ping");
    drop(second);
    timeout(Duration::from_secs(2), proxy_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    backend_task.abort();
}

#[tokio::test]
async fn proxies_request_to_https_backend() {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let ca_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(ca_file.path(), identity.cert.pem()).unwrap();
    let cert = rustls::pki_types::CertificateDer::from(identity.cert.der().to_vec());
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key.into())
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));

    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend.local_addr().unwrap();
    let health_seen = Arc::new(AtomicBool::new(false));
    let backend_health_seen = Arc::clone(&health_seen);
    let backend_task = tokio::spawn(async move {
        loop {
            let (stream, _) = backend.accept().await.unwrap();
            let Ok(mut stream) = acceptor.accept(stream).await else {
                continue;
            };
            let request = read_headers(&mut stream).await;
            assert!(
                request
                    .to_ascii_lowercase()
                    .contains(&format!("host: localhost:{}", backend_addr.port()))
            );
            if request.starts_with("GET /secure?value=1 HTTP/1.1") {
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nsecure")
                    .await
                    .unwrap();
            } else if request.starts_with("GET / HTTP/1.1") {
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                    .await
                    .unwrap();
                backend_health_seen.store(true, Ordering::Relaxed);
            } else {
                assert!(request.starts_with("GET /ws HTTP/1.1"));
                stream.write_all(WS_HANDSHAKE).await.unwrap();
                let mut bytes = [0; 32];
                let len = stream.read(&mut bytes).await.unwrap();
                stream.write_all(&bytes[..len]).await.unwrap();
                break;
            }
        }
    });

    let untrusted = response::build_client(None).unwrap();
    let request = Request::builder()
        .uri(format!("https://localhost:{}/", backend_addr.port()))
        .body(
            Empty::<Bytes>::new()
                .map_err(|never| match never {})
                .boxed(),
        )
        .unwrap();
    assert!(untrusted.request(request).await.is_err());

    let pool = Arc::new(RoundRobin::new(
        "test",
        vec![format!("https://localhost:{}", backend_addr.port())],
        1000,
        Balance::RoundRobin,
    ));
    let ca_path = ca_file.path().to_str().unwrap();
    let (proxy_addr, shutdown, proxy_task) =
        spawn_proxy(router(pool, 1000, "/", Some(ca_path)), 1, 1024).await;
    timeout(Duration::from_secs(2), async {
        while !health_seen.load(Ordering::Relaxed) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let mut client = connect_when_ready(proxy_addr).await;
    client
        .write_all(b"GET /secure?value=1 HTTP/1.1\r\nHost: client.local\r\n\r\n")
        .await
        .unwrap();
    assert!(read_headers(&mut client).await.starts_with("HTTP/1.1 200"));
    let mut body = [0; 6];
    client.read_exact(&mut body).await.unwrap();
    assert_eq!(&body, b"secure");
    drop(client);

    let mut websocket = TcpStream::connect(proxy_addr).await.unwrap();
    websocket.write_all(WS_REQUEST).await.unwrap();
    let websocket_headers = read_headers(&mut websocket).await;
    assert!(
        websocket_headers.starts_with("HTTP/1.1 101"),
        "{websocket_headers}"
    );
    websocket.write_all(b"ping").await.unwrap();
    let mut echoed = [0; 4];
    websocket.read_exact(&mut echoed).await.unwrap();
    assert_eq!(&echoed, b"ping");
    drop(websocket);

    backend_task.await.unwrap();
    stop_proxy(shutdown, proxy_task).await;
}

#[tokio::test]
async fn rejects_oversized_request_bodies() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend.local_addr().unwrap();
    let backend_task = tokio::spawn(async move {
        loop {
            let (stream, _) = backend.accept().await.unwrap();
            tokio::spawn(async move {
                let service = service_fn(|req: Request<hyper::body::Incoming>| async move {
                    let status = if req.into_body().collect().await.is_ok() {
                        hyper::StatusCode::OK
                    } else {
                        hyper::StatusCode::BAD_REQUEST
                    };
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(status)
                            .body(http_body_util::Full::new(Bytes::new()))
                            .unwrap(),
                    )
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    let pool = Arc::new(RoundRobin::new(
        "test",
        vec![backend_addr.to_string()],
        1000,
        Balance::RoundRobin,
    ));
    let (proxy_addr, shutdown, proxy_task) = spawn_proxy(router(pool, 1000, "/", None), 3, 5).await;

    for (request, status) in [
        (
            b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\nhello".as_slice(),
            "HTTP/1.1 200",
        ),
        (
            b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 6\r\n\r\n123456".as_slice(),
            "HTTP/1.1 413",
        ),
        (
            b"POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n6\r\n123456\r\n0\r\n\r\n".as_slice(),
            "HTTP/1.1 413",
        ),
    ] {
        let headers = send_request(proxy_addr, request).await;
        assert!(headers.starts_with(status));
        if status == "HTTP/1.1 413" {
            assert!(headers.to_ascii_lowercase().contains("connection: close"));
        }
    }

    stop_proxy(shutdown, proxy_task).await;
    backend_task.abort();
}

#[tokio::test]
async fn circuit_breaker_counts_backend_errors_and_timeouts() {
    let backend = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backend_addr = backend.local_addr().unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let backend_requests = Arc::clone(&requests);
    let backend_task = tokio::spawn(async move {
        loop {
            let (stream, _) = backend.accept().await.unwrap();
            let requests = Arc::clone(&backend_requests);
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let requests = Arc::clone(&requests);
                    async move {
                        let status = if req.uri().path() == "/health" {
                            hyper::StatusCode::OK
                        } else {
                            match requests.fetch_add(1, Ordering::Relaxed) {
                                0 | 3 => hyper::StatusCode::INTERNAL_SERVER_ERROR,
                                1 => {
                                    tokio::time::sleep(Duration::from_millis(300)).await;
                                    hyper::StatusCode::OK
                                }
                                _ => hyper::StatusCode::OK,
                            }
                        };
                        Ok::<_, Infallible>(
                            Response::builder()
                                .status(status)
                                .body(http_body_util::Full::new(Bytes::new()))
                                .unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    let pool = Arc::new(RoundRobin::new_with_circuit(
        "test",
        vec![backend_addr.to_string()],
        100,
        Balance::RoundRobin,
        Some((2, Duration::from_millis(200))),
    ));
    let (proxy_addr, shutdown, proxy_task) =
        spawn_proxy(router(pool, 100, "/health", None), 10, 1024).await;

    for status in [500, 504, 503] {
        let headers = send_request(
            proxy_addr,
            b"GET /work HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            headers.starts_with(&format!("HTTP/1.1 {status}")),
            "{headers}"
        );
    }
    assert_eq!(requests.load(Ordering::Relaxed), 2);

    tokio::time::sleep(Duration::from_millis(250)).await;
    for status in [200, 500, 200] {
        let headers = send_request(
            proxy_addr,
            b"GET /work HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            headers.starts_with(&format!("HTTP/1.1 {status}")),
            "{headers}"
        );
    }
    assert_eq!(requests.load(Ordering::Relaxed), 5);

    stop_proxy(shutdown, proxy_task).await;
    backend_task.abort();
}
