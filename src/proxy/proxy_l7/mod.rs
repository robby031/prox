mod handler;
mod headers;
mod health;
mod rate_limit;
mod response;
mod router;
mod sign;
pub mod tls;
pub use router::L7Router;

use crate::proxy::proxy_l7::handler::access_log;
use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(100);

pub async fn run(
    listen_addr: &str,
    router: Arc<ArcSwap<L7Router>>,
    tls: Option<(TlsAcceptor, u64)>,
    shutdown: CancellationToken,
    max_connections: usize,
    header_read_timeout_sec: u64,
    max_body_bytes: usize,
    graceful_shutdown_timeout_sec: u64,
) -> Result<()> {
    let listener = TcpListener::bind(listen_addr).await?;
    tracing::info!("L7 proxy listening on {listen_addr}");
    let tracker = TaskTracker::new();
    let limit = Arc::new(Semaphore::new(max_connections));

    loop {
        let (accepted, permit) = tokio::select! {
            _ = shutdown.cancelled() => break,
            res = async {
                let permit = Arc::clone(&limit)
                    .acquire_owned()
                    .await
                    .expect("semaphore is never closed");
                (listener.accept().await, permit)
            } => res,
        };

        let (stream, peer) = match accepted {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!("failed accept: {e}");
                tokio::time::sleep(ACCEPT_RETRY_DELAY).await;
                continue;
            }
        };

        let router = Arc::clone(&router);
        let shutdown = shutdown.clone();
        let tracker = tracker.clone();
        let tls = tls.clone();
        let read_timeout = header_read_timeout_sec;

        tracker.clone().spawn(async move {
            let permit = Arc::new(permit);
            match tls {
                Some((acceptor, tls_handshake_timeout)) => {
                    match timeout(
                        Duration::from_secs(tls_handshake_timeout),
                        acceptor.accept(stream),
                    )
                    .await
                    {
                        Ok(Ok(s)) => {
                            serve_conn(
                                s,
                                router,
                                peer.ip(),
                                "https",
                                shutdown,
                                read_timeout,
                                max_body_bytes,
                                permit,
                                tracker,
                            )
                            .await
                        }
                        Ok(Err(e)) => tracing::warn!("TLS handshake failed: {e}"),
                        Err(_) => tracing::warn!("TLS handshake timeout"),
                    }
                }
                None => {
                    serve_conn(
                        stream,
                        router,
                        peer.ip(),
                        "http",
                        shutdown,
                        read_timeout,
                        max_body_bytes,
                        permit,
                        tracker,
                    )
                    .await
                }
            }
        });
    }

    drop(listener);
    tracker.close();
    if tokio::time::timeout(
        Duration::from_secs(graceful_shutdown_timeout_sec),
        tracker.wait(),
    )
    .await
    .is_err()
    {
        tracing::warn!("L7: time limit expired, remaining connections terminated");
    }
    Ok(())
}

async fn serve_conn<S>(
    stream: S,
    router: Arc<ArcSwap<L7Router>>,
    ip: std::net::IpAddr,
    proto: &'static str,
    shutdown: CancellationToken,
    read_timeout: u64,
    max_body_bytes: usize,
    permit: Arc<OwnedSemaphorePermit>,
    tracker: TaskTracker,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let service = service_fn(move |req| {
        access_log(
            router.load_full(),
            req,
            ip,
            proto,
            max_body_bytes,
            Arc::clone(&permit),
            tracker.clone(),
        )
    });
    let conn = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(read_timeout))
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades();
    tokio::pin!(conn);

    let result = tokio::select! {
        res = conn.as_mut() => res,
        _ = shutdown.cancelled() => {
            conn.as_mut().graceful_shutdown();
            conn.as_mut().await
        }
    };
    if let Err(err) = result {
        tracing::warn!("L7 connection error: {err}");
    }
}

fn parse_headers(raw: &HashMap<String, String>) -> Result<HeaderMap> {
    let mut map = HeaderMap::new();
    for (k, v) in raw {
        let name = HeaderName::from_bytes(k.as_bytes())
            .with_context(|| format!("invalid header name: {k}"))?;
        let value =
            HeaderValue::from_str(v).with_context(|| format!("invalid header value: {k}"))?;
        map.insert(name, value);
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lb::{Balance, round_robin::RoundRobin};
    use http_body_util::{BodyExt, Empty};
    use hyper::Request;
    use hyper::Response;
    use hyper::body::Bytes;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio_rustls::rustls;

    const WS_REQUEST: &[u8] = b"GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";

    async fn read_headers<S: AsyncRead + Unpin>(stream: &mut S) -> String {
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            stream.read_exact(&mut byte).await.unwrap();
            bytes.push(byte[0]);
        }
        String::from_utf8(bytes).unwrap()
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
                        stream.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n").await.unwrap();
                        let mut bytes = [0; 32];
                        loop {
                            let len = stream.read(&mut bytes).await.unwrap();
                            if len == 0 {
                                break;
                            }
                            stream.write_all(&bytes[..len]).await.unwrap();
                        }
                    } else {
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                            .await
                            .unwrap();
                    }
                });
            }
        });

        let address = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = address.local_addr().unwrap();
        drop(address);
        let pool = Arc::new(RoundRobin::new(
            "test",
            vec![backend_addr.to_string()],
            1000,
            Balance::RoundRobin,
        ));
        let router = Arc::new(ArcSwap::from_pointee(
            L7Router::new(
                vec![],
                pool,
                1000,
                1,
                HashMap::new(),
                None,
                None,
                3600,
                None,
                "/",
                None,
                &HashMap::new(),
            )
            .unwrap(),
        ));
        let shutdown = CancellationToken::new();
        let proxy_task = tokio::spawn({
            let shutdown = shutdown.clone();
            async move {
                run(
                    &proxy_addr.to_string(),
                    router,
                    None,
                    shutdown,
                    1,
                    10,
                    1024,
                    10,
                )
                .await
            }
        });

        let mut first = timeout(Duration::from_secs(2), async {
            loop {
                match TcpStream::connect(proxy_addr).await {
                    Ok(stream) => break stream,
                    Err(_) => tokio::task::yield_now().await,
                }
            }
        })
        .await
        .unwrap();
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
        assert!(
            timeout(Duration::from_secs(2), read_headers(&mut second))
                .await
                .unwrap()
                .starts_with("HTTP/1.1 101")
        );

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
                    stream.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n").await.unwrap();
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

        let address = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = address.local_addr().unwrap();
        drop(address);
        let pool = Arc::new(RoundRobin::new(
            "test",
            vec![format!("https://localhost:{}", backend_addr.port())],
            1000,
            Balance::RoundRobin,
        ));
        let router = Arc::new(ArcSwap::from_pointee(
            L7Router::new(
                vec![],
                pool,
                1000,
                1,
                HashMap::new(),
                None,
                None,
                3600,
                Some(ca_file.path().to_str().unwrap()),
                "/",
                None,
                &HashMap::new(),
            )
            .unwrap(),
        ));
        timeout(Duration::from_secs(2), async {
            while !health_seen.load(Ordering::Relaxed) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let shutdown = CancellationToken::new();
        let proxy_task = tokio::spawn({
            let shutdown = shutdown.clone();
            async move {
                run(
                    &proxy_addr.to_string(),
                    router,
                    None,
                    shutdown,
                    1,
                    10,
                    1024,
                    10,
                )
                .await
            }
        });

        let mut client = timeout(Duration::from_secs(2), async {
            loop {
                match TcpStream::connect(proxy_addr).await {
                    Ok(stream) => break stream,
                    Err(_) => tokio::task::yield_now().await,
                }
            }
        })
        .await
        .unwrap();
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
        shutdown.cancel();
        timeout(Duration::from_secs(2), proxy_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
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

        let address = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = address.local_addr().unwrap();
        drop(address);
        let pool = Arc::new(RoundRobin::new(
            "test",
            vec![backend_addr.to_string()],
            1000,
            Balance::RoundRobin,
        ));
        let router = Arc::new(ArcSwap::from_pointee(
            L7Router::new(
                vec![],
                pool,
                1000,
                1,
                HashMap::new(),
                None,
                None,
                3600,
                None,
                "/",
                None,
                &HashMap::new(),
            )
            .unwrap(),
        ));
        let shutdown = CancellationToken::new();
        let proxy_task = tokio::spawn({
            let shutdown = shutdown.clone();
            async move {
                run(
                    &proxy_addr.to_string(),
                    router,
                    None,
                    shutdown,
                    3,
                    10,
                    5,
                    10,
                )
                .await
            }
        });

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
            let mut client = timeout(Duration::from_secs(2), async {
                loop {
                    match TcpStream::connect(proxy_addr).await {
                        Ok(stream) => break stream,
                        Err(_) => tokio::task::yield_now().await,
                    }
                }
            })
            .await
            .unwrap();
            client.write_all(request).await.unwrap();
            let headers = timeout(Duration::from_secs(2), read_headers(&mut client))
                .await
                .unwrap();
            assert!(headers.starts_with(status));
            if status == "HTTP/1.1 413" {
                assert!(headers.to_ascii_lowercase().contains("connection: close"));
            }
        }

        shutdown.cancel();
        timeout(Duration::from_secs(2), proxy_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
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

        let address = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = address.local_addr().unwrap();
        drop(address);
        let pool = Arc::new(RoundRobin::new_with_circuit(
            "test",
            vec![backend_addr.to_string()],
            100,
            Balance::RoundRobin,
            Some((2, Duration::from_millis(200))),
        ));
        let router = Arc::new(ArcSwap::from_pointee(
            L7Router::new(
                vec![],
                pool,
                100,
                1,
                HashMap::new(),
                None,
                None,
                3600,
                None,
                "/health",
                None,
                &HashMap::new(),
            )
            .unwrap(),
        ));
        let shutdown = CancellationToken::new();
        let proxy_task = tokio::spawn({
            let shutdown = shutdown.clone();
            async move {
                run(
                    &proxy_addr.to_string(),
                    router,
                    None,
                    shutdown,
                    10,
                    10,
                    1024,
                    10,
                )
                .await
            }
        });

        for status in [500, 504, 503] {
            let mut client = timeout(Duration::from_secs(2), async {
                loop {
                    match TcpStream::connect(proxy_addr).await {
                        Ok(stream) => break stream,
                        Err(_) => tokio::task::yield_now().await,
                    }
                }
            })
            .await
            .unwrap();
            client
                .write_all(b"GET /work HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let headers = read_headers(&mut client).await;
            assert!(
                headers.starts_with(&format!("HTTP/1.1 {status}")),
                "{headers}"
            );
        }
        assert_eq!(requests.load(Ordering::Relaxed), 2);

        tokio::time::sleep(Duration::from_millis(250)).await;
        for status in [200, 500, 200] {
            let mut client = TcpStream::connect(proxy_addr).await.unwrap();
            client
                .write_all(b"GET /work HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let headers = read_headers(&mut client).await;
            assert!(
                headers.starts_with(&format!("HTTP/1.1 {status}")),
                "{headers}"
            );
        }
        assert_eq!(requests.load(Ordering::Relaxed), 5);

        shutdown.cancel();
        timeout(Duration::from_secs(2), proxy_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        backend_task.abort();
    }
}
