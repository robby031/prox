use crate::lb::round_robin::RoundRobin;
use crate::proxy::proxy_l7::response::{HttpClient, ReqBody};
use http_body_util::{BodyExt, Empty};
use hyper::body::Bytes;
use hyper::{Method, Request, StatusCode, Uri};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::timeout;

pub fn spawn(
    lb: Arc<RoundRobin>,
    client: HttpClient,
    interval_health: u64,
    path: String,
    request_timeout: Duration,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(interval_health));
        loop {
            tick.tick().await;
            check(&lb, &client, &path, request_timeout).await;
        }
    })
}

async fn check(lb: &RoundRobin, client: &HttpClient, path: &str, request_timeout: Duration) {
    lb.check_with(|addr| {
        let url = if addr.starts_with("http://") || addr.starts_with("https://") {
            format!("{addr}{path}")
        } else {
            format!("http://{addr}{path}")
        };
        let client = client.clone();
        async move {
            let Ok(uri) = url.parse::<Uri>() else {
                return false;
            };
            let body: ReqBody = Empty::<Bytes>::new()
                .map_err(|never| match never {})
                .boxed();
            let request = Request::builder()
                .method(Method::GET)
                .uri(uri)
                .body(body)
                .expect("validated health path and backend");
            matches!(
                timeout(request_timeout, client.request(request)).await,
                Ok(Ok(response)) if response.status() == StatusCode::OK
            )
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lb::Balance;
    use crate::proxy::proxy_l7::response::build_client;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicU16, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn backend(status: Arc<AtomicU16>) -> (SocketAddr, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let status = Arc::clone(&status);
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        let mut byte = [0];
                        if stream.read_exact(&mut byte).await.is_err() {
                            return;
                        }
                        request.push(byte[0]);
                    }
                    let code = if request.starts_with(b"GET /health HTTP/1.1\r\n") {
                        status.load(Ordering::Relaxed)
                    } else {
                        404
                    };
                    let response = format!(
                        "HTTP/1.1 {code} Health\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    stream.write_all(response.as_bytes()).await.unwrap();
                });
            }
        });
        (addr, task)
    }

    #[tokio::test]
    async fn only_status_200_marks_backend_healthy() {
        let first_status = Arc::new(AtomicU16::new(503));
        let (first, first_task) = backend(Arc::clone(&first_status)).await;
        let (second, second_task) = backend(Arc::new(AtomicU16::new(200))).await;
        let lb = Arc::new(RoundRobin::new(
            "test",
            vec![first.to_string(), second.to_string()],
            1000,
            Balance::RoundRobin,
        ));
        let client = build_client(None).unwrap();

        check(&lb, &client, "/health", Duration::from_secs(1)).await;
        for _ in 0..2 {
            assert_eq!(lb.reserve_available().unwrap().0, second.to_string());
        }

        first_status.store(201, Ordering::Relaxed);
        check(&lb, &client, "/health", Duration::from_secs(1)).await;
        for _ in 0..2 {
            assert_eq!(lb.reserve_available().unwrap().0, second.to_string());
        }

        first_status.store(200, Ordering::Relaxed);
        check(&lb, &client, "/health", Duration::from_secs(1)).await;
        assert_eq!(lb.reserve_available().unwrap().0, first.to_string());

        first_task.abort();
        second_task.abort();
    }
}
