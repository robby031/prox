use anyhow::Result;
use http_body_util::Empty;
use hyper::body::Bytes;
use hyper::header::{HOST, HeaderValue, LOCATION};
use hyper::http::uri::Authority;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::convert::Infallible;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub async fn run(listen_addr: &str, https_port: u16, shutdown: CancellationToken) -> Result<()> {
    let listener = TcpListener::bind(listen_addr).await?;
    tracing::info!("HTTP redirect listening on {listen_addr}");

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                tokio::spawn(async move {
                    let service = service_fn(move |req| serve(req, https_port));
                    if let Err(err) = http1::Builder::new()
                        .keep_alive(false)
                        .timer(TokioTimer::new())
                        .header_read_timeout(Duration::from_secs(10))
                        .serve_connection(TokioIo::new(stream), service)
                        .await
                    {
                        tracing::warn!("HTTP redirect connection error: {err}");
                    }
                });
            }
        }
    }
    Ok(())
}

async fn serve<B>(req: Request<B>, https_port: u16) -> Result<Response<Empty<Bytes>>, Infallible> {
    let host = req
        .headers()
        .get(HOST)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<Authority>().ok())
        .filter(|authority| !authority.host().is_empty() && !authority.as_str().contains('@'));

    let response = if let Some(host) = host {
        let path = req
            .uri()
            .path_and_query()
            .map_or("/", |value| value.as_str());
        let port = if https_port == 443 {
            String::new()
        } else {
            format!(":{https_port}")
        };
        let location = format!("https://{}{port}{path}", host.host());
        match HeaderValue::from_str(&location) {
            Ok(location) => Response::builder()
                .status(StatusCode::PERMANENT_REDIRECT)
                .header(LOCATION, location)
                .body(Empty::new())
                .unwrap(),
            Err(_) => Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Empty::new())
                .unwrap(),
        }
    } else {
        Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .body(Empty::new())
            .unwrap()
    };
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::Method;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    #[tokio::test]
    async fn redirects_preserving_host_path_query_and_method() {
        let request = Request::builder()
            .method(Method::POST)
            .uri("/orders?id=42")
            .header(HOST, "Example.COM:80")
            .body(())
            .unwrap();
        let response = serve(request, 443).await.unwrap();
        assert_eq!(response.status(), StatusCode::PERMANENT_REDIRECT);
        assert_eq!(
            response.headers()[LOCATION],
            "https://Example.COM/orders?id=42"
        );

        let request = Request::builder()
            .uri("/")
            .header(HOST, "[::1]:80")
            .body(())
            .unwrap();
        let response = serve(request, 8443).await.unwrap();
        assert_eq!(response.headers()[LOCATION], "https://[::1]:8443/");
    }

    #[tokio::test]
    async fn rejects_missing_or_invalid_host() {
        let missing = Request::builder().uri("/").body(()).unwrap();
        assert_eq!(
            serve(missing, 443).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );

        let invalid = Request::builder()
            .uri("/")
            .header(HOST, "user@example.com")
            .body(())
            .unwrap();
        assert_eq!(
            serve(invalid, 443).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn listener_returns_308() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let shutdown = CancellationToken::new();
        let task = tokio::spawn({
            let shutdown = shutdown.clone();
            async move { run(&addr.to_string(), 443, shutdown).await.unwrap() }
        });
        let mut stream = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match TcpStream::connect(addr).await {
                    Ok(stream) => break stream,
                    Err(_) => tokio::task::yield_now().await,
                }
            }
        })
        .await
        .unwrap();

        stream
            .write_all(
                b"POST /submit?x=1 HTTP/1.1\r\nHost: example.com:80\r\nContent-Length: 0\r\n\r\n",
            )
            .await
            .unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        let response = String::from_utf8(response).unwrap();
        assert!(response.starts_with("HTTP/1.1 308"), "{response}");
        assert!(
            response.contains("location: https://example.com/submit?x=1\r\n"),
            "{response}"
        );

        shutdown.cancel();
        task.await.unwrap();
    }
}
