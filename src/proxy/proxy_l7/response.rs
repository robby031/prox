use anyhow::Result;
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use hyper::{Response, StatusCode};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::TokioExecutor;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio_rustls::rustls;

use crate::lb::round_robin::BackendGuard;
use crate::proxy::proxy_l7::tls::load_backend_ca;

pub type RespBody = BoxBody<Bytes, hyper::Error>;
pub type ReqBody = BoxBody<Bytes, Box<dyn std::error::Error + Send + Sync>>;
pub type HttpClient = Client<HttpsConnector<HttpConnector>, ReqBody>;

pub fn build_client(backend_ca_cert: Option<&str>) -> Result<HttpClient> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(path) = backend_ca_cert {
        for cert in load_backend_ca(path)? {
            roots.add(cert)?;
        }
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let https = HttpsConnectorBuilder::new()
        .with_tls_config(config)
        .https_or_http()
        .enable_http1()
        .build();
    Ok(Client::builder(TokioExecutor::new()).build(https))
}

struct GuardedBody<B> {
    inner: Pin<Box<B>>,
    guard: Option<BackendGuard>,
    record_error: bool,
}

impl<B> GuardedBody<B> {
    fn new(inner: B, guard: BackendGuard, record_error: bool) -> Self {
        Self {
            inner: Box::pin(inner),
            guard: Some(guard),
            record_error,
        }
    }
}

impl<B: Body> Body for GuardedBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        let frame = this.inner.as_mut().poll_frame(cx);
        if matches!(&frame, Poll::Ready(Some(Err(_)))) && this.record_error {
            if let Some(guard) = &this.guard {
                guard.record_failure();
            }
        }
        if matches!(&frame, Poll::Ready(None)) {
            if let Some(guard) = &this.guard {
                if guard.is_probe() {
                    guard.record_success();
                }
            }
        }
        if matches!(&frame, Poll::Ready(None) | Poll::Ready(Some(Err(_)))) {
            this.guard.take();
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

pub fn tracked_body(body: Incoming, guard: BackendGuard, record_error: bool) -> RespBody {
    GuardedBody::new(body, guard, record_error).boxed()
}

pub fn text_response(status: StatusCode, msg: &str) -> Response<RespBody> {
    let body = Full::new(Bytes::from(msg.to_string()))
        .map_err(|never| match never {})
        .boxed();

    Response::builder()
        .status(status)
        .header("content-type", "text/plain; charset=utf-8")
        .body(body)
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lb::Balance;
    use crate::lb::round_robin::RoundRobin;
    use std::sync::Arc;

    struct ErrorBody;

    impl Body for ErrorBody {
        type Data = Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            Poll::Ready(Some(Err(std::io::Error::other("body failed"))))
        }
    }

    #[tokio::test]
    async fn backend_stays_active_until_response_body_ends() {
        let lb = Arc::new(RoundRobin::new(
            "test",
            vec!["a:1".into()],
            100,
            Balance::LeastConn,
        ));
        let (_, guard) = lb.reserve_available().unwrap();
        let mut body = GuardedBody::new(Full::new(Bytes::from_static(b"ok")), guard, false);

        assert_eq!(Arc::strong_count(&lb), 2);
        assert!(body.frame().await.is_some());
        assert_eq!(Arc::strong_count(&lb), 2);
        assert!(body.frame().await.is_none());
        assert_eq!(Arc::strong_count(&lb), 1);

        let (_, guard) = lb.reserve_available().unwrap();
        let body = GuardedBody::new(Full::new(Bytes::from_static(b"ok")), guard, false);
        assert_eq!(Arc::strong_count(&lb), 2);
        drop(body);
        assert_eq!(Arc::strong_count(&lb), 1);

        let (_, guard) = lb.reserve_available().unwrap();
        let mut body = GuardedBody::new(ErrorBody, guard, false);
        assert!(body.frame().await.unwrap().is_err());
        assert_eq!(Arc::strong_count(&lb), 1);
    }

    #[tokio::test]
    async fn failed_response_body_opens_circuit() {
        let lb = Arc::new(RoundRobin::new_with_circuit(
            "test",
            vec!["a:1".into()],
            100,
            Balance::RoundRobin,
            Some((1, std::time::Duration::from_secs(1))),
        ));
        let (_, guard) = lb.reserve_available().unwrap();
        let mut body = GuardedBody::new(ErrorBody, guard, true);

        assert!(body.frame().await.unwrap().is_err());
        assert!(lb.reserve_available().is_none());
    }

    #[tokio::test]
    async fn half_open_probe_waits_for_response_body() {
        let lb = Arc::new(RoundRobin::new_with_circuit(
            "test",
            vec!["a:1".into()],
            100,
            Balance::RoundRobin,
            Some((1, std::time::Duration::from_millis(20))),
        ));
        let (_, guard) = lb.reserve_available().unwrap();
        guard.record_failure();
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;

        let (_, probe) = lb.reserve_available().unwrap();
        assert!(probe.is_probe());
        let mut body = GuardedBody::new(Full::new(Bytes::from_static(b"ok")), probe, true);
        assert!(lb.reserve_available().is_none());
        assert!(body.frame().await.is_some());
        assert!(lb.reserve_available().is_none());
        assert!(body.frame().await.is_none());
        assert!(lb.reserve_available().is_some());
    }
}
