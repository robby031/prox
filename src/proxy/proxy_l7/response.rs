use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use hyper::{Response, StatusCode};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::lb::round_robin::BackendGuard;

pub type RespBody = BoxBody<Bytes, hyper::Error>;
pub type HttpClient = Client<HttpConnector, RespBody>;

struct GuardedBody<B> {
    inner: Pin<Box<B>>,
    guard: Option<BackendGuard>,
}

impl<B> GuardedBody<B> {
    fn new(inner: B, guard: BackendGuard) -> Self {
        Self {
            inner: Box::pin(inner),
            guard: Some(guard),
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

pub fn tracked_body(body: Incoming, guard: BackendGuard) -> RespBody {
    GuardedBody::new(body, guard).boxed()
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
            Balance::LeastConnections,
        ));
        let (_, guard) = lb.reserve();
        let mut body = GuardedBody::new(Full::new(Bytes::from_static(b"ok")), guard);

        assert_eq!(Arc::strong_count(&lb), 2);
        assert!(body.frame().await.is_some());
        assert_eq!(Arc::strong_count(&lb), 2);
        assert!(body.frame().await.is_none());
        assert_eq!(Arc::strong_count(&lb), 1);

        let (_, guard) = lb.reserve();
        let body = GuardedBody::new(Full::new(Bytes::from_static(b"ok")), guard);
        assert_eq!(Arc::strong_count(&lb), 2);
        drop(body);
        assert_eq!(Arc::strong_count(&lb), 1);

        let (_, guard) = lb.reserve();
        let mut body = GuardedBody::new(ErrorBody, guard);
        assert!(body.frame().await.unwrap().is_err());
        assert_eq!(Arc::strong_count(&lb), 1);
    }
}
