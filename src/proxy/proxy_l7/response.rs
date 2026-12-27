use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::{Response, StatusCode, body::Bytes};
use hyper_util::client::legacy::{Client, connect::HttpConnector};

pub type RespBody = BoxBody<Bytes, hyper::Error>;
pub type HttpClient = Client<HttpConnector, RespBody>;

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
