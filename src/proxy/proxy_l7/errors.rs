use hyper::StatusCode;

#[derive(Debug, Clone, Copy)]
pub enum ProxError {
    IpAccessDenied,
    InvalidBackendAddress,
    UpstreamError,
    AllBackendsCollingDown,
    UpstreamTimeout,
    RequestBodyTooLarge,
    RateLimitExceeded,
}

impl ProxError {
    pub fn status(self) -> StatusCode {
        match self {
            Self::IpAccessDenied => StatusCode::FORBIDDEN,
            Self::InvalidBackendAddress => StatusCode::BAD_GATEWAY,
            Self::UpstreamError => StatusCode::BAD_GATEWAY,
            Self::AllBackendsCollingDown => StatusCode::SERVICE_UNAVAILABLE,
            Self::UpstreamTimeout => StatusCode::GATEWAY_TIMEOUT,
            Self::RequestBodyTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::RateLimitExceeded => StatusCode::TOO_MANY_REQUESTS,
        }
    }

    pub fn message(self) -> &'static str {
        match self {
            Self::IpAccessDenied => "IP access denied",
            Self::InvalidBackendAddress => "invalid backend address",
            Self::UpstreamError => "upstream error",
            Self::AllBackendsCollingDown => "all backends cooling down",
            Self::UpstreamTimeout => "upstream timeout",
            Self::RequestBodyTooLarge => "request body too large",
            Self::RateLimitExceeded => "rate limit exceeded",
        }
    }
}
