use crate::config::l7::rate_limit::RateLimitConfig;
use governor::clock::Clock;
use governor::{DefaultKeyedRateLimiter, Quota, RateLimiter};
use std::net::IpAddr;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

pub struct RateLimit {
    limiter: Arc<DefaultKeyedRateLimiter<IpAddr>>,
    cleanup: JoinHandle<()>,
}

impl RateLimit {
    pub fn new(config: RateLimitConfig) -> Self {
        let rate = NonZeroU32::new(config.requests_per_second)
            .expect("rate limit config must be validated before construction");
        let burst = NonZeroU32::new(config.burst)
            .expect("rate limit config must be validated before construction");
        let limiter = Arc::new(RateLimiter::keyed(
            Quota::per_second(rate).allow_burst(burst),
        ));
        let cleanup_limiter = Arc::clone(&limiter);
        let cleanup = tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(config.interval_clean_up));
            loop {
                tick.tick().await;
                cleanup_limiter.retain_recent();
                cleanup_limiter.shrink_to_fit();
            }
        });

        Self { limiter, cleanup }
    }

    pub fn check(&self, ip: IpAddr) -> std::result::Result<(), u64> {
        self.limiter.check_key(&ip).map_err(|denied| {
            let wait = denied.wait_time_from(self.limiter.clock().now());
            wait.as_secs()
                .saturating_add(u64::from(wait.subsec_nanos() > 0))
                .max(1)
        })
    }

    pub fn stop(&self) {
        self.cleanup.abort();
    }
}

impl Drop for RateLimit {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn limits_each_ip_independently() {
        let limit = RateLimit::new(RateLimitConfig {
            requests_per_second: 1,
            burst: 2,
            interval_clean_up: 60,
        });
        let first = "127.0.0.1".parse().unwrap();
        let second = "127.0.0.2".parse().unwrap();

        assert_eq!(limit.check(first), Ok(()));
        assert_eq!(limit.check(first), Ok(()));
        assert_eq!(limit.check(first), Err(1));
        assert_eq!(limit.check(second), Ok(()));
    }

    #[tokio::test]
    async fn stale_ip_state_can_be_removed() {
        let limit = RateLimit::new(RateLimitConfig {
            requests_per_second: 1000,
            burst: 1,
            interval_clean_up: 60,
        });
        assert_eq!(limit.check("127.0.0.1".parse().unwrap()), Ok(()));
        assert_eq!(limit.limiter.len(), 1);

        tokio::time::sleep(Duration::from_millis(10)).await;
        limit.limiter.retain_recent();
        assert_eq!(limit.limiter.len(), 0);

        limit.stop();
        for _ in 0..10 {
            if limit.cleanup.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(limit.cleanup.is_finished());
    }
}
