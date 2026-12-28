use crate::lb::Balance;
use anyhow::{Result, anyhow};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;

pub struct RoundRobin {
    name: String,
    healthy: Vec<AtomicBool>,
    active: Vec<AtomicUsize>,
    backends: Vec<String>,
    balance: Balance,
    counter: AtomicUsize,
    timeout: Duration,
}

pub struct BackendGuard {
    lb: Arc<RoundRobin>,
    index: usize,
}

impl BackendGuard {
    fn new(lb: &Arc<RoundRobin>, index: usize) -> Self {
        lb.active[index].fetch_add(1, Ordering::Relaxed);
        Self {
            lb: Arc::clone(lb),
            index,
        }
    }
}

impl Drop for BackendGuard {
    fn drop(&mut self) {
        self.lb.active[self.index].fetch_sub(1, Ordering::Relaxed);
    }
}

impl RoundRobin {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn new(
        name: impl Into<String>,
        backends: Vec<String>,
        timeout_ms: u64,
        balance: Balance,
    ) -> Self {
        let name = name.into();
        for addr in &backends {
            metrics::gauge!("prox_backend_up", "pool" => name.clone(), "backend" => addr.clone())
                .set(1.0);
        }
        Self {
            name,
            healthy: backends.iter().map(|_| AtomicBool::new(true)).collect(),
            active: backends.iter().map(|_| AtomicUsize::new(0)).collect(),
            backends,
            balance,
            counter: AtomicUsize::new(0),
            timeout: Duration::from_millis(timeout_ms),
        }
    }

    pub async fn check(&self) {
        let timeout_duration = self.timeout;
        self.check_with(|addr| {
            let connect_addr = addr
                .strip_prefix("https://")
                .or_else(|| addr.strip_prefix("http://"))
                .unwrap_or(addr)
                .to_string();
            async move {
                matches!(
                    timeout(timeout_duration, TcpStream::connect(connect_addr)).await,
                    Ok(Ok(_))
                )
            }
        })
        .await;
    }

    pub async fn check_with<F, Fut>(&self, mut probe: F)
    where
        F: FnMut(&str) -> Fut,
        Fut: Future<Output = bool>,
    {
        for (addr, healthy) in self.backends.iter().zip(&self.healthy) {
            let up = probe(addr).await;
            metrics::gauge!("prox_backend_up", "pool" => self.name.clone(), "backend" => addr.clone())
                .set(if up { 1.0 } else { 0.0 });
            if healthy.swap(up, Ordering::Relaxed) != up {
                if up {
                    tracing::info!("{} Backend {addr} UP", self.name.to_uppercase());
                } else {
                    tracing::warn!("{} Backend {addr} DOWN", self.name.to_uppercase());
                }
            }
        }
    }

    pub fn reserve(self: &Arc<Self>) -> (&str, BackendGuard) {
        let len = self.backends.len();
        let start = self.counter.fetch_add(1, Ordering::Relaxed) % len;
        let index = self.pick_index(start);
        (&self.backends[index], BackendGuard::new(self, index))
    }

    fn pick_index(&self, start: usize) -> usize {
        let len = self.backends.len();
        let all_down = self.healthy.iter().all(|h| !h.load(Ordering::Relaxed));
        let mut selected = start;
        let mut least = usize::MAX;
        for offset in 0..len {
            let index = (start + offset) % len;
            if !all_down && !self.healthy[index].load(Ordering::Relaxed) {
                continue;
            }
            if self.balance == Balance::RoundRobin {
                return index;
            }
            let active = self.active[index].load(Ordering::Relaxed);
            if active < least {
                selected = index;
                least = active;
            }
        }
        selected
    }

    pub fn mark_down(&self, addr: &str) {
        for (backend, healthy) in self.backends.iter().zip(&self.healthy) {
            if backend == addr && healthy.swap(false, Ordering::Relaxed) {
                metrics::gauge!("prox_backend_up", "pool" => self.name.clone(), "backend" => backend.clone())
                    .set(0.0);
                tracing::warn!("{} Backend {addr} DOWN", self.name.to_uppercase());
            }
        }
    }

    pub async fn connect_next(self: &Arc<Self>) -> Result<(String, TcpStream, BackendGuard)> {
        let start_idx = self.counter.fetch_add(1, Ordering::Relaxed) % self.backends.len();

        let all_down = self.healthy.iter().all(|h| !h.load(Ordering::Relaxed));

        let mut candidates: Vec<usize> = (0..self.backends.len())
            .map(|i| (start_idx + i) % self.backends.len())
            .filter(|&idx| all_down || self.healthy[idx].load(Ordering::Relaxed))
            .collect();
        if self.balance == Balance::LeastConn {
            candidates.sort_by_key(|&idx| self.active[idx].load(Ordering::Relaxed));
        }

        for idx in candidates {
            let addr = &self.backends[idx];
            let guard = BackendGuard::new(self, idx);

            match timeout(self.timeout, TcpStream::connect(addr)).await {
                Ok(Ok(stream)) => {
                    return Ok((addr.clone(), stream, guard));
                }
                Ok(Err(e)) => {
                    tracing::warn!("{} Backend {addr} offline: {e}", self.name.to_uppercase())
                }
                Err(_) => tracing::warn!(
                    "{} Backend {addr} timeout ({:?})",
                    self.name.to_uppercase(),
                    self.timeout
                ),
            }
        }

        Err(anyhow!("Your all backend offline"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lb() -> Arc<RoundRobin> {
        Arc::new(RoundRobin::new(
            "test",
            vec!["a:1".into(), "b:2".into()],
            100,
            Balance::RoundRobin,
        ))
    }

    fn pick(lb: &Arc<RoundRobin>) -> String {
        let (addr, _guard) = lb.reserve();
        addr.to_string()
    }

    #[test]
    fn pick_turns() {
        let lb = lb();
        assert_eq!(pick(&lb), "a:1");
        assert_eq!(pick(&lb), "b:2");
        assert_eq!(pick(&lb), "a:1");
    }

    #[test]
    fn pick_skip_down() {
        let lb = lb();
        lb.mark_down("a:1");
        assert_eq!(pick(&lb), "b:2");
        assert_eq!(pick(&lb), "b:2");
    }

    #[test]
    fn least_connections_uses_active_counts_and_rotates_ties() {
        let lb = Arc::new(RoundRobin::new(
            "test",
            vec!["a:1".into(), "b:2".into()],
            100,
            Balance::LeastConn,
        ));
        let (first, first_guard) = lb.reserve();
        assert_eq!(first, "a:1");
        let (second, second_guard) = lb.reserve();
        assert_eq!(second, "b:2");
        let (third, third_guard) = lb.reserve();
        assert_eq!(third, "a:1");
        assert_eq!(lb.active[0].load(Ordering::Relaxed), 2);

        drop(first_guard);
        drop(third_guard);
        assert_eq!(lb.reserve().0, "a:1");
        drop(second_guard);
        assert_eq!(lb.active[1].load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn cancelled_request_releases_backend_guard() {
        let lb = Arc::new(RoundRobin::new(
            "test",
            vec!["a:1".into()],
            100,
            Balance::LeastConn,
        ));
        let pending_lb = Arc::clone(&lb);
        let pending = async move {
            let (_, _guard) = pending_lb.reserve();
            std::future::pending::<()>().await;
        };

        assert!(
            tokio::time::timeout(Duration::from_millis(10), pending)
                .await
                .is_err()
        );
        assert_eq!(lb.active[0].load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn tcp_health_check_accepts_an_open_socket() {
        let open = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed.local_addr().unwrap();
        drop(closed);
        let lb = Arc::new(RoundRobin::new(
            "test",
            vec![
                closed_addr.to_string(),
                open.local_addr().unwrap().to_string(),
            ],
            100,
            Balance::RoundRobin,
        ));

        lb.check().await;
        assert_eq!(lb.reserve().0, open.local_addr().unwrap().to_string());
    }
}
