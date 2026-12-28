use crate::lb::Balance;
use anyhow::{Result, anyhow};
use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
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
    circuit_breaker: Option<CircuitBreaker>,
}

struct CircuitBreaker {
    failure_threshold: u32,
    cooldown: Duration,
    backends: Vec<BackendCircuitState>,
}

struct BackendCircuitState {
    consecutive_failures: AtomicU32,
    opened_at: Mutex<Option<Instant>>,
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

    pub fn record_success(&self) {
        self.lb.record_success(self.index);
    }

    pub fn record_failure(&self) {
        self.lb.record_failure(self.index);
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
        Self::new_with_circuit(name, backends, timeout_ms, balance, None)
    }

    pub fn new_with_circuit(
        name: impl Into<String>,
        backends: Vec<String>,
        timeout_ms: u64,
        balance: Balance,
        circuit_breaker: Option<(u32, Duration)>,
    ) -> Self {
        let name = name.into();
        for addr in &backends {
            metrics::gauge!("prox_backend_up", "pool" => name.clone(), "backend" => addr.clone())
                .set(1.0);
        }
        let circuit_breaker = circuit_breaker.map(|(failure_threshold, cooldown)| CircuitBreaker {
            failure_threshold,
            cooldown,
            backends: backends
                .iter()
                .map(|_| BackendCircuitState {
                    consecutive_failures: AtomicU32::new(0),
                    opened_at: Mutex::new(None),
                })
                .collect(),
        });
        Self {
            name,
            healthy: backends.iter().map(|_| AtomicBool::new(true)).collect(),
            active: backends.iter().map(|_| AtomicUsize::new(0)).collect(),
            backends,
            balance,
            counter: AtomicUsize::new(0),
            timeout: Duration::from_millis(timeout_ms),
            circuit_breaker,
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

    pub fn reserve_available(self: &Arc<Self>) -> Option<(&str, BackendGuard)> {
        let len = self.backends.len();
        let start = self.counter.fetch_add(1, Ordering::Relaxed) % len;
        let index = self.pick_index(start)?;
        Some((&self.backends[index], BackendGuard::new(self, index)))
    }

    fn pick_index(&self, start: usize) -> Option<usize> {
        let len = self.backends.len();
        let available = |index| {
            self.circuit_breaker
                .as_ref()
                .is_none_or(|breaker| !breaker.is_open(index))
        };
        let all_down = self
            .healthy
            .iter()
            .enumerate()
            .all(|(index, healthy)| !available(index) || !healthy.load(Ordering::Relaxed));
        let mut selected = None;
        let mut least = usize::MAX;
        for offset in 0..len {
            let index = (start + offset) % len;
            if !available(index) {
                continue;
            }
            if !all_down && !self.healthy[index].load(Ordering::Relaxed) {
                continue;
            }
            if self.balance == Balance::RoundRobin {
                return Some(index);
            }
            let active = self.active[index].load(Ordering::Relaxed);
            if active < least {
                selected = Some(index);
                least = active;
            }
        }
        selected
    }

    fn record_success(&self, index: usize) {
        if let Some(breaker) = &self.circuit_breaker {
            let state = &breaker.backends[index];
            let mut opened_at = state.opened_at.lock().unwrap();
            state.consecutive_failures.store(0, Ordering::Relaxed);
            if opened_at.take().is_some() {
                tracing::info!(
                    "{} Backend {} circuit closed",
                    self.name.to_uppercase(),
                    self.backends[index]
                );
            }
        }
    }

    fn record_failure(&self, index: usize) {
        if let Some(breaker) = &self.circuit_breaker {
            let state = &breaker.backends[index];
            let mut opened_at = state.opened_at.lock().unwrap();
            let failures = state
                .consecutive_failures
                .load(Ordering::Relaxed)
                .saturating_add(1);
            state
                .consecutive_failures
                .store(failures, Ordering::Relaxed);
            if failures >= breaker.failure_threshold {
                if !opened_at.is_some_and(|opened_at| opened_at.elapsed() < breaker.cooldown) {
                    tracing::warn!(
                        "{} Backend {} circuit open for {:?}",
                        self.name.to_uppercase(),
                        self.backends[index],
                        breaker.cooldown
                    );
                }
                *opened_at = Some(Instant::now());
            }
        }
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

impl CircuitBreaker {
    fn is_open(&self, index: usize) -> bool {
        self.backends[index]
            .opened_at
            .lock()
            .unwrap()
            .is_some_and(|opened_at| opened_at.elapsed() < self.cooldown)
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
        let (addr, _guard) = lb.reserve_available().unwrap();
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
        let (first, first_guard) = lb.reserve_available().unwrap();
        assert_eq!(first, "a:1");
        let (second, second_guard) = lb.reserve_available().unwrap();
        assert_eq!(second, "b:2");
        let (third, third_guard) = lb.reserve_available().unwrap();
        assert_eq!(third, "a:1");
        assert_eq!(lb.active[0].load(Ordering::Relaxed), 2);

        drop(first_guard);
        drop(third_guard);
        assert_eq!(lb.reserve_available().unwrap().0, "a:1");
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
            let (_, _guard) = pending_lb.reserve_available().unwrap();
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
        assert_eq!(
            lb.reserve_available().unwrap().0,
            open.local_addr().unwrap().to_string()
        );
    }

    #[tokio::test]
    async fn circuit_opens_after_threshold_and_resets_on_success() {
        let lb = Arc::new(RoundRobin::new_with_circuit(
            "test",
            vec!["a:1".into()],
            100,
            Balance::RoundRobin,
            Some((2, Duration::from_millis(20))),
        ));

        let (_, guard) = lb.reserve_available().unwrap();
        guard.record_failure();
        assert_eq!(
            lb.circuit_breaker.as_ref().unwrap().backends[0]
                .consecutive_failures
                .load(Ordering::Relaxed),
            1
        );
        let (_, guard) = lb.reserve_available().unwrap();
        guard.record_failure();
        assert!(lb.reserve_available().is_none());

        lb.check_with(|_| async { true }).await;
        assert!(lb.reserve_available().is_none());

        tokio::time::sleep(Duration::from_millis(30)).await;
        let (_, guard) = lb.reserve_available().unwrap();
        guard.record_success();
        assert_eq!(
            lb.circuit_breaker.as_ref().unwrap().backends[0]
                .consecutive_failures
                .load(Ordering::Relaxed),
            0
        );
        assert!(lb.reserve_available().is_some());
    }

    #[test]
    fn circuit_skips_open_backend() {
        let lb = Arc::new(RoundRobin::new_with_circuit(
            "test",
            vec!["a:1".into(), "b:2".into()],
            100,
            Balance::RoundRobin,
            Some((1, Duration::from_secs(1))),
        ));

        let (first, guard) = lb.reserve_available().unwrap();
        assert_eq!(first, "a:1");
        guard.record_failure();
        assert_eq!(lb.reserve_available().unwrap().0, "b:2");
    }
}
