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
    state: Mutex<CircuitState>,
}

struct CircuitState {
    opened_at: Option<Instant>,
    probe_in_flight: bool,
}

pub struct BackendGuard {
    lb: Arc<RoundRobin>,
    index: usize,
    probe: bool,
    completed: AtomicBool,
}

impl BackendGuard {
    fn new(lb: &Arc<RoundRobin>, index: usize, probe: bool) -> Self {
        lb.active[index].fetch_add(1, Ordering::Relaxed);
        Self {
            lb: Arc::clone(lb),
            index,
            probe,
            completed: AtomicBool::new(false),
        }
    }

    pub fn is_probe(&self) -> bool {
        self.probe
    }

    pub fn record_success(&self) {
        if self.probe && self.completed.swap(true, Ordering::Relaxed) {
            return;
        }
        self.lb.record_success(self.index, self.probe);
    }

    pub fn record_failure(&self) {
        if self.probe && self.completed.swap(true, Ordering::Relaxed) {
            return;
        }
        self.lb.record_failure(self.index, self.probe);
    }
}

impl Drop for BackendGuard {
    fn drop(&mut self) {
        if self.probe && !self.completed.load(Ordering::Relaxed) {
            self.lb.record_failure(self.index, true);
        }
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
                    state: Mutex::new(CircuitState {
                        opened_at: None,
                        probe_in_flight: false,
                    }),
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
        let available = |index| {
            self.circuit_breaker
                .as_ref()
                .is_none_or(|breaker| breaker.is_available(index))
        };
        let all_down = self
            .healthy
            .iter()
            .enumerate()
            .all(|(index, healthy)| !available(index) || !healthy.load(Ordering::Relaxed));
        let mut candidates: Vec<usize> = (0..len)
            .map(|offset| (start + offset) % len)
            .filter(|&index| {
                available(index) && (all_down || self.healthy[index].load(Ordering::Relaxed))
            })
            .collect();
        if self.balance == Balance::LeastConn {
            candidates.sort_by_key(|&index| self.active[index].load(Ordering::Relaxed));
        }
        for index in candidates {
            let probe = match &self.circuit_breaker {
                Some(breaker) => match breaker.try_reserve(index) {
                    Some(probe) => probe,
                    None => continue,
                },
                None => false,
            };
            return Some((&self.backends[index], BackendGuard::new(self, index, probe)));
        }
        None
    }

    fn record_success(&self, index: usize, probe: bool) {
        if let Some(breaker) = &self.circuit_breaker {
            let backend = &breaker.backends[index];
            let mut state = backend.state.lock().unwrap();
            if state.opened_at.is_some() && !probe {
                return;
            }
            backend.consecutive_failures.store(0, Ordering::Relaxed);
            state.probe_in_flight = false;
            if state.opened_at.take().is_some() {
                tracing::info!(
                    "{} Backend {} circuit closed",
                    self.name.to_uppercase(),
                    self.backends[index]
                );
            }
        }
    }

    fn record_failure(&self, index: usize, probe: bool) {
        if let Some(breaker) = &self.circuit_breaker {
            let backend = &breaker.backends[index];
            let mut state = backend.state.lock().unwrap();
            if state.opened_at.is_some() && !probe {
                return;
            }
            let failures = backend
                .consecutive_failures
                .load(Ordering::Relaxed)
                .saturating_add(1);
            backend
                .consecutive_failures
                .store(failures, Ordering::Relaxed);
            if failures >= breaker.failure_threshold || probe {
                if !state
                    .opened_at
                    .is_some_and(|opened_at| opened_at.elapsed() < breaker.cooldown)
                {
                    tracing::warn!(
                        "{} Backend {} circuit open for {:?}",
                        self.name.to_uppercase(),
                        self.backends[index],
                        breaker.cooldown
                    );
                }
                state.opened_at = Some(Instant::now());
                state.probe_in_flight = false;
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
            let guard = BackendGuard::new(self, idx, false);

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
    fn is_available(&self, index: usize) -> bool {
        let state = self.backends[index].state.lock().unwrap();
        !state.probe_in_flight
            && state
                .opened_at
                .is_none_or(|opened_at| opened_at.elapsed() >= self.cooldown)
    }

    fn try_reserve(&self, index: usize) -> Option<bool> {
        let mut state = self.backends[index].state.lock().unwrap();
        if state.probe_in_flight {
            return None;
        }
        if let Some(opened_at) = state.opened_at {
            if opened_at.elapsed() < self.cooldown {
                return None;
            }
            state.probe_in_flight = true;
            return Some(true);
        }
        Some(false)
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

    #[test]
    fn half_open_allows_only_one_in_flight_probe() {
        let lb = Arc::new(RoundRobin::new_with_circuit(
            "test",
            vec!["a:1".into()],
            100,
            Balance::RoundRobin,
            Some((1, Duration::from_millis(200))),
        ));
        let (_, guard) = lb.reserve_available().unwrap();
        guard.record_failure();
        std::thread::sleep(Duration::from_millis(250));

        let start = Arc::new(std::sync::Barrier::new(17));
        let end = Arc::new(std::sync::Barrier::new(17));
        let winners = Arc::new(AtomicUsize::new(0));
        let mut threads = Vec::new();
        for _ in 0..16 {
            let lb = Arc::clone(&lb);
            let start = Arc::clone(&start);
            let end = Arc::clone(&end);
            let winners = Arc::clone(&winners);
            threads.push(std::thread::spawn(move || {
                start.wait();
                let reserved = lb.reserve_available();
                if reserved.is_some() {
                    winners.fetch_add(1, Ordering::Relaxed);
                }
                end.wait();
                drop(reserved);
            }));
        }
        start.wait();
        end.wait();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(winners.load(Ordering::Relaxed), 1);
        let state = lb.circuit_breaker.as_ref().unwrap().backends[0]
            .state
            .lock()
            .unwrap();
        assert!(state.opened_at.is_some());
        assert!(!state.probe_in_flight);
        drop(state);

        std::thread::sleep(Duration::from_millis(250));
        let (_, probe) = lb.reserve_available().unwrap();
        assert!(probe.is_probe());
        probe.record_success();
        assert!(!lb.reserve_available().unwrap().1.is_probe());
    }

    #[test]
    fn old_request_cannot_close_half_open_circuit() {
        let lb = Arc::new(RoundRobin::new_with_circuit(
            "test",
            vec!["a:1".into()],
            100,
            Balance::RoundRobin,
            Some((1, Duration::from_millis(20))),
        ));
        let (_, old) = lb.reserve_available().unwrap();
        let (_, failed) = lb.reserve_available().unwrap();
        failed.record_failure();
        old.record_success();
        assert!(lb.reserve_available().is_none());

        std::thread::sleep(Duration::from_millis(30));
        let (_, probe) = lb.reserve_available().unwrap();
        assert!(probe.is_probe());
        assert!(lb.reserve_available().is_none());
        probe.record_failure();
        assert!(lb.reserve_available().is_none());
    }
}
