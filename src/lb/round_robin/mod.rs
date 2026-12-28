mod backend_guard;
mod check;
mod circuit_breaker;
mod connect;
#[cfg(test)]
mod tests;

pub use backend_guard::BackendGuard;

use crate::lb::Balance;
use circuit_breaker::CircuitBreaker;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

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
        let circuit_breaker = circuit_breaker.map(|(failure_threshold, cooldown)| {
            CircuitBreaker::new(failure_threshold, cooldown, backends.len())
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
}
