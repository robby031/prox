mod backend_guard;
mod check;
mod circuit_breaker;
mod connect;
#[cfg(test)]
mod tests;

pub use backend_guard::BackendGuard;

use crate::lb::Balance;
use circuit_breaker::CircuitBreaker;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

pub struct RoundRobin {
    name: String,
    healthy: Vec<AtomicBool>,
    active: Vec<AtomicUsize>,
    backends: Vec<String>,
    primary_count: usize,
    weights: Vec<u32>,
    balance: Balance,
    counter: AtomicUsize,
    timeout: Duration,
    circuit_breaker: Option<CircuitBreaker>,
}

impl RoundRobin {
    pub fn name(&self) -> &str {
        &self.name
    }

    #[cfg(test)]
    pub fn new(
        name: impl Into<String>,
        backends: Vec<String>,
        timeout_ms: u64,
        balance: Balance,
    ) -> Self {
        Self::new_with_circuit(name, backends, timeout_ms, balance, None)
    }

    #[cfg(test)]
    pub fn new_with_circuit(
        name: impl Into<String>,
        backends: Vec<String>,
        timeout_ms: u64,
        balance: Balance,
        circuit_breaker: Option<(u32, Duration)>,
    ) -> Self {
        Self::new_with_options(
            name,
            backends,
            Vec::new(),
            &HashMap::new(),
            timeout_ms,
            balance,
            circuit_breaker,
        )
    }

    pub fn new_with_options(
        name: impl Into<String>,
        backends: Vec<String>,
        backup_backends: Vec<String>,
        backend_weights: &HashMap<String, u32>,
        timeout_ms: u64,
        balance: Balance,
        circuit_breaker: Option<(u32, Duration)>,
    ) -> Self {
        let name = name.into();
        let primary_count = backends.len();
        let backends: Vec<String> = backends.into_iter().chain(backup_backends).collect();
        let weights = backends
            .iter()
            .map(|addr| *backend_weights.get(addr).unwrap_or(&1))
            .collect();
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
            primary_count,
            weights,
            balance,
            counter: AtomicUsize::new(0),
            timeout: Duration::from_millis(timeout_ms),
            circuit_breaker,
        }
    }

    pub fn reserve_available(self: &Arc<Self>) -> Option<(&str, BackendGuard)> {
        for index in self.candidate_indices(true) {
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

    fn candidate_indices(&self, use_circuit: bool) -> Vec<usize> {
        let turn = self.counter.fetch_add(1, Ordering::Relaxed);
        let available = |index: usize| {
            !use_circuit
                || self
                    .circuit_breaker
                    .as_ref()
                    .is_none_or(|breaker| breaker.is_available(index))
        };
        let healthy = |index: usize| self.healthy[index].load(Ordering::Relaxed);
        let mut primary: Vec<usize> = (0..self.primary_count)
            .filter(|&i| available(i) && healthy(i))
            .collect();
        let mut backup: Vec<usize> = (self.primary_count..self.backends.len())
            .filter(|&i| available(i) && healthy(i))
            .collect();
        if primary.is_empty() && backup.is_empty() {
            primary = (0..self.primary_count).filter(|&i| available(i)).collect();
            backup = (self.primary_count..self.backends.len())
                .filter(|&i| available(i))
                .collect();
        }
        self.order_candidates(&mut primary, turn);
        self.order_candidates(&mut backup, turn);
        primary.extend(backup);
        primary
    }

    fn order_candidates(&self, candidates: &mut [usize], turn: usize) {
        if candidates.is_empty() {
            return;
        }
        match self.balance {
            Balance::RoundRobin => {
                let total: u64 = candidates.iter().map(|&i| self.weights[i] as u64).sum();
                let mut ticket = turn as u64 % total;
                for position in 0..candidates.len() {
                    let weight = self.weights[candidates[position]] as u64;
                    if ticket < weight {
                        candidates.rotate_left(position);
                        break;
                    }
                    ticket -= weight;
                }
            }
            Balance::LeastConn => {
                candidates.rotate_left(turn % candidates.len());
                candidates.sort_by(|&a, &b| {
                    let left =
                        self.active[a].load(Ordering::Relaxed) as u128 * self.weights[b] as u128;
                    let right =
                        self.active[b].load(Ordering::Relaxed) as u128 * self.weights[a] as u128;
                    left.cmp(&right)
                });
            }
        }
    }
}
