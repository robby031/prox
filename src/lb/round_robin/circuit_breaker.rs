use super::RoundRobin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

pub(super) struct CircuitBreaker {
    pub(super) failure_threshold: u32,
    pub(super) cooldown: Duration,
    pub(super) backends: Vec<BackendCircuitState>,
}

pub(super) struct BackendCircuitState {
    pub(super) consecutive_failures: AtomicU32,
    pub(super) state: Mutex<CircuitState>,
}

pub(super) struct CircuitState {
    pub(super) opened_at: Option<Instant>,
    pub(super) probe_in_flight: bool,
}

impl CircuitBreaker {
    pub(super) fn new(failure_threshold: u32, cooldown: Duration, backend_count: usize) -> Self {
        Self {
            failure_threshold,
            cooldown,
            backends: (0..backend_count)
                .map(|_| BackendCircuitState {
                    consecutive_failures: AtomicU32::new(0),
                    state: Mutex::new(CircuitState {
                        opened_at: None,
                        probe_in_flight: false,
                    }),
                })
                .collect(),
        }
    }

    pub(super) fn is_available(&self, index: usize) -> bool {
        let state = self.backends[index].state.lock().unwrap();
        !state.probe_in_flight
            && state
                .opened_at
                .is_none_or(|opened_at| opened_at.elapsed() >= self.cooldown)
    }

    pub(super) fn try_reserve(&self, index: usize) -> Option<bool> {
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

    pub(super) fn record_success(
        &self,
        index: usize,
        pool_name: &str,
        backend_addr: &str,
        probe: bool,
    ) {
        let backend = &self.backends[index];
        let mut state = backend.state.lock().unwrap();
        if state.opened_at.is_some() && !probe {
            return;
        }
        backend.consecutive_failures.store(0, Ordering::Relaxed);
        state.probe_in_flight = false;
        if state.opened_at.take().is_some() {
            tracing::info!(
                "{} Backend {} circuit closed",
                pool_name.to_uppercase(),
                backend_addr
            );
        }
    }

    pub(super) fn record_failure(
        &self,
        index: usize,
        pool_name: &str,
        backend_addr: &str,
        probe: bool,
    ) {
        let backend = &self.backends[index];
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
        if failures >= self.failure_threshold || probe {
            if !state
                .opened_at
                .is_some_and(|opened_at| opened_at.elapsed() < self.cooldown)
            {
                tracing::warn!(
                    "{} Backend {} circuit open for {:?}",
                    pool_name.to_uppercase(),
                    backend_addr,
                    self.cooldown
                );
            }
            state.opened_at = Some(Instant::now());
            state.probe_in_flight = false;
        }
    }
}

impl RoundRobin {
    pub(super) fn record_success(&self, index: usize, probe: bool) {
        if let Some(breaker) = &self.circuit_breaker {
            breaker.record_success(index, &self.name, &self.backends[index], probe);
        }
    }

    pub(super) fn record_failure(&self, index: usize, probe: bool) {
        if let Some(breaker) = &self.circuit_breaker {
            breaker.record_failure(index, &self.name, &self.backends[index], probe);
        }
    }
}
