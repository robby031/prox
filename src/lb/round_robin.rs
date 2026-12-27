use anyhow::{Result, anyhow};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;

pub struct RoundRobin {
    name: String,
    healthy: Vec<AtomicBool>,
    backends: Vec<String>,
    counter: AtomicUsize,
    timeout: Duration,
}

impl RoundRobin {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn new(name: impl Into<String>, backends: Vec<String>, timeout_ms: u64) -> Self {
        let name = name.into();
        for addr in &backends {
            metrics::gauge!("prox_backend_up", "pool" => name.clone(), "backend" => addr.clone())
                .set(1.0);
        }
        Self {
            name,
            healthy: backends.iter().map(|_| AtomicBool::new(true)).collect(),
            backends,
            counter: AtomicUsize::new(0),
            timeout: Duration::from_millis(timeout_ms),
        }
    }

    pub async fn check(&self) {
        for (addr, healthy) in self.backends.iter().zip(&self.healthy) {
            let up = matches!(
                timeout(self.timeout, TcpStream::connect(addr)).await,
                Ok(Ok(_))
            );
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

    pub fn pick(&self) -> &str {
        let len = self.backends.len();
        let start = self.counter.fetch_add(1, Ordering::Relaxed) % len;
        let idx = (0..len)
            .map(|i| (start + i) % len)
            .find(|&i| self.healthy[i].load(Ordering::Relaxed))
            .unwrap_or(start);
        &self.backends[idx]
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

    pub async fn connect_next(&self) -> Result<(String, TcpStream)> {
        let start_idx = self.counter.fetch_add(1, Ordering::Relaxed) % self.backends.len();

        let all_down = self.healthy.iter().all(|h| !h.load(Ordering::Relaxed));

        for i in 0..self.backends.len() {
            let idx = (start_idx + i) % self.backends.len();

            if !all_down && !self.healthy[idx].load(Ordering::Relaxed) {
                continue;
            }

            let addr = &self.backends[idx];

            match timeout(self.timeout, TcpStream::connect(addr)).await {
                Ok(Ok(stream)) => {
                    return Ok((addr.clone(), stream));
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

    fn lb() -> RoundRobin {
        RoundRobin::new("test", vec!["a:1".into(), "b:2".into()], 100)
    }

    #[test]
    fn pick_turns() {
        let lb = lb();
        assert_eq!(lb.pick(), "a:1");
        assert_eq!(lb.pick(), "b:2");
        assert_eq!(lb.pick(), "a:1");
    }

    #[test]
    fn pick_skip_down() {
        let lb = lb();
        lb.mark_down("a:1");
        assert_eq!(lb.pick(), "b:2");
        assert_eq!(lb.pick(), "b:2");
    }
}
