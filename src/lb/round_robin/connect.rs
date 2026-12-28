use super::{BackendGuard, RoundRobin};
use crate::lb::Balance;
use anyhow::{Result, anyhow};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::net::TcpStream;
use tokio::time::timeout;

impl RoundRobin {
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
