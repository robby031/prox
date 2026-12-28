use super::{BackendGuard, RoundRobin};
use anyhow::{Result, anyhow};
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::time::timeout;

impl RoundRobin {
    pub async fn connect_next(self: &Arc<Self>) -> Result<(String, TcpStream, BackendGuard)> {
        for idx in self.candidate_indices(false) {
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
