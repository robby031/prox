use super::RoundRobin;
use std::future::Future;
use std::sync::atomic::Ordering;
use tokio::net::TcpStream;
use tokio::time::timeout;

impl RoundRobin {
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

    pub fn mark_down(&self, addr: &str) {
        for (backend, healthy) in self.backends.iter().zip(&self.healthy) {
            if backend == addr && healthy.swap(false, Ordering::Relaxed) {
                metrics::gauge!("prox_backend_up", "pool" => self.name.clone(), "backend" => backend.clone())
                    .set(0.0);
                tracing::warn!("{} Backend {addr} DOWN", self.name.to_uppercase());
            }
        }
    }
}
