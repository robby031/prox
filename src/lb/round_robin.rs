use anyhow::{Result, anyhow};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;

pub struct RoundRobin {
    backends: Vec<String>,
    counter: AtomicUsize,
    timeout: Duration,
}

impl RoundRobin {
    pub fn new(backends: Vec<String>, timeout_ms: u64) -> Self {
        Self {
            backends,
            counter: AtomicUsize::new(0),
            timeout: Duration::from_millis(timeout_ms),
        }
    }

    pub async fn connect_next(&self) -> Result<(String, TcpStream)> {
        let start_idx = self.counter.fetch_add(1, Ordering::Relaxed) % self.backends.len();

        for i in 0..self.backends.len() {
            let idx = (start_idx + i) % self.backends.len();
            let addr = &self.backends[idx];

            match timeout(self.timeout, TcpStream::connect(addr)).await {
                Ok(Ok(stream)) => {
                    return Ok((addr.clone(), stream));
                }
                Ok(Err(e)) => eprintln!("Backend {addr} offline: {e}"),
                Err(_) => eprintln!("Backend {addr} timeout ({:?})", self.timeout),
            }
        }

        Err(anyhow!("Your all backend offline"))
    }
}
