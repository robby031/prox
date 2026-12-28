use crate::lb::round_robin::RoundRobin;
use std::sync::Arc;
use std::time::Duration;

pub fn spawn(lb: Arc<RoundRobin>, interval_health: u64) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(interval_health));
        loop {
            tick.tick().await;
            lb.check().await;
        }
    })
}
