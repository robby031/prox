use crate::lb::round_robin::RoundRobin;
use std::sync::Arc;
use std::time::Duration;

pub fn spawn(lb: Arc<RoundRobin>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        loop {
            tick.tick().await;
            lb.check().await;
        }
    })
}
