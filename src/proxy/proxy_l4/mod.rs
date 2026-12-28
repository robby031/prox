use crate::lb::round_robin::RoundRobin;
use anyhow::Result;
use arc_swap::ArcSwap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::copy_bidirectional;
use tokio::net::TcpListener;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(100);

pub async fn run(
    listen_addr: &str,
    lb: Arc<ArcSwap<RoundRobin>>,
    shutdown: CancellationToken,
    graceful_shutdown_timeout_sec: u64,
) -> Result<()> {
    let listener = TcpListener::bind(listen_addr).await?;
    tracing::info!("L4 proxy running on {listen_addr}");
    let tracker = TaskTracker::new();

    loop {
        let accepted = tokio::select! {
            _ = shutdown.cancelled() => break,
            res = listener.accept() => res,
        };
        let (mut client, _) = match accepted {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!("failed accept: {e}");
                sleep(ACCEPT_RETRY_DELAY).await;
                continue;
            }
        };

        let lb = lb.load_full();
        tracker.spawn(async move {
            match lb.connect_next().await {
                Ok((addr, mut backend, _guard)) => {
                    metrics::counter!("prox_l4_connections_total", "pool" => lb.name().to_string(), "status" => "connected").increment(1);
                    tracing::info!("Connected to {addr}");
                    if let Err(e) = copy_bidirectional(&mut client, &mut backend).await {
                        tracing::warn!("Error copying data: {e}");
                    }
                }
                Err(e) => {
                    metrics::counter!("prox_l4_connections_total", "pool" => lb.name().to_string(), "status" => "failed").increment(1);
                    tracing::warn!("{e}");
                }
            }
        });
    }

    drop(listener);
    tracker.close();
    if tokio::time::timeout(
        Duration::from_secs(graceful_shutdown_timeout_sec),
        tracker.wait(),
    )
    .await
    .is_err()
    {
        tracing::warn!("L4: time limit expired, remaining connections terminated");
    }
    Ok(())
}
