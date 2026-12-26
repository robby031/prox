use crate::lb::round_robin::RoundRobin;
use anyhow::Result;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::copy_bidirectional;
use tokio::net::TcpListener;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

pub async fn run(
    listen_addr: &str,
    lb: Arc<RoundRobin>,
    shutdown: CancellationToken,
) -> Result<()> {
    let listener = TcpListener::bind(listen_addr).await?;
    println!("L4 proxy running on {listen_addr}");
    let tracker = TaskTracker::new();

    loop {
        let accepted = tokio::select! {
            _ = shutdown.cancelled() => break,
            res = listener.accept() => res,
        };
        let (mut client, _) = match accepted {
            Ok(conn) => conn,
            Err(e) => {
                eprintln!("failed accept: {e}");
                sleep(Duration::from_millis(100)).await;
                continue;
            }
        };

        let lb = Arc::clone(&lb);
        tracker.spawn(async move {
            match lb.connect_next().await {
                Ok((addr, mut backend)) => {
                    println!("Connected to {addr}");
                    if let Err(e) = copy_bidirectional(&mut client, &mut backend).await {
                        println!("Error copying data: {e}");
                    }
                }
                Err(e) => eprintln!("{e}"),
            }
        });
    }

    drop(listener);
    tracker.close();
    if tokio::time::timeout(Duration::from_secs(10), tracker.wait())
        .await
        .is_err()
    {
        eprintln!("L4: time limit expired, remaining connections terminated");
    }
    Ok(())
}
