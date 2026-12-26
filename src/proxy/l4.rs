use crate::lb::round_robin::RoundRobin;
use anyhow::Result;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::copy_bidirectional;
use tokio::net::TcpListener;
use tokio::time::sleep;

pub async fn run(listen_addr: &str, lb: Arc<RoundRobin>) -> Result<()> {
    let listener = TcpListener::bind(listen_addr).await?;
    println!("L4 proxy running on {listen_addr}");

    loop {
        let (mut client, _) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                eprintln!("failed accept: {e}");
                sleep(Duration::from_millis(100)).await;
                continue;
            }
        };

        let lb = Arc::clone(&lb);

        tokio::spawn(async move {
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
}
