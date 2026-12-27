mod config;
mod lb;
mod proxy;
mod telemetry;

use crate::lb::health;
use anyhow::Result;
use config::Config;
use lb::round_robin::RoundRobin;
use proxy::proxy_l7::L7Router;
use std::sync::Arc;
use tokio::signal::unix::{SignalKind, signal};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<()> {
    telemetry::init();

    let cfg = Config::load("config.toml")?.config;

    let shutdown = CancellationToken::new();
    let mut sigterm = signal(SignalKind::terminate())?;
    let trigger = shutdown.clone();
    tokio::spawn(async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
        tracing::warn!("shutting down...");
        trigger.cancel();
    });

    let l4 = async {
        if let Some(l4) = cfg.l4 {
            let lb = Arc::new(RoundRobin::new("l4", l4.backends, l4.timeout_ms));

            health::spawn(Arc::clone(&lb));

            proxy::proxy_l4::run(&l4.listen_addr, lb, shutdown.clone()).await?;
        }
        anyhow::Ok(())
    };

    let l7 = async {
        if let Some(l7) = cfg.l7 {
            let secret = std::env::var("PROX_SECRET").ok().filter(|s| !s.is_empty());
            let fallback = Arc::new(RoundRobin::new("l7", l7.backends, l7.timeout_ms));

            health::spawn(Arc::clone(&fallback));

            let router = Arc::new(L7Router::new(
                l7.routes,
                fallback,
                l7.timeout_ms,
                l7.max_attempt,
                l7.headers,
                secret,
            )?);

            let tls = l7
                .tls
                .map(|t| proxy::proxy_l7::tls::load(&t.cert, &t.key))
                .transpose()?;

            proxy::proxy_l7::run(
                &l7.listen_addr,
                router,
                tls,
                shutdown.clone(),
                l7.max_connections,
            )
            .await?;
        }
        anyhow::Ok(())
    };

    tokio::try_join!(l4, l7)?;
    Ok(())
}
