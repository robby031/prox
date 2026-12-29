use anyhow::Result;
use prox::{Config, run, telemetry};

#[tokio::main]
async fn main() -> Result<()> {
    let _log_guard = telemetry::init();
    let cfg = Config::load("config.toml")?.config;

    run(cfg).await
}
