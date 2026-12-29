use anyhow::Result;
use clap::Parser;
use prox::{Cli, Config, check, run, telemetry};

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let _log_guard = telemetry::init();
    let cfg = Config::load(&cli.config)?.config;

    if cli.check {
        check(&cfg)?;
        return Ok(());
    }

    run(cfg, cli.config).await
}
