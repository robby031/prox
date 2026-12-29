use clap::Parser;
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(name = "prox", version, about = "L4/L7 proxy")]
pub struct Cli {
    #[arg(short, long, value_name = "PATH", default_value = "config.toml")]
    pub config: PathBuf,

    #[arg(long)]
    pub check: bool,
}
