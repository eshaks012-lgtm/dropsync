use clap::Parser;
use dropsyncd::{config::AppConfig, server};
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "dropsyncd", about = "DropSync resumable transfer receiver")]
struct Args {
    #[arg(long, default_value = "0.0.0.0:5242")]
    bind: String,

    #[arg(long, default_value = "DropSync")]
    data_dir: PathBuf,

    #[arg(long, env = "DROPSYNC_AUTH_TOKEN")]
    auth_token: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| "dropsyncd=info".into()),
        )
        .init();
    let args = Args::parse();
    server::serve(AppConfig::new(args.bind, args.data_dir, args.auth_token)).await
}
