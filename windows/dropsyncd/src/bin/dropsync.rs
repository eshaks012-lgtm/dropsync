use clap::Parser;
use dropsync_core::protocol::ConflictPolicy;
use dropsyncd_lib::client::DropSyncClient;
use dropsyncd_lib::scanner::scan_target_path;
use std::path::PathBuf;
use tracing::{error, info};

#[derive(Parser, Debug)]
#[command(name = "dropsync", about = "DropSync Resumable File/Folder Sender Client")]
struct CliArgs {
    #[arg(short, long, default_value = "http://127.0.0.1:5242")]
    remote: String,

    #[arg(short, long)]
    path: PathBuf,

    #[arg(long, default_value_t = 8388608)]
    chunk_size: u64,

    #[arg(long, default_value = "overwrite")]
    conflict_policy: String,

    #[arg(long, env = "DROPSYNC_AUTH_TOKEN")]
    auth_token: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "dropsync=info".into()),
        )
        .init();

    let args = CliArgs::parse();

    let policy = match args.conflict_policy.to_lowercase().as_str() {
        "fail" => ConflictPolicy::Fail,
        "rename" => ConflictPolicy::Rename,
        "skip" => ConflictPolicy::Skip,
        _ => ConflictPolicy::Overwrite,
    };

    info!("Scanning target path: {:?}", args.path);
    let files = match scan_target_path(&args.path) {
        Ok(f) => f,
        Err(e) => {
            error!("Failed to scan target path: {:?}", e);
            std::process::exit(1);
        }
    };

    info!("Found {} file(s) to transfer.", files.len());
    let client = DropSyncClient::new(args.remote, args.auth_token);

    for (idx, file) in files.iter().enumerate() {
        info!(
            "[{}/{}] Preparing transfer for '{}' ({:.2} MB)",
            idx + 1,
            files.len(),
            file.relative_path,
            file.size as f64 / (1024.0 * 1024.0)
        );

        if let Err(e) = client.send_file(file, args.chunk_size, policy).await {
            error!("Failed to transfer '{}': {}", file.relative_path, e);
            std::process::exit(1);
        }
    }

    Ok(())
}
