use clap::{Parser, ValueEnum};
use dropsync_core::{ConflictPolicy, DEFAULT_CHUNK_SIZE};
use dropsyncd::{client::DropSyncClient, scanner::scan_target_path};
use std::path::PathBuf;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Policy {
    Fail,
    Overwrite,
    Rename,
    Skip,
}

impl From<Policy> for ConflictPolicy {
    fn from(value: Policy) -> Self {
        match value {
            Policy::Fail => Self::Fail,
            Policy::Overwrite => Self::Overwrite,
            Policy::Rename => Self::Rename,
            Policy::Skip => Self::Skip,
        }
    }
}

#[derive(Debug, Parser)]
#[command(name = "dropsync", about = "Send files to a DropSync receiver")]
struct Args {
    #[arg(long, default_value = "http://127.0.0.1:5242")]
    remote: String,

    #[arg(long)]
    path: PathBuf,

    #[arg(long, env = "DROPSYNC_AUTH_TOKEN")]
    auth_token: String,

    #[arg(long, default_value_t = DEFAULT_CHUNK_SIZE)]
    chunk_size: u32,

    #[arg(long, value_enum, default_value_t = Policy::Overwrite)]
    conflict_policy: Policy,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| "dropsync=info".into()),
        )
        .init();
    let args = Args::parse();
    let files = match scan_target_path(&args.path) {
        Ok(files) => files,
        Err(error) => {
            error!(%error, "Could not scan input path");
            return Err(error.into());
        }
    };
    info!(count = files.len(), "Files queued for transfer");
    let client =
        DropSyncClient::new(args.remote, args.auth_token)?.with_chunk_size(args.chunk_size);
    let policy = args.conflict_policy.into();

    for (index, file) in files.iter().enumerate() {
        info!(
            position = index + 1,
            total = files.len(),
            path = %file.relative_path,
            bytes = file.size,
            "Transferring file"
        );
        client.send_file(file, policy).await?;
    }
    Ok(())
}
