mod config;
mod handlers;
mod server;
mod storage;

use clap::Parser;
use config::AppConfig;
use server::{create_router, AppState};
use storage::StorageManager;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::info;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "dropsyncd=info,tower_http=info".into()),
        )
        .init();

    let config = AppConfig::parse();

    info!("Starting DropSync Daemon (dropsyncd)...");
    let storage = StorageManager::new(
        config.storage_dir.clone(),
        config.staging_dir.clone(),
        config.state_dir.clone(),
    )?;

    let app_state = Arc::new(AppState { config: config.clone(), storage });
    let app = create_router(app_state);

    let addr: SocketAddr = format!("{}:{}", config.host, config.port).parse()?;
    info!("Listening on http://{}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}
