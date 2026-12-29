use crate::{
    config::AppConfig,
    storage::{StorageError, StorageManager},
};
use axum::{
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, Path, State},
    http::{header, HeaderMap, Request, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
    Json, Router,
};
use dropsync_core::{
    ConflictPolicy, TransferMetadata, TransferStatus, DEFAULT_CHUNK_SIZE, MAX_CHUNK_SIZE,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{net::SocketAddr, sync::Arc};
use tokio::sync::Mutex;
use tracing::info;
use uuid::Uuid;

#[derive(Clone)]
pub struct ServerState {
    storage: Arc<StorageManager>,
    request_gate: Arc<Mutex<()>>,
}

#[derive(Debug, Deserialize)]
struct CreateTransferRequest {
    relative_path: String,
    size: u64,
    #[serde(default = "default_chunk_size")]
    chunk_size: u32,
    file_sha256: String,
    conflict_policy: ConflictPolicy,
}

#[derive(Debug, Serialize)]
struct CreateTransferResponse {
    transfer_id: Uuid,
    chunk_size: u32,
    total_chunks: u64,
    status: &'static str,
}

#[derive(Debug, Serialize)]
struct TransferStateResponse {
    transfer_id: Uuid,
    status: TransferStatus,
    size: u64,
    chunk_size: u32,
    total_chunks: u64,
    committed_chunks: Vec<bool>,
    resume_offset: u64,
}

#[derive(Debug, Serialize)]
struct FinalizeResponse {
    transfer_id: Uuid,
    status: &'static str,
    file_sha256: String,
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    message: String,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.message }))).into_response()
    }
}

impl From<StorageError> for ApiError {
    fn from(error: StorageError) -> Self {
        let status = match error {
            StorageError::MissingTransfer => StatusCode::NOT_FOUND,
            StorageError::Conflict
            | StorageError::ChunkConflict
            | StorageError::ChunkHashMismatch => StatusCode::CONFLICT,
            StorageError::InsufficientSpace { .. } => StatusCode::INSUFFICIENT_STORAGE,
            StorageError::Core(
                dropsync_core::DropSyncError::InvalidPath
                | dropsync_core::DropSyncError::InvalidHash
                | dropsync_core::DropSyncError::InvalidFileSize
                | dropsync_core::DropSyncError::InvalidChunkSize
                | dropsync_core::DropSyncError::InvalidChunkIndex
                | dropsync_core::DropSyncError::InvalidChunkLength,
            ) => StatusCode::BAD_REQUEST,
            StorageError::Core(_) => StatusCode::UNPROCESSABLE_ENTITY,
            StorageError::CorruptTransfer => StatusCode::UNPROCESSABLE_ENTITY,
            StorageError::Json(_) => StatusCode::INTERNAL_SERVER_ERROR,
            StorageError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self {
            status,
            message: error.to_string(),
        }
    }
}

impl ApiError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    fn unauthorized() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            message: "A valid bearer token is required".into(),
        }
    }
}

fn default_chunk_size() -> u32 {
    DEFAULT_CHUNK_SIZE
}

pub fn app(storage: Arc<StorageManager>, auth_token: String) -> Router {
    let state = ServerState {
        storage,
        request_gate: Arc::new(Mutex::new(())),
    };

    Router::new()
        .route("/v1/transfers", post(create_transfer))
        .route(
            "/v1/transfers/:id",
            get(get_transfer).delete(abort_transfer),
        )
        .route("/v1/transfers/:id/chunks/:index", put(upload_chunk))
        .route("/v1/transfers/:id/finalize", post(finalize_transfer))
        .layer(DefaultBodyLimit::max(MAX_CHUNK_SIZE as usize))
        .layer(middleware::from_fn_with_state(
            Arc::<str>::from(auth_token),
            authenticate,
        ))
        .with_state(state)
}

pub async fn serve(config: AppConfig) -> Result<(), Box<dyn std::error::Error>> {
    if config.auth_token.trim().is_empty() {
        return Err("DROPSYNC_AUTH_TOKEN must not be empty".into());
    }
    let storage = Arc::new(StorageManager::new(config.data_dir)?);
    let address: SocketAddr = config.bind.parse()?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    info!(%address, "DropSync receiver listening");
    axum::serve(listener, app(storage, config.auth_token))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

async fn authenticate(
    State(auth_token): State<Arc<str>>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let valid = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value == format!("Bearer {auth_token}"));
    if valid {
        next.run(request).await
    } else {
        ApiError::unauthorized().into_response()
    }
}

async fn create_transfer(
    State(state): State<ServerState>,
    Json(request): Json<CreateTransferRequest>,
) -> Result<Json<CreateTransferResponse>, ApiError> {
    let _guard = state.request_gate.lock().await;
    let metadata = TransferMetadata::new(
        request.relative_path.clone(),
        request.size,
        request.chunk_size,
        request.file_sha256,
        request.conflict_policy,
    )
    .map_err(StorageError::from)?;
    if request.conflict_policy == ConflictPolicy::Skip
        && state.storage.destination_exists(&request.relative_path)?
    {
        return Ok(Json(CreateTransferResponse {
            transfer_id: Uuid::nil(),
            chunk_size: request.chunk_size,
            total_chunks: 0,
            status: "skipped",
        }));
    }
    let transfer = state.storage.create_metadata(metadata)?;
    let metadata = transfer.metadata;
    Ok(Json(CreateTransferResponse {
        transfer_id: metadata.transfer_id,
        chunk_size: metadata.chunk_size,
        total_chunks: metadata.total_chunks,
        status: "active",
    }))
}

async fn get_transfer(
    State(state): State<ServerState>,
    Path(id): Path<Uuid>,
) -> Result<Json<TransferStateResponse>, ApiError> {
    let _guard = state.request_gate.lock().await;
    let transfer = state.storage.load(id)?;
    let committed_chunks = state.storage.committed_chunks(&transfer);
    let first_missing = committed_chunks
        .iter()
        .position(|committed| !committed)
        .unwrap_or(committed_chunks.len()) as u64;
    let resume_offset = if first_missing == transfer.metadata.total_chunks {
        transfer.metadata.size
    } else {
        transfer
            .metadata
            .chunk_offset(first_missing)
            .map_err(StorageError::from)?
    };
    Ok(Json(TransferStateResponse {
        transfer_id: id,
        status: transfer.metadata.status,
        size: transfer.metadata.size,
        chunk_size: transfer.metadata.chunk_size,
        total_chunks: transfer.metadata.total_chunks,
        committed_chunks,
        resume_offset,
    }))
}

async fn upload_chunk(
    State(state): State<ServerState>,
    headers: HeaderMap,
    Path((id, index)): Path<(Uuid, u64)>,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    let _guard = state.request_gate.lock().await;
    let mut transfer = state.storage.load(id)?;
    let sha256 = headers
        .get("X-Chunk-Sha256")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| ApiError::bad_request("X-Chunk-Sha256 is required"))?;
    let offset = headers
        .get("X-Chunk-Offset")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| ApiError::bad_request("X-Chunk-Offset is required"))?
        .parse::<u64>()
        .map_err(|_| ApiError::bad_request("X-Chunk-Offset must be an unsigned integer"))?;

    state
        .storage
        .write_chunk(&mut transfer, index, offset, &body, sha256)?;
    Ok(StatusCode::OK)
}

async fn finalize_transfer(
    State(state): State<ServerState>,
    Path(id): Path<Uuid>,
) -> Result<Json<FinalizeResponse>, ApiError> {
    let _guard = state.request_gate.lock().await;
    let mut transfer = state.storage.load(id)?;
    let file_sha256 = state.storage.finalize(&mut transfer)?;
    Ok(Json(FinalizeResponse {
        transfer_id: id,
        status: "completed",
        file_sha256,
    }))
}

async fn abort_transfer(
    State(state): State<ServerState>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let _guard = state.request_gate.lock().await;
    state.storage.abort(id)?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::{Method, Request},
    };
    use dropsync_core::sha256_bytes;
    use serde_json::Value;
    use tempfile::tempdir;
    use tower::ServiceExt;

    #[tokio::test]
    async fn authenticated_transfer_accepts_and_finalizes_a_chunk() {
        let temp = tempdir().unwrap();
        let storage = Arc::new(StorageManager::new(temp.path().to_path_buf()).unwrap());
        let app = app(storage, "test-token".into());
        let payload = b"resumable transfer";
        let request = json!({
            "relative_path": "folder/file.bin",
            "size": payload.len(),
            "chunk_size": 8,
            "file_sha256": sha256_bytes(payload),
            "conflict_policy": "fail"
        });

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/transfers")
                    .header(header::AUTHORIZATION, "Bearer test-token")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(request.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let created: Value = serde_json::from_slice(&bytes).unwrap();
        let id = created["transfer_id"].as_str().unwrap();

        for (index, chunk) in payload.chunks(8).enumerate() {
            let offset = index * 8;
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::PUT)
                        .uri(format!("/v1/transfers/{id}/chunks/{index}"))
                        .header(header::AUTHORIZATION, "Bearer test-token")
                        .header("X-Chunk-Sha256", sha256_bytes(chunk))
                        .header("X-Chunk-Offset", offset.to_string())
                        .body(Body::from(chunk.to_vec()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/v1/transfers/{id}"))
                    .header(header::AUTHORIZATION, "Bearer test-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let transfer_state: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            transfer_state["committed_chunks"],
            json!([true, true, true])
        );

        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/v1/transfers/{id}/finalize"))
                    .header(header::AUTHORIZATION, "Bearer test-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            std::fs::read(temp.path().join("folder/file.bin")).unwrap(),
            payload
        );
    }

    #[tokio::test]
    async fn rejects_requests_without_a_valid_bearer_token() {
        let temp = tempdir().unwrap();
        let storage = Arc::new(StorageManager::new(temp.path().to_path_buf()).unwrap());
        let app = app(storage, "test-token".into());
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/transfers")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
}
