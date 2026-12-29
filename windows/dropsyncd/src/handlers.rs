use crate::{server::ServerState, storage::StorageError};
use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use dropsync_core::{ConflictPolicy, TransferMetadata, TransferStatus, DEFAULT_CHUNK_SIZE};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
pub(crate) struct CreateTransferRequest {
    relative_path: String,
    size: u64,
    #[serde(default = "default_chunk_size")]
    chunk_size: u32,
    file_sha256: String,
    conflict_policy: ConflictPolicy,
}

#[derive(Debug, Serialize)]
pub(crate) struct CreateTransferResponse {
    transfer_id: Uuid,
    chunk_size: u32,
    total_chunks: u64,
    status: &'static str,
}

#[derive(Debug, Serialize)]
pub(crate) struct TransferStateResponse {
    transfer_id: Uuid,
    status: TransferStatus,
    size: u64,
    chunk_size: u32,
    total_chunks: u64,
    committed_chunks: Vec<bool>,
    resume_offset: u64,
}

#[derive(Debug, Serialize)]
pub(crate) struct FinalizeResponse {
    transfer_id: Uuid,
    status: &'static str,
    file_sha256: String,
}

#[derive(Debug)]
pub(crate) struct ApiError {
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
            StorageError::Core(_) | StorageError::CorruptTransfer => {
                StatusCode::UNPROCESSABLE_ENTITY
            }
            StorageError::Json(_) | StorageError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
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

    pub(crate) fn unauthorized() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            message: "A valid bearer token is required".into(),
        }
    }
}

fn default_chunk_size() -> u32 {
    DEFAULT_CHUNK_SIZE
}

pub(crate) async fn create_transfer(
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

pub(crate) async fn get_transfer(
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

pub(crate) async fn upload_chunk(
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

pub(crate) async fn finalize_transfer(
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

pub(crate) async fn abort_transfer(
    State(state): State<ServerState>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    let _guard = state.request_gate.lock().await;
    state.storage.abort(id)?;
    Ok(StatusCode::NO_CONTENT)
}
