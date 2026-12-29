use crate::server::AppState;
use crate::storage::StorageError;
use axum::{
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use dropsync_core::checksum::{compute_sha256_bytes, compute_sha256_file};
use dropsync_core::protocol::*;
use dropsync_core::state::SessionState;
use futures_util::StreamExt;
use std::sync::Arc;
use tracing::{error, info, warn};
use uuid::Uuid;

fn err_json(status: StatusCode, code: &str, msg: impl Into<String>) -> Response {
    (
        status,
        Json(ErrorResponse {
            code: code.to_string(),
            message: msg.into(),
        }),
    )
        .into_response()
}

pub async fn create_transfer_handler(
    State(app_state): State<Arc<AppState>>,
    Json(payload): Json<CreateTransferRequest>,
) -> Response {
    info!(
        "Creating transfer session for path: '{}', size: {} bytes",
        payload.relative_path, payload.size
    );

    if let Err(e) = app_state.storage.preflight_check(
        &payload.relative_path,
        payload.size,
        payload.conflict_policy,
    ) {
        return match e {
            StorageError::InsufficientStorage { required, available } => err_json(
                StatusCode::INSUFFICIENT_STORAGE,
                "INSUFFICIENT_STORAGE",
                format!("Need {} bytes, available: {}", required, available),
            ),
            StorageError::ConflictTargetExists => err_json(
                StatusCode::CONFLICT,
                "TARGET_EXISTS",
                "Target file already exists and conflict policy is Fail",
            ),
            StorageError::PathSecurity(p) => {
                err_json(StatusCode::BAD_REQUEST, "INVALID_PATH", p.to_string())
            }
            StorageError::Io(io) => err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "IO_ERROR",
                io.to_string(),
            ),
            StorageError::State(s) => err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "STATE_ERROR",
                s.to_string(),
            ),
        };
    }

    let transfer_id = Uuid::new_v4();
    let fsync_mode = app_state.config.get_fsync_mode();

    let state = SessionState::new(
        transfer_id,
        payload.relative_path,
        payload.size,
        payload.chunk_size,
        payload.file_sha256,
        payload.conflict_policy,
        fsync_mode,
    );

    if let Err(e) = app_state
        .storage
        .initialize_part_file(transfer_id, payload.size)
    {
        error!("Failed to initialize part file: {:?}", e);
        return err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INIT_PART_FAILED",
            e.to_string(),
        );
    }

    if let Err(e) = state.persist_atomic(app_state.storage.state_dir()) {
        error!("Failed to persist state: {:?}", e);
        let _ = app_state.storage.abort_transfer(transfer_id);
        return err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            "STATE_PERSIST_FAILED",
            e.to_string(),
        );
    }

    let response = TransferStateResponse {
        transfer_id,
        status: "in_progress".to_string(),
        total_chunks: state.total_chunks,
        chunk_size: state.chunk_size,
        committed_chunks: state.committed_bitmap.clone(),
        first_missing_chunk: state.first_missing_chunk(),
        next_offset: 0,
        bytes_committed: 0,
        total_size: state.total_size,
    };

    (StatusCode::CREATED, Json(response)).into_response()
}

pub async fn get_transfer_state_handler(
    State(app_state): State<Arc<AppState>>,
    Path(transfer_id): Path<Uuid>,
) -> Response {
    let state = match SessionState::load(app_state.storage.state_dir(), transfer_id) {
        Ok(s) => s,
        Err(_) => {
            return err_json(
                StatusCode::NOT_FOUND,
                "TRANSFER_NOT_FOUND",
                "Session does not exist",
            )
        }
    };

    let first_missing = state.first_missing_chunk();
    let next_offset = match first_missing {
        Some(idx) => (idx as u64) * state.chunk_size,
        None => state.total_size,
    };

    let response = TransferStateResponse {
        transfer_id,
        status: if state.is_all_committed() {
            "ready_to_finalize".to_string()
        } else {
            "in_progress".to_string()
        },
        total_chunks: state.total_chunks,
        chunk_size: state.chunk_size,
        committed_chunks: state.committed_bitmap.clone(),
        first_missing_chunk: first_missing,
        next_offset,
        bytes_committed: state.bytes_committed(),
        total_size: state.total_size,
    };

    (StatusCode::OK, Json(response)).into_response()
}

pub async fn put_chunk_handler(
    State(app_state): State<Arc<AppState>>,
    Path((transfer_id, chunk_index)): Path<(Uuid, usize)>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let mut state = match SessionState::load(app_state.storage.state_dir(), transfer_id) {
        Ok(s) => s,
        Err(_) => {
            return err_json(
                StatusCode::NOT_FOUND,
                "TRANSFER_NOT_FOUND",
                "Session does not exist",
            )
        }
    };

    if chunk_index >= state.total_chunks {
        return err_json(
            StatusCode::BAD_REQUEST,
            "CHUNK_OUT_OF_BOUNDS",
            format!("Chunk index {} >= total {}", chunk_index, state.total_chunks),
        );
    }

    let expected_offset = (chunk_index as u64) * state.chunk_size;

    let client_sha256 = match headers.get("X-Chunk-Sha256").and_then(|h| h.to_str().ok()) {
        Some(h) => h.to_lowercase(),
        None => {
            return err_json(
                StatusCode::BAD_REQUEST,
                "MISSING_HEADER",
                "Header X-Chunk-Sha256 is required",
            )
        }
    };

    if let Some(offset_hdr) = headers.get("X-Chunk-Offset").and_then(|h| h.to_str().ok()) {
        if let Ok(client_offset) = offset_hdr.parse::<u64>() {
            if client_offset != expected_offset {
                return err_json(
                    StatusCode::BAD_REQUEST,
                    "OFFSET_MISMATCH",
                    format!(
                        "X-Chunk-Offset {} does not match expected {}",
                        client_offset, expected_offset
                    ),
                );
            }
        }
    }

    if state.is_chunk_committed(chunk_index) {
        if let Some(committed_hash) = state.get_chunk_hash(chunk_index) {
            if committed_hash.eq_ignore_ascii_case(&client_sha256) {
                return (
                    StatusCode::OK,
                    Json(ChunkCommitResponse {
                        chunk_index,
                        committed: true,
                        bytes_written: 0,
                    }),
                )
                    .into_response();
            } else {
                return err_json(
                    StatusCode::CONFLICT,
                    "CHUNK_HASH_CONFLICT",
                    "Chunk already committed with a different hash",
                );
            }
        }
    }

    let mut stream = body.into_data_stream();
    let mut chunk_bytes = Vec::with_capacity(state.chunk_size as usize);

    while let Some(chunk_res) = stream.next().await {
        match chunk_res {
            Ok(bytes) => {
                chunk_bytes.extend_from_slice(&bytes);
                if chunk_bytes.len() as u64 > state.chunk_size {
                    return err_json(
                        StatusCode::PRECONDITION_FAILED,
                        "CHUNK_TOO_LARGE",
                        "Chunk payload exceeded configured chunk_size",
                    );
                }
            }
            Err(e) => {
                return err_json(
                    StatusCode::BAD_REQUEST,
                    "STREAM_READ_ERROR",
                    e.to_string(),
                );
            }
        }
    }

    let actual_sha256 = compute_sha256_bytes(&chunk_bytes);
    if !actual_sha256.eq_ignore_ascii_case(&client_sha256) {
        warn!(
            "Chunk {} SHA-256 mismatch: client={}, actual={}",
            chunk_index, client_sha256, actual_sha256
        );
        return err_json(
            StatusCode::PRECONDITION_FAILED,
            "CHUNK_CHECKSUM_MISMATCH",
            format!(
                "Calculated hash {} != provided {}",
                actual_sha256, client_sha256
            ),
        );
    }

    let bytes_len = chunk_bytes.len() as u64;

    if let Err(e) = app_state.storage.write_chunk(
        transfer_id,
        expected_offset,
        &chunk_bytes,
        state.fsync_mode,
    ) {
        error!("Write chunk {} failed: {:?}", chunk_index, e);
        return err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            "CHUNK_WRITE_FAILED",
            e.to_string(),
        );
    }

    state.mark_chunk_committed(chunk_index, actual_sha256);
    if let Err(e) = state.persist_atomic(app_state.storage.state_dir()) {
        error!("Persist state after chunk {} failed: {:?}", chunk_index, e);
        return err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            "STATE_PERSIST_FAILED",
            e.to_string(),
        );
    }

    (
        StatusCode::OK,
        Json(ChunkCommitResponse {
            chunk_index,
            committed: true,
            bytes_written: bytes_len,
        }),
    )
        .into_response()
}

pub async fn finalize_transfer_handler(
    State(app_state): State<Arc<AppState>>,
    Path(transfer_id): Path<Uuid>,
) -> Response {
    let state = match SessionState::load(app_state.storage.state_dir(), transfer_id) {
        Ok(s) => s,
        Err(_) => {
            return err_json(
                StatusCode::NOT_FOUND,
                "TRANSFER_NOT_FOUND",
                "Session does not exist",
            )
        }
    };

    if !state.is_all_committed() {
        return err_json(
            StatusCode::BAD_REQUEST,
            "INCOMPLETE_CHUNKS",
            format!(
                "Cannot finalize: missing chunk {:?}",
                state.first_missing_chunk()
            ),
        );
    }

    let part_path = app_state.storage.part_file_path(transfer_id);

    let actual_file_sha256 = match compute_sha256_file(&part_path) {
        Ok(h) => h,
        Err(e) => {
            return err_json(
                StatusCode::INTERNAL_SERVER_ERROR,
                "HASH_CALC_FAILED",
                e.to_string(),
            )
        }
    };

    if !actual_file_sha256.eq_ignore_ascii_case(&state.file_sha256) {
        error!(
            "Whole-file SHA-256 verification failed for session {}: expected {}, actual {}",
            transfer_id, state.file_sha256, actual_file_sha256
        );
        return err_json(
            StatusCode::UNPROCESSABLE_ENTITY,
            "WHOLE_FILE_CHECKSUM_MISMATCH",
            format!(
                "Whole-file SHA-256 mismatch. Expected {}, calculated {}",
                state.file_sha256, actual_file_sha256
            ),
        );
    }

    match app_state.storage.finalize_transfer(&state) {
        Ok(final_path) => {
            info!(
                "Transfer {} finalized successfully to {:?}",
                transfer_id, final_path
            );
            (
                StatusCode::OK,
                Json(FinalizeResponse {
                    transfer_id,
                    status: "completed".to_string(),
                    final_path: final_path.to_string_lossy().to_string(),
                    total_bytes: state.total_size,
                }),
            )
                .into_response()
        }
        Err(e) => err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            "FINALIZE_FAILED",
            e.to_string(),
        ),
    }
}

pub async fn abort_transfer_handler(
    State(app_state): State<Arc<AppState>>,
    Path(transfer_id): Path<Uuid>,
) -> Response {
    if let Err(e) = app_state.storage.abort_transfer(transfer_id) {
        return err_json(
            StatusCode::INTERNAL_SERVER_ERROR,
            "ABORT_FAILED",
            e.to_string(),
        );
    }

    (
        StatusCode::OK,
        Json(AbortResponse {
            transfer_id,
            status: "aborted".to_string(),
        }),
    )
        .into_response()
}
