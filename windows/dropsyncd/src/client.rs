use crate::progress::TransferProgressTracker;
use crate::scanner::ScannedFile;
use dropsync_core::checksum::{compute_sha256_bytes, compute_sha256_file};
use dropsync_core::protocol::*;
use reqwest::{Client, StatusCode};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::time::Duration;
use thiserror::Error;
use tracing::{info, warn};
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("HTTP request error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Server returned error: {code} - {message}")]
    ServerError { code: String, message: String },
    #[error("Transfer final checksum failed or unprocessable: {0}")]
    FinalizeError(String),
    #[error("Maximum retries ({0}) exceeded for chunk {1}")]
    MaxRetriesExceeded(u32, usize),
}

pub struct DropSyncClient {
    client: Client,
    server_base_url: String,
    auth_token: Option<String>,
    max_retries: u32,
}

impl DropSyncClient {
    pub fn new(server_base_url: String, auth_token: Option<String>) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(5)
            .build()
            .unwrap_or_default();

        Self {
            client,
            server_base_url: server_base_url.trim_end_matches('/').to_string(),
            auth_token,
            max_retries: 5,
        }
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(ref token) = self.auth_token {
            req.header("Authorization", format!("Bearer {}", token))
        } else {
            req
        }
    }

    pub async fn create_session(
        &self,
        relative_path: &str,
        size: u64,
        chunk_size: u64,
        file_sha256: &str,
        conflict_policy: ConflictPolicy,
    ) -> Result<TransferStateResponse, ClientError> {
        let url = format!("{}/v1/transfers", self.server_base_url);
        let req_payload = CreateTransferRequest {
            relative_path: relative_path.to_string(),
            size,
            chunk_size,
            file_sha256: file_sha256.to_string(),
            conflict_policy,
        };

        let req = self.apply_auth(self.client.post(&url).json(&req_payload));
        let resp = req.send().await?;

        if !resp.status().is_success() {
            let err_body: ErrorResponse = resp.json().await.unwrap_or(ErrorResponse {
                code: "UNKNOWN_ERROR".to_string(),
                message: "Failed to create session".to_string(),
            });
            return Err(ClientError::ServerError {
                code: err_body.code,
                message: err_body.message,
            });
        }

        let state = resp.json::<TransferStateResponse>().await?;
        Ok(state)
    }

    pub async fn get_session_state(&self, transfer_id: Uuid) -> Result<TransferStateResponse, ClientError> {
        let url = format!("{}/v1/transfers/{}", self.server_base_url, transfer_id);
        let req = self.apply_auth(self.client.get(&url));
        let resp = req.send().await?;

        if !resp.status().is_success() {
            let err: ErrorResponse = resp.json().await.unwrap_or(ErrorResponse {
                code: "NOT_FOUND".to_string(),
                message: "Session query failed".to_string(),
            });
            return Err(ClientError::ServerError {
                code: err.code,
                message: err.message,
            });
        }

        let state = resp.json::<TransferStateResponse>().await?;
        Ok(state)
    }

    pub async fn upload_chunk(
        &self,
        transfer_id: Uuid,
        chunk_index: usize,
        offset: u64,
        data: Vec<u8>,
        chunk_sha256: &str,
    ) -> Result<ChunkCommitResponse, ClientError> {
        let url = format!(
            "{}/v1/transfers/{}/chunks/{}",
            self.server_base_url, transfer_id, chunk_index
        );

        let req = self
            .client
            .put(&url)
            .header("Content-Type", "application/octet-stream")
            .header("X-Chunk-Sha256", chunk_sha256)
            .header("X-Chunk-Offset", offset.to_string())
            .body(data);

        let req = self.apply_auth(req);
        let resp = req.send().await?;

        if resp.status() == StatusCode::OK {
            let res = resp.json::<ChunkCommitResponse>().await?;
            Ok(res)
        } else {
            let err: ErrorResponse = resp.json().await.unwrap_or(ErrorResponse {
                code: "CHUNK_ERROR".to_string(),
                message: format!("HTTP Status {}", resp.status()),
            });
            Err(ClientError::ServerError {
                code: err.code,
                message: err.message,
            })
        }
    }

    pub async fn finalize_transfer(&self, transfer_id: Uuid) -> Result<FinalizeResponse, ClientError> {
        let url = format!("{}/v1/transfers/{}/finalize", self.server_base_url, transfer_id);
        let req = self.apply_auth(self.client.post(&url));
        let resp = req.send().await?;

        if resp.status().is_success() {
            let fin = resp.json::<FinalizeResponse>().await?;
            Ok(fin)
        } else {
            let err: ErrorResponse = resp.json().await.unwrap_or(ErrorResponse {
                code: "FINALIZE_REJECTED".to_string(),
                message: "Finalize rejected by receiver".to_string(),
            });
            Err(ClientError::FinalizeError(format!(
                "{}: {}",
                err.code, err.message
            )))
        }
    }

    pub async fn send_file(
        &self,
        file: &ScannedFile,
        chunk_size: u64,
        conflict_policy: ConflictPolicy,
    ) -> Result<FinalizeResponse, ClientError> {
        info!("Calculating whole-file SHA-256 for: {:?}", file.absolute_path);
        let file_sha256 = compute_sha256_file(&file.absolute_path)?;

        let mut session = self
            .create_session(
                &file.relative_path,
                file.size,
                chunk_size,
                &file_sha256,
                conflict_policy,
            )
            .await?;

        let tracker = TransferProgressTracker::new(
            file.size,
            &format!("Uploading {}", file.relative_path),
        );
        tracker.set_initial_committed(session.bytes_committed);

        let mut local_file = File::open(&file.absolute_path)?;

        for index in 0..session.total_chunks {
            if session.committed_chunks.get(index).copied().unwrap_or(false) {
                continue;
            }

            let offset = (index as u64) * chunk_size;
            let current_chunk_len = if index == session.total_chunks - 1 {
                file.size - offset
            } else {
                chunk_size
            };

            let mut chunk_buffer = vec![0u8; current_chunk_len as usize];
            local_file.seek(SeekFrom::Start(offset))?;
            local_file.read_exact(&mut chunk_buffer)?;

            let chunk_sha256 = compute_sha256_bytes(&chunk_buffer);

            let mut retries = 0;
            loop {
                match self
                    .upload_chunk(
                        session.transfer_id,
                        index,
                        offset,
                        chunk_buffer.clone(),
                        &chunk_sha256,
                    )
                    .await
                {
                    Ok(commit) => {
                        tracker.add_committed(commit.bytes_written);
                        break;
                    }
                    Err(e) => {
                        retries += 1;
                        warn!(
                            "Chunk {} upload failed (attempt {}/{}): {:?}",
                            index, retries, self.max_retries, e
                        );
                        if retries >= self.max_retries {
                            return Err(ClientError::MaxRetriesExceeded(self.max_retries, index));
                        }
                        tokio::time::sleep(Duration::from_millis(500 * retries as u64)).await;

                        if let Ok(updated_state) = self.get_session_state(session.transfer_id).await {
                            session = updated_state;
                            if session.committed_chunks.get(index).copied().unwrap_or(false) {
                                break;
                            }
                        }
                    }
                }
            }
        }

        tracker.finish();
        let finalized = self.finalize_transfer(session.transfer_id).await?;
        Ok(finalized)
    }
}
