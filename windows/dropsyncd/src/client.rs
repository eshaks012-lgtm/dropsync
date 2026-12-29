use crate::{progress::TransferProgress, scanner::ScannedFile};
use dropsync_core::{
    sha256_bytes, sha256_reader, ConflictPolicy, DropSyncError, DEFAULT_CHUNK_SIZE, MAX_CHUNK_SIZE,
};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    path::PathBuf,
    time::Duration,
};
use thiserror::Error;
use tokio::time::sleep;
use tracing::warn;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Local file I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("Could not hash source file: {0}")]
    Core(#[from] DropSyncError),
    #[error("Server returned HTTP {status}: {message}")]
    Server { status: StatusCode, message: String },
    #[error("The source file changed while it was being transferred")]
    SourceChanged,
    #[error("Server reported an invalid transfer state")]
    InvalidState,
    #[error("Chunk size must be between 1 and {MAX_CHUNK_SIZE} bytes")]
    InvalidChunkSize,
    #[error("Local resume state is invalid: {0}")]
    SessionState(String),
    #[error("Server finalized a file with a different SHA-256 hash")]
    FinalHashMismatch,
    #[error("Chunk {index} failed after {attempts} attempts")]
    RetriesExceeded { index: u64, attempts: u32 },
}

#[derive(Clone)]
pub struct DropSyncClient {
    base_url: String,
    auth_token: String,
    client: Client,
    chunk_size: u32,
    max_retries: u32,
    session_dir: PathBuf,
}

#[derive(Serialize)]
struct CreateTransferRequest<'a> {
    relative_path: &'a str,
    size: u64,
    chunk_size: u32,
    file_sha256: &'a str,
    conflict_policy: ConflictPolicy,
}

#[derive(Debug, Serialize, Deserialize)]
struct LocalSession {
    transfer_id: Uuid,
    relative_path: String,
    size: u64,
    file_sha256: String,
    chunk_size: u32,
}

#[derive(Debug, Deserialize)]
struct CreateTransferResponse {
    transfer_id: Uuid,
    chunk_size: u32,
    total_chunks: u64,
    status: String,
}

#[derive(Debug, Deserialize)]
struct TransferStateResponse {
    transfer_id: Uuid,
    status: String,
    size: u64,
    chunk_size: u32,
    total_chunks: u64,
    committed_chunks: Vec<bool>,
    resume_offset: u64,
}

#[derive(Debug, Deserialize)]
struct FinalizeResponse {
    transfer_id: Uuid,
    status: String,
    file_sha256: String,
}

#[derive(Debug, Deserialize)]
struct ErrorResponse {
    error: String,
}

impl DropSyncClient {
    pub fn new(base_url: String, auth_token: String) -> Result<Self, ClientError> {
        let base_url = base_url.trim_end_matches('/').to_owned();
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(300))
            .build()?;
        Ok(Self {
            base_url,
            auth_token,
            client,
            chunk_size: DEFAULT_CHUNK_SIZE,
            max_retries: 5,
            session_dir: Self::default_session_dir(),
        })
    }

    pub fn with_chunk_size(mut self, chunk_size: u32) -> Self {
        self.chunk_size = chunk_size;
        self
    }

    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries.max(1);
        self
    }

    pub fn with_session_dir(mut self, session_dir: PathBuf) -> Self {
        self.session_dir = session_dir;
        self
    }

    pub async fn send_file(
        &self,
        file: &ScannedFile,
        conflict_policy: ConflictPolicy,
    ) -> Result<(), ClientError> {
        if self.chunk_size == 0 || self.chunk_size > MAX_CHUNK_SIZE {
            return Err(ClientError::InvalidChunkSize);
        }
        let mut source = File::open(&file.absolute_path)?;
        let initial_size = source.metadata()?.len();
        let (file_sha256, hashed_size) = sha256_reader(&mut source)?;
        if hashed_size != initial_size {
            return Err(ClientError::SourceChanged);
        }

        let session_path = self.session_path(
            &file.relative_path,
            initial_size,
            &file_sha256,
            conflict_policy,
        );
        let mut resumed_state = None;
        let created = match self.read_local_session(&session_path)? {
            Some(local)
                if local.relative_path == file.relative_path
                    && local.size == initial_size
                    && local.file_sha256 == file_sha256
                    && local.chunk_size == self.chunk_size =>
            {
                match self.get_state(local.transfer_id).await {
                    Ok(state) => {
                        let created = CreateTransferResponse {
                            transfer_id: state.transfer_id,
                            chunk_size: state.chunk_size,
                            total_chunks: state.total_chunks,
                            status: state.status.clone(),
                        };
                        resumed_state = Some(state);
                        created
                    }
                    Err(ClientError::Server {
                        status: StatusCode::NOT_FOUND,
                        ..
                    }) => {
                        fs::remove_file(&session_path)?;
                        self.create_transfer(
                            &file.relative_path,
                            initial_size,
                            &file_sha256,
                            conflict_policy,
                        )
                        .await?
                    }
                    Err(error) => return Err(error),
                }
            }
            Some(_) => {
                fs::remove_file(&session_path)?;
                self.create_transfer(
                    &file.relative_path,
                    initial_size,
                    &file_sha256,
                    conflict_policy,
                )
                .await?
            }
            None => {
                self.create_transfer(
                    &file.relative_path,
                    initial_size,
                    &file_sha256,
                    conflict_policy,
                )
                .await?
            }
        };
        if created.status == "skipped" {
            self.remove_local_session(&session_path)?;
            return Ok(());
        }
        if !matches!(
            created.status.as_str(),
            "active" | "finalizing" | "completed"
        ) {
            return Err(ClientError::InvalidState);
        }
        if resumed_state.is_none() {
            self.write_local_session(
                &session_path,
                &LocalSession {
                    transfer_id: created.transfer_id,
                    relative_path: file.relative_path.clone(),
                    size: initial_size,
                    file_sha256: file_sha256.clone(),
                    chunk_size: self.chunk_size,
                },
            )?;
        }
        if created.chunk_size != self.chunk_size
            || created.total_chunks
                != if initial_size == 0 {
                    0
                } else {
                    initial_size.div_ceil(self.chunk_size as u64)
                }
        {
            return Err(ClientError::InvalidState);
        }

        let mut state = match resumed_state {
            Some(state) => state,
            None => self.get_state(created.transfer_id).await?,
        };
        if state.transfer_id != created.transfer_id
            || state.size != initial_size
            || state.chunk_size != self.chunk_size
            || state.total_chunks != created.total_chunks
            || state.committed_chunks.len() != created.total_chunks as usize
            || !matches!(state.status.as_str(), "active" | "finalizing" | "completed")
        {
            return Err(ClientError::InvalidState);
        }
        let first_missing = state
            .committed_chunks
            .iter()
            .position(|committed| !committed)
            .unwrap_or(state.committed_chunks.len()) as u64;
        let expected_resume_offset = if first_missing == state.total_chunks {
            state.size
        } else {
            first_missing * state.chunk_size as u64
        };
        if state.resume_offset != expected_resume_offset {
            return Err(ClientError::InvalidState);
        }

        let progress = TransferProgress::new(
            &file.relative_path,
            initial_size,
            initial_size.min(committed_bytes(&state)),
        );
        let mut buffer = vec![0; self.chunk_size as usize];
        for index in 0..created.total_chunks {
            if state.committed_chunks[index as usize] {
                continue;
            }

            let offset = index * self.chunk_size as u64;
            let expected_length = (initial_size - offset).min(self.chunk_size as u64) as usize;
            source.seek(SeekFrom::Start(offset))?;
            source.read_exact(&mut buffer[..expected_length])?;
            let chunk_hash = sha256_bytes(&buffer[..expected_length]);
            let mut completed = false;

            for attempt in 1..=self.max_retries {
                match self
                    .upload_chunk(
                        created.transfer_id,
                        index,
                        offset,
                        &buffer[..expected_length],
                        &chunk_hash,
                    )
                    .await
                {
                    Ok(()) => {
                        completed = true;
                        break;
                    }
                    Err(error) => {
                        warn!(chunk = index, attempt, %error, "Chunk upload failed");
                        sleep(Duration::from_millis(250 * u64::from(attempt))).await;
                        state = self.get_state(created.transfer_id).await?;
                        if state
                            .committed_chunks
                            .get(index as usize)
                            .copied()
                            .unwrap_or(false)
                        {
                            completed = true;
                            break;
                        }
                        if attempt == self.max_retries {
                            return Err(ClientError::RetriesExceeded {
                                index,
                                attempts: self.max_retries,
                            });
                        }
                    }
                }
            }

            if !completed {
                return Err(ClientError::RetriesExceeded {
                    index,
                    attempts: self.max_retries,
                });
            }
            state.committed_chunks[index as usize] = true;
            progress.set_position(committed_bytes(&state).max(offset + expected_length as u64));
        }

        if source.metadata()?.len() != initial_size {
            return Err(ClientError::SourceChanged);
        }
        let finalized = self.finalize(created.transfer_id).await?;
        if finalized.transfer_id != created.transfer_id
            || finalized.status != "completed"
            || !finalized.file_sha256.eq_ignore_ascii_case(&file_sha256)
        {
            return Err(ClientError::FinalHashMismatch);
        }
        progress.finish();
        self.remove_local_session(&session_path)?;
        Ok(())
    }

    fn session_path(
        &self,
        relative_path: &str,
        size: u64,
        file_sha256: &str,
        conflict_policy: ConflictPolicy,
    ) -> PathBuf {
        let fingerprint = format!(
            "{}\0{}\0{}\0{}\0{}\0{}",
            self.base_url,
            relative_path,
            size,
            file_sha256,
            self.chunk_size,
            serde_json::to_string(&conflict_policy).expect("conflict policy serialization")
        );
        self.session_dir
            .join(format!("{}.json", sha256_bytes(fingerprint.as_bytes())))
    }

    fn read_local_session(&self, path: &PathBuf) -> Result<Option<LocalSession>, ClientError> {
        match fs::read(path) {
            Ok(bytes) => {
                Ok(Some(serde_json::from_slice(&bytes).map_err(|error| {
                    ClientError::SessionState(error.to_string())
                })?))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(ClientError::Io(error)),
        }
    }

    fn write_local_session(
        &self,
        path: &PathBuf,
        session: &LocalSession,
    ) -> Result<(), ClientError> {
        fs::create_dir_all(&self.session_dir)?;
        let temp = path.with_extension(format!("{}.tmp", Uuid::new_v4()));
        let bytes = serde_json::to_vec(session)
            .map_err(|error| ClientError::SessionState(error.to_string()))?;
        {
            let mut file = File::create(&temp)?;
            use std::io::Write;
            file.write_all(&bytes)?;
            file.sync_all()?;
        }
        fs::rename(temp, path)?;
        Ok(())
    }

    fn remove_local_session(&self, path: &PathBuf) -> Result<(), ClientError> {
        match fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(ClientError::Io(error)),
        }
    }

    async fn create_transfer(
        &self,
        relative_path: &str,
        size: u64,
        file_sha256: &str,
        conflict_policy: ConflictPolicy,
    ) -> Result<CreateTransferResponse, ClientError> {
        let response = self
            .client
            .post(format!("{}/v1/transfers", self.base_url))
            .bearer_auth(&self.auth_token)
            .json(&CreateTransferRequest {
                relative_path,
                size,
                chunk_size: self.chunk_size,
                file_sha256,
                conflict_policy,
            })
            .send()
            .await?;
        decode_response(response).await
    }

    fn default_session_dir() -> PathBuf {
        #[cfg(windows)]
        {
            if let Some(app_data) = std::env::var_os("APPDATA") {
                return PathBuf::from(app_data).join("DropSync").join("sessions");
            }
        }

        if let Some(state_home) = std::env::var_os("XDG_STATE_HOME") {
            return PathBuf::from(state_home).join("dropsync").join("sessions");
        }
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home)
                .join(".local")
                .join("state")
                .join("dropsync")
                .join("sessions");
        }
        std::env::temp_dir().join("dropsync").join("sessions")
    }

    async fn get_state(&self, id: Uuid) -> Result<TransferStateResponse, ClientError> {
        let response = self
            .client
            .get(format!("{}/v1/transfers/{id}", self.base_url))
            .bearer_auth(&self.auth_token)
            .send()
            .await?;
        decode_response(response).await
    }

    async fn upload_chunk(
        &self,
        id: Uuid,
        index: u64,
        offset: u64,
        body: &[u8],
        sha256: &str,
    ) -> Result<(), ClientError> {
        let response = self
            .client
            .put(format!(
                "{}/v1/transfers/{id}/chunks/{index}",
                self.base_url
            ))
            .bearer_auth(&self.auth_token)
            .header("X-Chunk-Sha256", sha256)
            .header("X-Chunk-Offset", offset)
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .body(body.to_vec())
            .send()
            .await?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(server_error(response).await)
        }
    }

    async fn finalize(&self, id: Uuid) -> Result<FinalizeResponse, ClientError> {
        let response = self
            .client
            .post(format!("{}/v1/transfers/{id}/finalize", self.base_url))
            .bearer_auth(&self.auth_token)
            .send()
            .await?;
        decode_response(response).await
    }
}

fn committed_bytes(state: &TransferStateResponse) -> u64 {
    state
        .committed_chunks
        .iter()
        .enumerate()
        .filter(|(_, committed)| **committed)
        .map(|(index, _)| {
            let start = index as u64 * state.chunk_size as u64;
            (state.size - start).min(state.chunk_size as u64)
        })
        .sum()
}

async fn decode_response<T: for<'de> Deserialize<'de>>(
    response: reqwest::Response,
) -> Result<T, ClientError> {
    if response.status().is_success() {
        Ok(response.json().await?)
    } else {
        Err(server_error(response).await)
    }
}

async fn server_error(response: reqwest::Response) -> ClientError {
    let status = response.status();
    let message = response
        .json::<ErrorResponse>()
        .await
        .map(|body| body.error)
        .unwrap_or_else(|_| "server returned an unreadable error".into());
    ClientError::Server { status, message }
}
