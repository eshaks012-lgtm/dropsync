//! DropSync Core
//!
//! File payloads must be streamed directly to disk by the platform backend.
//! This crate stores transfer metadata only, never complete file contents.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::{self, Read},
    path::{Component, Path},
};
use thiserror::Error;
use uuid::Uuid;

pub const DEFAULT_CHUNK_SIZE: u32 = 8 * 1024 * 1024;
pub const MAX_CHUNK_SIZE: u32 = 64 * 1024 * 1024;
pub const SHA256_HEX_LENGTH: usize = 64;
pub const MAX_CHUNK_COUNT: u64 = 16_000_000;
pub const HASH_BUFFER_SIZE: usize = 64 * 1024;

#[derive(Debug, Error)]
pub enum DropSyncError {
    #[error("Invalid relative path")]
    InvalidPath,

    #[error("Invalid SHA-256 hash")]
    InvalidHash,

    #[error("Invalid file size")]
    InvalidFileSize,

    #[error("Invalid chunk size")]
    InvalidChunkSize,

    #[error("Chunk index is out of range")]
    InvalidChunkIndex,

    #[error("Chunk length does not match expected length")]
    InvalidChunkLength,

    #[error("Chunk hash conflicts with previously committed data")]
    ChunkConflict,

    #[error("Transfer is incomplete")]
    TransferIncomplete,

    #[error("Arithmetic overflow")]
    ArithmeticOverflow,

    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConflictPolicy {
    Fail,
    Overwrite,
    Rename,
    Skip,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TransferStatus {
    Active,
    Finalizing,
    Completed,
    Aborted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferMetadata {
    pub transfer_id: Uuid,
    pub relative_path: String,
    pub size: u64,
    pub chunk_size: u32,
    pub total_chunks: u64,
    pub file_sha256: String,
    pub conflict_policy: ConflictPolicy,
    pub status: TransferStatus,
}

impl TransferMetadata {
    pub fn new(
        relative_path: String,
        size: u64,
        chunk_size: u32,
        file_sha256: String,
        conflict_policy: ConflictPolicy,
    ) -> Result<Self, DropSyncError> {
        validate_relative_path(&relative_path)?;
        validate_sha256(&file_sha256)?;

        if chunk_size == 0 || chunk_size > MAX_CHUNK_SIZE {
            return Err(DropSyncError::InvalidChunkSize);
        }

        // Zero-byte files are valid and require zero chunks.
        let total_chunks = if size == 0 {
            0
        } else {
            size.checked_add(chunk_size as u64 - 1)
                .ok_or(DropSyncError::ArithmeticOverflow)?
                / chunk_size as u64
        };

        if total_chunks > MAX_CHUNK_COUNT {
            return Err(DropSyncError::InvalidFileSize);
        }

        Ok(Self {
            transfer_id: Uuid::new_v4(),
            relative_path,
            size,
            chunk_size,
            total_chunks,
            file_sha256,
            conflict_policy,
            status: TransferStatus::Active,
        })
    }

    pub fn expected_chunk_length(
        &self,
        index: u64,
    ) -> Result<u64, DropSyncError> {
        if index >= self.total_chunks {
            return Err(DropSyncError::InvalidChunkIndex);
        }

        let offset = index
            .checked_mul(self.chunk_size as u64)
            .ok_or(DropSyncError::ArithmeticOverflow)?;

        Ok((self.size - offset).min(self.chunk_size as u64))
    }

    pub fn chunk_offset(
        &self,
        index: u64,
    ) -> Result<u64, DropSyncError> {
        if index >= self.total_chunks {
            return Err(DropSyncError::InvalidChunkIndex);
        }

        index
            .checked_mul(self.chunk_size as u64)
            .ok_or(DropSyncError::ArithmeticOverflow)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChunkRecord {
    pub length: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferState {
    pub transfer_id: Uuid,

    // One bit per chunk. This is metadata, not file content.
    pub committed_bitmap: Vec<u8>,

    // Hash and length for committed chunks only.
    pub chunks: BTreeMap<u64, ChunkRecord>,
}

impl TransferState {
    pub fn new(metadata: &TransferMetadata) -> Self {
        let bitmap_length =
            ((metadata.total_chunks + 7) / 8) as usize;

        Self {
            transfer_id: metadata.transfer_id,
            committed_bitmap: vec![0; bitmap_length],
            chunks: BTreeMap::new(),
        }
    }

    fn is_committed(&self, index: u64) -> bool {
        let byte_index = (index / 8) as usize;
        let bit_index = (index % 8) as u8;

        self.committed_bitmap
            .get(byte_index)
            .map(|byte| byte & (1 << bit_index) != 0)
            .unwrap_or(false)
    }

    fn set_committed(&mut self, index: u64) {
        let byte_index = (index / 8) as usize;
        let bit_index = (index % 8) as u8;

        self.committed_bitmap[byte_index] |= 1 << bit_index;
    }

    pub fn commit_chunk(
        &mut self,
        metadata: &TransferMetadata,
        index: u64,
        length: u64,
        sha256: String,
    ) -> Result<(), DropSyncError> {
        if self.transfer_id != metadata.transfer_id {
            return Err(DropSyncError::InvalidChunkIndex);
        }

        validate_sha256(&sha256)?;

        let expected_length = metadata.expected_chunk_length(index)?;

        if length != expected_length {
            return Err(DropSyncError::InvalidChunkLength);
        }

        if self.is_committed(index) {
            let existing = self.chunks
                .get(&index)
                .ok_or(DropSyncError::ChunkConflict)?;

            if existing.length == length && existing.sha256 == sha256 {
                return Ok(());
            }

            return Err(DropSyncError::ChunkConflict);
        }

        self.chunks.insert(
            index,
            ChunkRecord {
                length,
                sha256,
            },
        );

        self.set_committed(index);

        Ok(())
    }

    pub fn is_complete(&self, metadata: &TransferMetadata) -> bool {
        if self.transfer_id != metadata.transfer_id {
            return false;
        }

        (0..metadata.total_chunks)
            .all(|index| self.is_committed(index))
    }

    pub fn committed_bytes(&self) -> Result<u64, DropSyncError> {
        self.chunks.values().try_fold(0u64, |total, chunk| {
            total
                .checked_add(chunk.length)
                .ok_or(DropSyncError::ArithmeticOverflow)
        })
    }

    pub fn first_missing_chunk(
        &self,
        metadata: &TransferMetadata,
    ) -> u64 {
        (0..metadata.total_chunks)
            .find(|index| !self.is_committed(*index))
            .unwrap_or(metadata.total_chunks)
    }

    pub fn resume_offset(
        &self,
        metadata: &TransferMetadata,
    ) -> Result<u64, DropSyncError> {
        let index = self.first_missing_chunk(metadata);

        if index == metadata.total_chunks {
            return Ok(metadata.size);
        }

        metadata.chunk_offset(index)
    }
}

/// Hashes a stream using a fixed-size buffer.
/// The complete file is never loaded into memory.
pub fn sha256_reader<R: Read>(
    reader: &mut R,
) -> Result<(String, u64), DropSyncError> {
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; HASH_BUFFER_SIZE];
    let mut total_bytes = 0u64;

    loop {
        let bytes_read = reader.read(&mut buffer)?;

        if bytes_read == 0 {
            break;
        }

        hasher.update(&buffer[..bytes_read]);

        total_bytes = total_bytes
            .checked_add(bytes_read as u64)
            .ok_or(DropSyncError::ArithmeticOverflow)?;
    }

    let hash = hex::encode(hasher.finalize());

    Ok((hash, total_bytes))
}

pub fn sha256_bytes(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

pub fn validate_sha256(hash: &str) -> Result<(), DropSyncError> {
    if hash.len() != SHA256_HEX_LENGTH
        || !hash.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(DropSyncError::InvalidHash);
    }

    Ok(())
}

pub fn validate_relative_path(path: &str) -> Result<(), DropSyncError> {
    if path.is_empty()
        || path.contains('\\')
        || path.contains(':')
        || path.starts_with('/')
        || path.chars().any(char::is_control)
    {
        return Err(DropSyncError::InvalidPath);
    }

    let parsed = Path::new(path);

    if parsed.is_absolute() {
        return Err(DropSyncError::InvalidPath);
    }

    for component in parsed.components() {
        match component {
            Component::Normal(_) => {}
            _ => return Err(DropSyncError::InvalidPath),
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata(size: u64) -> TransferMetadata {
        TransferMetadata::new(
            "folder/file.bin".to_string(),
            size,
            DEFAULT_CHUNK_SIZE,
            "a".repeat(64),
            ConflictPolicy::Fail,
        )
        .unwrap()
    }

    #[test]
    fn accepts_empty_files() {
        let meta = metadata(0);
        let state = TransferState::new(&meta);

        assert_eq!(meta.total_chunks, 0);
        assert!(state.is_complete(&meta));
        assert_eq!(state.resume_offset(&meta).unwrap(), 0);
    }

    #[test]
    fn calculates_chunk_count() {
        let meta = metadata(20 * 1024 * 1024);

        assert_eq!(meta.total_chunks, 3);
        assert_eq!(
            meta.expected_chunk_length(2).unwrap(),
            4 * 1024 * 1024
        );
    }

    #[test]
    fn calculates_chunk_offset() {
        let meta = metadata(20 * 1024 * 1024);

        assert_eq!(
            meta.chunk_offset(2).unwrap(),
            16 * 1024 * 1024
        );
    }

    #[test]
    fn commits_chunk_once() {
        let meta = metadata(8 * 1024 * 1024);
        let mut state = TransferState::new(&meta);
        let hash = "b".repeat(64);

        state.commit_chunk(
            &meta,
            0,
            8 * 1024 * 1024,
            hash.clone(),
        ).unwrap();

        // Identical retry is idempotent.
        state.commit_chunk(
            &meta,
            0,
            8 * 1024 * 1024,
            hash,
        ).unwrap();

        assert!(state.is_complete(&meta));
    }

    #[test]
    fn rejects_conflicting_retry() {
        let meta = metadata(8 * 1024 * 1024);
        let mut state = TransferState::new(&meta);

        state.commit_chunk(
            &meta,
            0,
            8 * 1024 * 1024,
            "b".repeat(64),
        ).unwrap();

        let result = state.commit_chunk(
            &meta,
            0,
            8 * 1024 * 1024,
            "c".repeat(64),
        );

        assert!(matches!(result, Err(DropSyncError::ChunkConflict)));
    }

    #[test]
    fn rejects_path_traversal() {
        assert!(validate_relative_path("../secret.txt").is_err());
        assert!(validate_relative_path("C:/secret.txt").is_err());
        assert!(validate_relative_path("folder\\secret.txt").is_err());
    }

    #[test]
    fn accepts_safe_relative_path() {
        assert!(validate_relative_path("photos/2026/image.jpg").is_ok());
    }

    #[test]
    fn hashes_stream_without_loading_complete_file() {
        let data = b"DropSync streaming test";
        let mut reader = &data[..];

        let (hash, length) = sha256_reader(&mut reader).unwrap();

        assert_eq!(length, data.len() as u64);
        assert_eq!(hash, sha256_bytes(data));
    }
}
