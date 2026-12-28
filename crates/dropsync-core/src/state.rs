use crate::protocol::ConflictPolicy;
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum StateError {
    #[error("I/O error during state management: {0}")]
    Io(#[from] io::Error),
    #[error("Serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("Invalid state transition: {0}")]
    InvalidState(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FsyncMode {
    PerChunk,
    OnFinalize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionState {
    pub transfer_id: Uuid,
    pub relative_path: String,
    pub total_size: u64,
    pub chunk_size: u64,
    pub total_chunks: usize,
    pub file_sha256: String,
    pub conflict_policy: ConflictPolicy,
    pub fsync_mode: FsyncMode,
    pub chunk_hashes: Vec<Option<String>>,
    pub committed_bitmap: Vec<bool>,
    pub created_at_utc_secs: u64,
}

impl SessionState {
    pub fn new(
        transfer_id: Uuid,
        relative_path: String,
        total_size: u64,
        chunk_size: u64,
        file_sha256: String,
        conflict_policy: ConflictPolicy,
        fsync_mode: FsyncMode,
    ) -> Self {
        let total_chunks = if total_size == 0 {
            1
        } else {
            ((total_size + chunk_size - 1) / chunk_size) as usize
        };

        Self {
            transfer_id,
            relative_path,
            total_size,
            chunk_size,
            total_chunks,
            file_sha256,
            conflict_policy,
            fsync_mode,
            chunk_hashes: vec![None; total_chunks],
            committed_bitmap: vec![false; total_chunks],
            created_at_utc_secs: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        }
    }

    pub fn is_chunk_committed(&self, index: usize) -> bool {
        self.committed_bitmap.get(index).copied().unwrap_or(false)
    }

    pub fn get_chunk_hash(&self, index: usize) -> Option<&str> {
        self.chunk_hashes.get(index).and_then(|opt| opt.as_deref())
    }

    pub fn mark_chunk_committed(&mut self, index: usize, hash: String) {
        if index < self.total_chunks {
            self.committed_bitmap[index] = true;
            self.chunk_hashes[index] = Some(hash);
        }
    }

    pub fn first_missing_chunk(&self) -> Option<usize> {
        self.committed_bitmap.iter().position(|&c| !c)
    }

    pub fn is_all_committed(&self) -> bool {
        self.committed_bitmap.iter().all(|&c| c)
    }

    pub fn bytes_committed(&self) -> u64 {
        let mut sum = 0u64;
        for (i, &committed) in self.committed_bitmap.iter().enumerate() {
            if committed {
                if i == self.total_chunks - 1 {
                    let last_chunk_size = self.total_size - (i as u64 * self.chunk_size);
                    sum += last_chunk_size;
                } else {
                    sum += self.chunk_size;
                }
            }
        }
        sum
    }

    pub fn persist_atomic(&self, state_dir: &Path) -> Result<(), StateError> {
        fs::create_dir_all(state_dir)?;
        let final_path = state_dir.join(format!("{}.state.json", self.transfer_id));
        let tmp_path = state_dir.join(format!("{}.state.json.tmp", self.transfer_id));

        let data = serde_json::to_vec_pretty(self)?;

        {
            let mut file = File::create(&tmp_path)?;
            file.write_all(&data)?;
            file.sync_all()?;
        }

        fs::rename(tmp_path, final_path)?;
        Ok(())
    }

    pub fn load(state_dir: &Path, transfer_id: Uuid) -> Result<Self, StateError> {
        let path = state_dir.join(format!("{}.state.json", transfer_id));
        let file = File::open(path)?;
        let state = serde_json::from_reader(file)?;
        Ok(state)
    }

    pub fn delete_persisted(&self, state_dir: &Path) -> Result<(), StateError> {
        let path = state_dir.join(format!("{}.state.json", self.transfer_id));
        if path.exists() {
            fs::remove_file(path)?;
        }
        Ok(())
    }
}
