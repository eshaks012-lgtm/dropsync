use dropsync_core::path::{sanitize_and_resolve_relative_path, PathSafetyError};
use dropsync_core::protocol::ConflictPolicy;
use dropsync_core::state::{FsyncMode, SessionState};
use fs2::available_space;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("Path security validation failed: {0}")]
    PathSecurity(#[from] PathSafetyError),
    #[error("Insufficient disk space. Required: {required} bytes, Available: {available} bytes")]
    InsufficientStorage { required: u64, available: u64 },
    #[error("File conflict: Target file already exists and policy is Fail")]
    ConflictTargetExists,
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("State error: {0}")]
    State(#[from] dropsync_core::state::StateError),
}

pub struct StorageManager {
    root_dir: PathBuf,
    staging_dir: PathBuf,
    state_dir: PathBuf,
}

impl StorageManager {
    pub fn new(root_dir: PathBuf, staging_dir: PathBuf, state_dir: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&root_dir)?;
        fs::create_dir_all(&staging_dir)?;
        fs::create_dir_all(&state_dir)?;
        Ok(Self {
            root_dir,
            staging_dir,
            state_dir,
        })
    }

    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    pub fn part_file_path(&self, transfer_id: Uuid) -> PathBuf {
        self.staging_dir.join(format!("{}.part", transfer_id))
    }

    pub fn preflight_check(
        &self,
        relative_path: &str,
        required_size: u64,
        conflict_policy: ConflictPolicy,
    ) -> Result<PathBuf, StorageError> {
        let final_path = sanitize_and_resolve_relative_path(&self.root_dir, relative_path)?;

        if final_path.exists() && conflict_policy == ConflictPolicy::Fail {
            return Err(StorageError::ConflictTargetExists);
        }

        let free_space = available_space(&self.staging_dir)
            .or_else(|_| available_space(&self.root_dir))
            .unwrap_or(u64::MAX);

        if free_space < required_size {
            return Err(StorageError::InsufficientStorage {
                required: required_size,
                available: free_space,
            });
        }

        Ok(final_path)
    }

    pub fn initialize_part_file(&self, transfer_id: Uuid, size: u64) -> Result<(), io::Error> {
        let path = self.part_file_path(transfer_id);
        let file = File::create(&path)?;
        if size > 0 {
            file.set_len(size)?;
        }
        Ok(())
    }

    pub fn write_chunk(
        &self,
        transfer_id: Uuid,
        offset: u64,
        data: &[u8],
        fsync_mode: FsyncMode,
    ) -> Result<(), io::Error> {
        let part_path = self.part_file_path(transfer_id);
        let mut file = OpenOptions::new().write(true).open(part_path)?;

        file.seek(SeekFrom::Start(offset))?;
        file.write_all(data)?;

        if fsync_mode == FsyncMode::PerChunk {
            file.sync_data()?;
        }

        Ok(())
    }

    pub fn finalize_transfer(
        &self,
        state: &SessionState,
    ) -> Result<PathBuf, StorageError> {
        let part_path = self.part_file_path(state.transfer_id);
        let mut target_path =
            sanitize_and_resolve_relative_path(&self.root_dir, &state.relative_path)?;

        if let Some(parent) = target_path.parent() {
            fs::create_dir_all(parent)?;
        }

        if target_path.exists() {
            match state.conflict_policy {
                ConflictPolicy::Fail => return Err(StorageError::ConflictTargetExists),
                ConflictPolicy::Overwrite => {
                    if target_path.exists() {
                        let _ = fs::remove_file(&target_path);
                    }
                }
                ConflictPolicy::Rename => {
                    target_path = resolve_renamed_path(&target_path);
                }
                ConflictPolicy::Skip => {
                    let _ = fs::remove_file(&part_path);
                    state.delete_persisted(&self.state_dir)?;
                    return Ok(target_path);
                }
            }
        }

        fs::rename(&part_path, &target_path)?;
        state.delete_persisted(&self.state_dir)?;

        Ok(target_path)
    }

    pub fn abort_transfer(&self, transfer_id: Uuid) -> Result<(), io::Error> {
        let part_path = self.part_file_path(transfer_id);
        if part_path.exists() {
            let _ = fs::remove_file(part_path);
        }
        let state_path = self.state_dir.join(format!("{}.state.json", transfer_id));
        if state_path.exists() {
            let _ = fs::remove_file(state_path);
        }
        Ok(())
    }
}

fn resolve_renamed_path(path: &Path) -> PathBuf {
    let parent = path.parent().unwrap_or_else(|| Path::new(""));
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("file");
    let ext = path.extension().and_then(|s| s.to_str());

    let mut counter = 1;
    loop {
        let new_name = match ext {
            Some(e) => format!("{} ({}).{}", stem, counter, e),
            None => format!("{} ({})", stem, counter),
        };
        let candidate = parent.join(new_name);
        if !candidate.exists() {
            return candidate;
        }
        counter += 1;
    }
}
