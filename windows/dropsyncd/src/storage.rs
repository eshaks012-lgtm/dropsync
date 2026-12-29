use dropsync_core::{
    sha256_bytes, sha256_reader, validate_relative_path, validate_sha256, ConflictPolicy,
    DropSyncError, TransferMetadata, TransferState, TransferStatus,
};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    path::{Component, Path, PathBuf},
};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("Storage I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("Transfer metadata error: {0}")]
    Core(#[from] DropSyncError),
    #[error("Transfer state serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Transfer state is missing")]
    MissingTransfer,
    #[error("Destination already exists")]
    Conflict,
    #[error("Chunk conflicts with already committed data")]
    ChunkConflict,
    #[error("Chunk SHA-256 does not match its body")]
    ChunkHashMismatch,
    #[error("Insufficient storage: required {required} bytes, available {available} bytes")]
    InsufficientSpace { required: u64, available: u64 },
    #[error("The transfer data does not match its committed state")]
    CorruptTransfer,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedTransfer {
    pub metadata: TransferMetadata,
    pub state: TransferState,
    #[serde(default)]
    pub finalized_path: Option<String>,
}

pub struct StorageManager {
    root: PathBuf,
    staging: PathBuf,
    state: PathBuf,
}

impl StorageManager {
    pub fn new(root: PathBuf) -> Result<Self, StorageError> {
        fs::create_dir_all(&root)?;
        let root = fs::canonicalize(root)?;
        let staging = root.join(".dropsync").join("staging");
        let state = root.join(".dropsync").join("state");
        fs::create_dir_all(&staging)?;
        fs::create_dir_all(&state)?;

        Ok(Self {
            root,
            staging,
            state,
        })
    }

    pub fn create(
        &self,
        relative_path: String,
        size: u64,
        chunk_size: u32,
        file_sha256: String,
        conflict_policy: ConflictPolicy,
    ) -> Result<PersistedTransfer, StorageError> {
        let metadata = TransferMetadata::new(
            relative_path,
            size,
            chunk_size,
            file_sha256,
            conflict_policy,
        )?;
        self.create_metadata(metadata)
    }

    pub fn create_metadata(
        &self,
        metadata: TransferMetadata,
    ) -> Result<PersistedTransfer, StorageError> {
        self.destination_path(&metadata.relative_path, false)?;

        if metadata.conflict_policy == ConflictPolicy::Fail
            && self
                .destination_path(&metadata.relative_path, false)?
                .exists()
        {
            return Err(StorageError::Conflict);
        }

        let available = fs2::available_space(&self.staging)?;
        if available < metadata.size {
            return Err(StorageError::InsufficientSpace {
                required: metadata.size,
                available,
            });
        }

        let part_path = self.part_path(metadata.transfer_id);
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(part_path)?;
        file.set_len(metadata.size)?;
        file.sync_all()?;

        let persisted = PersistedTransfer {
            state: TransferState::new(&metadata),
            metadata,
            finalized_path: None,
        };
        self.persist(&persisted)?;
        Ok(persisted)
    }

    pub fn destination_exists(&self, relative_path: &str) -> Result<bool, StorageError> {
        Ok(self.destination_path(relative_path, false)?.exists())
    }

    pub fn load(&self, id: Uuid) -> Result<PersistedTransfer, StorageError> {
        let file = File::open(self.state_path(id)).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                StorageError::MissingTransfer
            } else {
                StorageError::Io(error)
            }
        })?;
        Ok(serde_json::from_reader(file)?)
    }

    pub fn write_chunk(
        &self,
        transfer: &mut PersistedTransfer,
        index: u64,
        offset: u64,
        body: &[u8],
        expected_sha256: &str,
    ) -> Result<(), StorageError> {
        if transfer.metadata.status != TransferStatus::Active {
            return Err(StorageError::MissingTransfer);
        }

        let expected_offset = transfer.metadata.chunk_offset(index)?;
        let expected_length = transfer.metadata.expected_chunk_length(index)?;
        if offset != expected_offset || body.len() as u64 != expected_length {
            return Err(StorageError::Core(DropSyncError::InvalidChunkLength));
        }

        validate_sha256(expected_sha256)?;
        let actual_hash = sha256_bytes(body);

        if let Some(existing) = transfer.state.chunks.get(&index) {
            if existing.sha256.eq_ignore_ascii_case(&actual_hash)
                && existing.length == body.len() as u64
            {
                return Ok(());
            }
            return Err(StorageError::ChunkConflict);
        }
        if !actual_hash.eq_ignore_ascii_case(expected_sha256) {
            return Err(StorageError::ChunkHashMismatch);
        }

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.part_path(transfer.metadata.transfer_id))?;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(body)?;
        file.sync_all()?;

        transfer
            .state
            .commit_chunk(&transfer.metadata, index, body.len() as u64, actual_hash)?;
        self.persist(transfer)?;
        Ok(())
    }

    pub fn finalize(&self, transfer: &mut PersistedTransfer) -> Result<String, StorageError> {
        if transfer.metadata.status == TransferStatus::Completed {
            return Ok(transfer.metadata.file_sha256.clone());
        }
        if !transfer.state.is_complete(&transfer.metadata) {
            return Err(StorageError::Core(DropSyncError::TransferIncomplete));
        }

        let part_path = self.part_path(transfer.metadata.transfer_id);
        if transfer.metadata.status == TransferStatus::Active {
            let (actual_hash, size) = sha256_reader(&mut File::open(&part_path)?)?;
            if size != transfer.metadata.size
                || !actual_hash.eq_ignore_ascii_case(&transfer.metadata.file_sha256)
            {
                return Err(StorageError::CorruptTransfer);
            }

            let mut destination = self.destination_path(&transfer.metadata.relative_path, true)?;
            match transfer.metadata.conflict_policy {
                ConflictPolicy::Fail if destination.exists() => {
                    return Err(StorageError::Conflict);
                }
                ConflictPolicy::Skip if destination.exists() => {
                    transfer.finalized_path = Some(self.relative_destination(&destination)?);
                    transfer.metadata.status = TransferStatus::Completed;
                    self.persist(transfer)?;
                    fs::remove_file(&part_path)?;
                    return Ok(actual_hash);
                }
                ConflictPolicy::Rename if destination.exists() => {
                    destination = self.renamed_destination(&destination)?;
                }
                ConflictPolicy::Overwrite
                    if destination.exists()
                        && fs::symlink_metadata(&destination)?.file_type().is_symlink() =>
                {
                    return Err(StorageError::Conflict);
                }
                _ => {}
            }
            transfer.finalized_path = Some(self.relative_destination(&destination)?);
            transfer.metadata.status = TransferStatus::Finalizing;
            self.persist(transfer)?;
        }

        let relative_destination = transfer
            .finalized_path
            .as_deref()
            .ok_or(StorageError::CorruptTransfer)?;
        let mut destination = self.destination_path(relative_destination, true)?;
        if part_path.exists() {
            if destination.exists() {
                let (existing_hash, existing_size) = sha256_reader(&mut File::open(&destination)?)?;
                if existing_size == transfer.metadata.size
                    && existing_hash.eq_ignore_ascii_case(&transfer.metadata.file_sha256)
                {
                    fs::remove_file(&part_path)?;
                } else {
                    match transfer.metadata.conflict_policy {
                        ConflictPolicy::Overwrite => {
                            if fs::symlink_metadata(&destination)?.file_type().is_symlink() {
                                return Err(StorageError::Conflict);
                            }
                            replace_file(&part_path, &destination)?;
                        }
                        ConflictPolicy::Rename => {
                            destination = self.renamed_destination(&destination)?;
                            transfer.finalized_path =
                                Some(self.relative_destination(&destination)?);
                            self.persist(transfer)?;
                            fs::rename(&part_path, &destination)?;
                        }
                        ConflictPolicy::Fail => return Err(StorageError::Conflict),
                        ConflictPolicy::Skip => {
                            transfer.metadata.status = TransferStatus::Completed;
                            self.persist(transfer)?;
                            fs::remove_file(&part_path)?;
                            return Ok(transfer.metadata.file_sha256.clone());
                        }
                    }
                }
            } else if transfer.metadata.conflict_policy == ConflictPolicy::Overwrite {
                replace_file(&part_path, &destination)?;
            } else {
                fs::rename(&part_path, &destination)?;
            }
        } else if !destination.is_file() {
            return Err(StorageError::CorruptTransfer);
        }

        let (final_hash, final_size) = sha256_reader(&mut File::open(&destination)?)?;
        if final_size != transfer.metadata.size
            || !final_hash.eq_ignore_ascii_case(&transfer.metadata.file_sha256)
        {
            return Err(StorageError::CorruptTransfer);
        }
        if let Some(parent) = destination.parent() {
            sync_directory(parent)?;
        }
        transfer.metadata.status = TransferStatus::Completed;
        self.persist(transfer)?;
        Ok(final_hash)
    }

    pub fn abort(&self, id: Uuid) -> Result<(), StorageError> {
        let part_path = self.part_path(id);
        if part_path.exists() {
            fs::remove_file(part_path)?;
        }
        let state_path = self.state_path(id);
        if state_path.exists() {
            fs::remove_file(state_path)?;
        }
        Ok(())
    }

    pub fn committed_chunks(&self, transfer: &PersistedTransfer) -> Vec<bool> {
        (0..transfer.metadata.total_chunks)
            .map(|index| transfer.state.chunks.contains_key(&index))
            .collect()
    }

    fn persist(&self, transfer: &PersistedTransfer) -> Result<(), StorageError> {
        let path = self.state_path(transfer.metadata.transfer_id);
        let temp = path.with_extension(format!("state.{}.tmp", Uuid::new_v4()));
        let bytes = serde_json::to_vec(transfer)?;
        {
            let mut file = File::create(&temp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
        }
        replace_file(&temp, &path)?;
        sync_directory(&self.state)?;
        Ok(())
    }

    fn destination_path(
        &self,
        relative: &str,
        create_parents: bool,
    ) -> Result<PathBuf, StorageError> {
        validate_relative_path(relative)?;
        let parsed = Path::new(relative);
        let mut current = self.root.clone();
        let components = parsed.components().collect::<Vec<_>>();

        for (index, component) in components.iter().enumerate() {
            let Component::Normal(name) = component else {
                return Err(StorageError::Core(DropSyncError::InvalidPath));
            };
            current.push(name);
            let is_parent = index + 1 < components.len();
            if is_parent && create_parents && !current.exists() {
                fs::create_dir(&current)?;
            }
            if current.exists() {
                let metadata = fs::symlink_metadata(&current)?;
                if metadata.file_type().is_symlink() {
                    return Err(StorageError::Core(DropSyncError::InvalidPath));
                }
                if is_parent && !metadata.is_dir() {
                    return Err(StorageError::Core(DropSyncError::InvalidPath));
                }
            }
        }

        if !current.starts_with(&self.root) {
            return Err(StorageError::Core(DropSyncError::InvalidPath));
        }
        Ok(current)
    }

    fn renamed_destination(&self, original: &Path) -> Result<PathBuf, StorageError> {
        let parent = original.parent().ok_or(StorageError::Conflict)?;
        let stem = original
            .file_stem()
            .and_then(|value| value.to_str())
            .ok_or(StorageError::Conflict)?;
        let extension = original.extension().and_then(|value| value.to_str());
        for suffix in 1..=u32::MAX {
            let name = match extension {
                Some(ext) => format!("{stem} ({suffix}).{ext}"),
                None => format!("{stem} ({suffix})"),
            };
            let candidate = parent.join(name);
            if !candidate.exists() {
                return Ok(candidate);
            }
        }
        Err(StorageError::Conflict)
    }

    fn relative_destination(&self, destination: &Path) -> Result<String, StorageError> {
        let relative = destination
            .strip_prefix(&self.root)
            .map_err(|_| StorageError::Core(DropSyncError::InvalidPath))?;
        relative
            .components()
            .map(|component| {
                component
                    .as_os_str()
                    .to_str()
                    .ok_or(StorageError::Core(DropSyncError::InvalidPath))
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|components| components.join("/"))
    }

    fn part_path(&self, id: Uuid) -> PathBuf {
        self.staging.join(format!("{id}.part"))
    }

    fn state_path(&self, id: Uuid) -> PathBuf {
        self.state.join(format!("{id}.state.json"))
    }
}

#[cfg(not(windows))]
fn replace_file(source: &Path, destination: &Path) -> io::Result<()> {
    fs::rename(source, destination)
}

#[cfg(unix)]
fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

#[cfg(not(unix))]
fn sync_directory(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(windows)]
fn replace_file(source: &Path, destination: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;

    #[link(name = "kernel32")]
    extern "system" {
        fn MoveFileExW(existing: *const u16, new: *const u16, flags: u32) -> i32;
    }

    let source: Vec<u16> = source.as_os_str().encode_wide().chain(Some(0)).collect();
    let destination: Vec<u16> = destination
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect();
    let succeeded = unsafe { MoveFileExW(source.as_ptr(), destination.as_ptr(), 0x1 | 0x8) };
    if succeeded == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflicting_duplicate_does_not_overwrite_the_committed_chunk() {
        let temp = tempfile::tempdir().unwrap();
        let storage = StorageManager::new(temp.path().to_path_buf()).unwrap();
        let original = b"original";
        let replacement = b"replaced";
        let mut transfer = storage
            .create(
                "file.bin".into(),
                original.len() as u64,
                original.len() as u32,
                sha256_bytes(original),
                ConflictPolicy::Fail,
            )
            .unwrap();
        let original_hash = sha256_bytes(original);
        storage
            .write_chunk(&mut transfer, 0, 0, original, &original_hash)
            .unwrap();

        let replacement_hash = sha256_bytes(replacement);
        assert!(matches!(
            storage.write_chunk(&mut transfer, 0, 0, replacement, &replacement_hash),
            Err(StorageError::ChunkConflict)
        ));

        storage.finalize(&mut transfer).unwrap();
        assert_eq!(fs::read(temp.path().join("file.bin")).unwrap(), original);
    }

    #[test]
    fn finalize_recovers_if_the_process_stopped_after_renaming_the_file() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        let storage = StorageManager::new(root.clone()).unwrap();
        let payload = b"complete";
        let mut transfer = storage
            .create(
                "file.bin".into(),
                payload.len() as u64,
                payload.len() as u32,
                sha256_bytes(payload),
                ConflictPolicy::Fail,
            )
            .unwrap();
        storage
            .write_chunk(&mut transfer, 0, 0, payload, &sha256_bytes(payload))
            .unwrap();

        transfer.finalized_path = Some("file.bin".into());
        transfer.metadata.status = TransferStatus::Finalizing;
        storage.persist(&transfer).unwrap();
        fs::rename(
            storage.part_path(transfer.metadata.transfer_id),
            root.join("file.bin"),
        )
        .unwrap();

        let restarted_storage = StorageManager::new(root.clone()).unwrap();
        let mut recovered = restarted_storage
            .load(transfer.metadata.transfer_id)
            .unwrap();
        let hash = restarted_storage.finalize(&mut recovered).unwrap();
        assert_eq!(hash, sha256_bytes(payload));
        assert_eq!(recovered.metadata.status, TransferStatus::Completed);
        assert_eq!(fs::read(root.join("file.bin")).unwrap(), payload);
    }
}
