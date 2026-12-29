use std::path::{Path, PathBuf};
use thiserror::Error;
use walkdir::WalkDir;

#[derive(Debug, Error)]
pub enum ScannerError {
    #[error("Target path does not exist: {0}")]
    NotFound(PathBuf),
    #[error("I/O error during scan: {0}")]
    Io(#[from] std::io::Error),
    #[error("Path prefix strip error: {0}")]
    StripPrefix(#[from] std::path::StripPrefixError),
}

#[derive(Debug, Clone)]
pub struct ScannedFile {
    pub absolute_path: PathBuf,
    pub relative_path: String,
    pub size: u64,
}

pub fn scan_target_path(target: &Path) -> Result<Vec<ScannedFile>, ScannerError> {
    if !target.exists() {
        return Err(ScannerError::NotFound(target.to_path_buf()));
    }

    let mut results = Vec::new();

    if target.is_file() {
        let size = target.metadata()?.len();
        let file_name = target
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("file.bin")
            .to_string();

        results.push(ScannedFile {
            absolute_path: target.canonicalize().unwrap_or_else(|_| target.to_path_buf()),
            relative_path: file_name,
            size,
        });
        return Ok(results);
    }

    let base_dir = target.canonicalize().unwrap_or_else(|_| target.to_path_buf());

    for entry in WalkDir::new(&base_dir).into_iter().filter_map(|e| e.ok()) {
        let path = entry.path();
        if path.is_file() {
            let metadata = path.metadata()?;
            let rel = path.strip_prefix(&base_dir)?;
            let rel_str = rel.to_string_lossy().replace('\\', "/");

            results.push(ScannedFile {
                absolute_path: path.to_path_buf(),
                relative_path: rel_str,
                size: metadata.len(),
            });
        }
    }

    Ok(results)
}
