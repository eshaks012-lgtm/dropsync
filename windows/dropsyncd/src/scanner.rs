use std::path::{Path, PathBuf};
use thiserror::Error;
use walkdir::{DirEntry, WalkDir};

#[derive(Debug, Clone)]
pub struct ScannedFile {
    pub absolute_path: PathBuf,
    pub relative_path: String,
    pub size: u64,
}

#[derive(Debug, Error)]
pub enum ScannerError {
    #[error("Input path does not exist: {0}")]
    NotFound(PathBuf),
    #[error("Unable to read input path: {0}")]
    Io(#[from] std::io::Error),
    #[error("Unable to scan directory: {0}")]
    Walk(#[from] walkdir::Error),
    #[error("A safe relative path could not be created")]
    InvalidRelativePath,
}

pub fn scan_target_path(target: &Path) -> Result<Vec<ScannedFile>, ScannerError> {
    if !target.exists() {
        return Err(ScannerError::NotFound(target.to_path_buf()));
    }

    let target = target.canonicalize()?;
    if target.is_file() {
        let name = target
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or(ScannerError::InvalidRelativePath)?
            .to_owned();
        let size = target.metadata()?.len();
        return Ok(vec![ScannedFile {
            absolute_path: target,
            relative_path: name,
            size,
        }]);
    }
    if !target.is_dir() {
        return Err(ScannerError::InvalidRelativePath);
    }

    let mut files = Vec::new();
    for entry in WalkDir::new(&target)
        .follow_links(false)
        .into_iter()
        .filter_entry(|entry| !is_symlink(entry))
    {
        let entry = entry?;
        if !entry.file_type().is_file() {
            continue;
        }
        let relative = entry
            .path()
            .strip_prefix(&target)
            .map_err(|_| ScannerError::InvalidRelativePath)?;
        let components = relative
            .components()
            .map(|component| {
                component
                    .as_os_str()
                    .to_str()
                    .ok_or(ScannerError::InvalidRelativePath)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let relative_path = components.join("/");
        if relative_path.is_empty() || relative_path.contains('\\') {
            return Err(ScannerError::InvalidRelativePath);
        }

        files.push(ScannedFile {
            absolute_path: entry.path().to_path_buf(),
            relative_path,
            size: entry.metadata()?.len(),
        });
    }
    files.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    Ok(files)
}

fn is_symlink(entry: &DirEntry) -> bool {
    entry.file_type().is_symlink()
}
