use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub bind: String,
    pub data_dir: PathBuf,
    pub auth_token: String,
}

impl AppConfig {
    pub fn new(bind: String, data_dir: PathBuf, auth_token: String) -> Self {
        Self {
            bind,
            data_dir,
            auth_token,
        }
    }
}
