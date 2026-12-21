//! Application file locations. The SQLite database lives next to the
//! executable (portable app); when that folder is not writable we fall back to
//! `%LOCALAPPDATA%\KafkaUI`.

use std::path::{Path, PathBuf};

pub const DB_FILE_NAME: &str = "kafkaui.db";
pub const LOG_FILE_NAME: &str = "kafkaui.log";

/// Folder of the running executable.
pub fn exe_dir() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Folder used for the database and the log file (resolved once: checking
/// that the exe folder is writable creates a file).
pub fn data_dir() -> PathBuf {
    static DIR: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    DIR.get_or_init(resolve_data_dir).clone()
}

fn resolve_data_dir() -> PathBuf {
    let dir = exe_dir();
    if is_writable(&dir) {
        return dir;
    }
    let fallback =
        std::env::var_os("LOCALAPPDATA").map(PathBuf::from).unwrap_or_else(std::env::temp_dir).join("KafkaUI");
    let _ = std::fs::create_dir_all(&fallback);
    fallback
}

pub fn db_path() -> PathBuf {
    data_dir().join(DB_FILE_NAME)
}

pub fn log_path() -> PathBuf {
    data_dir().join(LOG_FILE_NAME)
}

fn is_writable(dir: &Path) -> bool {
    let probe = dir.join(".kafkaui-write-test");
    match std::fs::write(&probe, b"") {
        Ok(()) => {
            let _ = std::fs::remove_file(&probe);
            true
        }
        Err(_) => false,
    }
}
