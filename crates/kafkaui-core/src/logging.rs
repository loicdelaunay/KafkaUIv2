//! Minimal file logger (`kafkaui.log` next to the database).

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;

use parking_lot::Mutex;

struct FileLogger {
    file: Mutex<Option<File>>,
    level: log::LevelFilter,
}

impl log::Log for FileLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        // Our crates log at the configured level, dependencies only warnings.
        let ours = metadata.target().starts_with("kafkaui");
        let level = if ours { self.level } else { log::LevelFilter::Warn };
        metadata.level() <= level
    }

    fn log(&self, record: &log::Record) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let line = format!(
            "{} {:<5} [{}] {}\n",
            chrono::Local::now().format("%Y-%m-%d %H:%M:%S%.3f"),
            record.level(),
            record.target(),
            record.args()
        );
        if cfg!(debug_assertions) {
            eprint!("{line}");
        }
        if let Some(file) = self.file.lock().as_mut() {
            let _ = file.write_all(line.as_bytes());
        }
    }

    fn flush(&self) {
        if let Some(file) = self.file.lock().as_mut() {
            let _ = file.flush();
        }
    }
}

/// Installs the logger. The file is truncated when it grows over 5 MB.
pub fn init(path: &Path) {
    const MAX_SIZE: u64 = 5 * 1024 * 1024;
    let truncate = std::fs::metadata(path).map(|m| m.len() > MAX_SIZE).unwrap_or(false);
    let file = OpenOptions::new().create(true).append(!truncate).write(true).truncate(truncate).open(path).ok();
    let level = if cfg!(debug_assertions) { log::LevelFilter::Debug } else { log::LevelFilter::Info };
    let logger = FileLogger { file: Mutex::new(file), level };
    if log::set_boxed_logger(Box::new(logger)).is_ok() {
        log::set_max_level(level);
    }
}
