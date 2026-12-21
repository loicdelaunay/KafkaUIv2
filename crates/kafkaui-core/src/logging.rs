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

/// Text of a panic payload.
pub fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        text.to_string()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "panique sans message".to_string()
    }
}

/// File written when the UI thread panics (the application closes): its text
/// is shown at the next start.
pub fn crash_marker_path() -> std::path::PathBuf {
    crate::paths::data_dir().join("kafkaui-crash.txt")
}

/// Logs every panic (location, thread, and the backtrace in debug builds) in
/// `kafkaui.log`: release builds have no console to print it.
pub fn install_panic_hook() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let message = panic_message(info.payload());
        let location = info.location().map(|l| format!("{}:{}", l.file(), l.line())).unwrap_or_default();
        let thread = std::thread::current();
        let thread_name = thread.name().unwrap_or("sans nom");
        if cfg!(debug_assertions) {
            log::error!(
                "panic in thread '{thread_name}' at {location}: {message}\n{}",
                std::backtrace::Backtrace::force_capture()
            );
        } else {
            log::error!("panic in thread '{thread_name}' at {location}: {message}");
        }
        if thread_name == "main" {
            let _ = std::fs::write(crash_marker_path(), format!("{message} ({location})"));
        }
        default_hook(info);
    }));
}
