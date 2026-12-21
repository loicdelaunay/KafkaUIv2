use std::fmt;

/// The single error type surfaced to the UI. Messages are user readable.
#[derive(Debug, Clone)]
pub struct Error {
    message: String,
    /// The request reached the broker but no answer came back: it may have
    /// been applied (a produce must not be retried blindly).
    uncertain: bool,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn new(message: impl Into<String>) -> Self {
        Self { message: message.into(), uncertain: false }
    }

    /// Marks an error raised after the request was fully sent (see `is_uncertain`).
    pub(crate) fn uncertain(mut self) -> Self {
        self.uncertain = true;
        self
    }

    /// True when the broker may have applied the request despite the error.
    pub fn is_uncertain(&self) -> bool {
        self.uncertain
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// Prefix the message with some context ("Cannot read topic 'x': ...").
    pub fn context(self, context: impl fmt::Display) -> Self {
        Self { message: format!("{context}: {}", self.message), uncertain: self.uncertain }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::new(error.to_string())
    }
}

impl From<anyhow::Error> for Error {
    fn from(error: anyhow::Error) -> Self {
        Self::new(format!("{error:#}"))
    }
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::new(format!("database error: {error}"))
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::new(format!("JSON error: {error}"))
    }
}

/// Builds an [`Error`] with `format!` syntax.
#[macro_export]
macro_rules! err {
    ($($arg:tt)*) => {
        $crate::error::Error::new(format!($($arg)*))
    };
}

/// Readable message for a Kafka protocol error code.
pub fn kafka_error_message(code: i16) -> String {
    use kafka_protocol::error::ParseResponseErrorCode;
    match code.err() {
        Some(error) => {
            let name = format!("{error:?}");
            format!("{} ({name})", error)
        }
        None => "no error".to_string(),
    }
}
