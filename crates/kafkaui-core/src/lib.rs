//! KafkaUI core library.
//!
//! Everything that is not UI lives here so it can be unit tested without
//! compiling GPUI: the native Kafka client (built on `kafka-protocol`), the
//! message models and formatters, the `.proto` schema loader, the SQLite
//! storage, the embedded MCP server and the GitHub release updater.

pub mod error;
pub mod format;
pub mod jsonpath;
pub mod kafka;
pub mod logging;
pub mod mcp;
pub mod model;
pub mod paths;
pub mod proto;
pub mod storage;
pub mod updater;

pub use error::{Error, Result};
pub use kafka::{ConnectionSlot, KafkaClient, TailHandle};
pub use model::*;

/// Version of the running application (from Cargo.toml).
pub const APP_VERSION: &str = env!("CARGO_PKG_VERSION");

/// GitHub repository used for releases and the auto-updater.
pub const GITHUB_REPO: &str = "loicdelaunay/KafkaUIv2";
