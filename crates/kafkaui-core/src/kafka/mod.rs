//! Native Kafka client (no librdkafka): wire protocol from `kafka-protocol`,
//! blocking sockets, one pool of connections per broker. Every public call is
//! blocking and meant to run on a background thread.

mod client;
mod conn;
mod fetch;
mod partitioner;
mod search;
mod tail;

use std::sync::Arc;

use parking_lot::RwLock;

pub use client::{KafkaClient, PartitionMeta};
pub use partitioner::murmur2;
pub use search::{decode_cursor, encode_cursor};
pub use tail::{TailEvent, TailHandle, TailTarget};

/// The shared "current connection" (used by the UI and the MCP server).
#[derive(Clone, Default)]
pub struct ConnectionSlot(Arc<RwLock<Option<Arc<KafkaClient>>>>);

impl ConnectionSlot {
    pub fn get(&self) -> Option<Arc<KafkaClient>> {
        self.0.read().clone()
    }

    pub fn set(&self, client: Option<Arc<KafkaClient>>) {
        *self.0.write() = client;
    }

    pub fn is_connected(&self) -> bool {
        self.0.read().is_some()
    }

    pub fn bootstrap(&self) -> Option<String> {
        self.0.read().as_ref().map(|c| c.bootstrap().to_string())
    }
}
