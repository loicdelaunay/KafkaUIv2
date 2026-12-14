use std::sync::Arc;

use serde::{Deserialize, Serialize};

/// A topic of the broker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicInfo {
    pub name: String,
    pub partitions: i32,
    pub replication_factor: i32,
    pub internal: bool,
}

/// Low/high watermarks of a topic (message count is `high - low`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicStats {
    pub messages: i64,
    pub partitions: Vec<PartitionOffsets>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionOffsets {
    pub partition: i32,
    pub low: i64,
    pub high: i64,
}

/// A decoded Kafka message. Key, value and header values are decoded by
/// [`crate::format::format_binary`]: printable UTF-8 text stays as is,
/// anything else is base64.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaMessage {
    pub topic: Arc<str>,
    pub partition: i32,
    pub offset: i64,
    /// Unix timestamp in milliseconds.
    pub timestamp: i64,
    pub key: Option<String>,
    pub value: Option<String>,
    pub headers: Vec<(String, String)>,
    /// Size in bytes of the raw value.
    pub value_size: usize,
}

impl KafkaMessage {
    /// Ordering used by the UI lists: most recent first.
    pub fn newest_first(a: &Self, b: &Self) -> std::cmp::Ordering {
        b.timestamp
            .cmp(&a.timestamp)
            .then_with(|| a.topic.cmp(&b.topic))
            .then_with(|| a.partition.cmp(&b.partition))
            .then_with(|| b.offset.cmp(&a.offset))
    }
}

/// State of a partition: log bounds and extreme timestamps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionOverview {
    pub partition: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub low: i64,
    pub high: i64,
    pub first_timestamp: Option<i64>,
    pub last_timestamp: Option<i64>,
}

/// Overview of a topic (volume, partitions, time range).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicOverview {
    pub topic: String,
    pub partitions: Vec<PartitionOverview>,
}

impl TopicOverview {
    pub fn total_messages(&self) -> i64 {
        self.partitions.iter().map(|p| (p.high - p.low).max(0)).sum()
    }
}

/// A broker of the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerInfo {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

/// Cluster level information.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterInfo {
    pub cluster_id: Option<String>,
    pub controller_id: i32,
    pub brokers: Vec<BrokerInfo>,
}

/// Search criteria. An empty criterion is ignored.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchRequest {
    /// Topics to read; empty means every non internal topic.
    pub topics: Vec<String>,
    pub text: Option<String>,
    pub search_in_key: bool,
    pub search_in_value: bool,
    pub search_in_headers: bool,
    pub case_sensitive: bool,
    pub regex: bool,
    pub partition: Option<i32>,
    /// Lower timestamp bound (ms, inclusive).
    pub from: Option<i64>,
    /// Upper timestamp bound (ms, inclusive).
    pub to: Option<i64>,
    pub max_scanned: usize,
    pub max_results: usize,
}

impl Default for SearchRequest {
    fn default() -> Self {
        Self {
            topics: Vec::new(),
            text: None,
            search_in_key: false,
            search_in_value: true,
            search_in_headers: false,
            case_sensitive: false,
            regex: false,
            partition: None,
            from: None,
            to: None,
            max_scanned: SEARCH_DEFAULT_MAX_SCANNED,
            max_results: SEARCH_DEFAULT_MAX_RESULTS,
        }
    }
}

pub const SEARCH_DEFAULT_MAX_SCANNED: usize = 20_000;
pub const SEARCH_MAX_MAX_SCANNED: usize = 200_000;
pub const SEARCH_DEFAULT_MAX_RESULTS: usize = 50;
pub const SEARCH_MAX_MAX_RESULTS: usize = 1_000;

/// Result of a (paginated) search, newest first.
#[derive(Debug, Clone, Default)]
pub struct SearchResult {
    pub messages: Vec<KafkaMessage>,
    pub scanned: usize,
    /// True when every message in range has been read.
    pub exhausted: bool,
    /// Resume position for the next page (older messages).
    pub next_cursor: Option<String>,
    pub unreadable_topics: Vec<String>,
    pub notice: Option<String>,
}

/// Outcome of a produce call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProduceResult {
    pub partition: i32,
    pub offset: i64,
}

/// A message to publish.
#[derive(Debug, Clone, Default)]
pub struct OutgoingMessage {
    pub topic: String,
    pub key: Option<String>,
    pub value: String,
    pub headers: Vec<(String, String)>,
    /// Explicit partition, otherwise key hash (murmur2) or round robin.
    pub partition: Option<i32>,
}

/// Result of clearing (deleting all records of) a topic.
#[derive(Debug, Clone)]
pub struct ClearResult {
    pub topic: String,
    pub error: Option<String>,
}
