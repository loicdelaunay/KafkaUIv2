use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::BytesMut;
use indexmap::IndexMap;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    BrokerId, CreateTopicsRequest, DeleteRecordsRequest, DeleteTopicsRequest, ListOffsetsRequest, MetadataRequest,
    MetadataResponse, ProduceRequest, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
use parking_lot::{Mutex, RwLock};

use super::conn::{ConnPool, Connection};
use super::fetch::FetchRange;
use super::partitioner::partition_for_key;
use crate::error::{Error, Result, kafka_error_message};
use crate::format::format_binary;
use crate::model::*;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const METADATA_CAP: i16 = 12;
const LIST_OFFSETS_CAP: i16 = 7;
const PRODUCE_CAP: i16 = 11;
const DELETE_RECORDS_CAP: i16 = 2;
const CREATE_TOPICS_CAP: i16 = 7;
const DELETE_TOPICS_CAP: i16 = 5;

const RETRIES: u32 = 8;
const NOT_CONTROLLER: i16 = 41;

pub(crate) const EARLIEST: i64 = -2;
pub(crate) const LATEST: i64 = -1;

/// Partition of a topic with its current leader.
#[derive(Debug, Clone)]
pub struct PartitionMeta {
    pub topic: Arc<str>,
    pub partition: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
}

pub(crate) type PartKey = (Arc<str>, i32);

#[derive(Default)]
struct ClusterState {
    brokers: BTreeMap<i32, BrokerInfo>,
    controller_id: i32,
    cluster_id: Option<String>,
    /// Brokers whose advertised address is unreachable and that are reached
    /// through the bootstrap address instead (single broker docker setups).
    via_bootstrap: HashSet<i32>,
}

pub struct KafkaClient {
    bootstrap: String,
    bootstrap_pool: Arc<ConnPool>,
    state: RwLock<ClusterState>,
    pools: Mutex<HashMap<String, Arc<ConnPool>>>,
    round_robin: AtomicUsize,
}

impl KafkaClient {
    /// Connects to the first reachable bootstrap server and loads the cluster
    /// metadata (fails with a readable message when no broker answers).
    pub fn connect(bootstrap: &str) -> Result<Self> {
        let addresses = parse_bootstrap(bootstrap);
        if addresses.is_empty() {
            return Err(Error::new("Saisissez l'adresse d'au moins un broker (ex : localhost:9092)."));
        }
        let mut last_error = None;
        for address in &addresses {
            let pool = Arc::new(ConnPool::new(address.clone()));
            match pool.take() {
                Ok(conn) => {
                    pool.give_back(conn);
                    let client = Self {
                        bootstrap: bootstrap.trim().to_string(),
                        bootstrap_pool: pool,
                        state: RwLock::new(ClusterState::default()),
                        pools: Mutex::new(HashMap::new()),
                        round_robin: AtomicUsize::new(rand::random::<u32>() as usize),
                    };
                    client.metadata(Some(Vec::new()), false)?;
                    log::info!("connected to {bootstrap}");
                    return Ok(client);
                }
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error
            .unwrap_or_else(|| Error::new("no broker"))
            .context(format!("Impossible de se connecter à '{}'", bootstrap.trim())))
    }

    pub fn bootstrap(&self) -> &str {
        &self.bootstrap
    }

    // ----------------------------------------------------------------- routing

    pub(crate) fn pool_for(&self, node_id: i32) -> Arc<ConnPool> {
        let state = self.state.read();
        if state.via_bootstrap.contains(&node_id) {
            return self.bootstrap_pool.clone();
        }
        let Some(broker) = state.brokers.get(&node_id) else {
            return self.bootstrap_pool.clone();
        };
        let addr = format!("{}:{}", broker.host, broker.port);
        drop(state);
        if addr == self.bootstrap_pool.addr() {
            return self.bootstrap_pool.clone();
        }
        self.pools.lock().entry(addr.clone()).or_insert_with(|| Arc::new(ConnPool::new(addr))).clone()
    }

    /// Runs `f` on a connection to `node_id`. When the advertised address of a
    /// single broker cluster is unreachable, the bootstrap address is used.
    pub(crate) fn with_broker<T>(&self, node_id: i32, mut f: impl FnMut(&mut Connection) -> Result<T>) -> Result<T> {
        let pool = self.pool_for(node_id);
        match pool.with(&mut f) {
            Err(error)
                if is_connect_error(&error) && !Arc::ptr_eq(&pool, &self.bootstrap_pool) && self.single_broker() =>
            {
                let result = self.bootstrap_pool.with(&mut f);
                if result.is_ok() {
                    log::warn!("broker {node_id} unreachable at {}, using bootstrap address", pool.addr());
                    self.state.write().via_bootstrap.insert(node_id);
                }
                result
            }
            other => other,
        }
    }

    /// Opens a dedicated connection to `node_id` (used by live tails).
    pub(crate) fn open_dedicated(&self, node_id: i32) -> Result<Connection> {
        let pool = self.pool_for(node_id);
        match Connection::open(pool.addr()) {
            Err(error) if is_connect_error(&error) && self.single_broker() => {
                Connection::open(self.bootstrap_pool.addr())
            }
            other => other,
        }
    }

    /// Runs `f` on any reachable broker (bootstrap first).
    /// Runs an admin request on the controller (required by ZooKeeper based
    /// clusters; KRaft brokers forward it anyway), falling back to any broker.
    fn with_controller<T>(&self, mut f: impl FnMut(&mut Connection) -> Result<T>) -> Result<T> {
        let controller = {
            let state = self.state.read();
            Some(state.controller_id).filter(|id| *id >= 0 && state.brokers.contains_key(id))
        };
        if let Some(id) = controller {
            match self.with_broker(id, &mut f) {
                Err(error) if is_connect_error(&error) => {}
                other => return other,
            }
        }
        self.with_any(f)
    }

    fn with_any<T>(&self, mut f: impl FnMut(&mut Connection) -> Result<T>) -> Result<T> {
        match self.bootstrap_pool.with(&mut f) {
            Ok(value) => Ok(value),
            Err(error) if is_connect_error(&error) => {
                let ids: Vec<i32> = self.state.read().brokers.keys().copied().collect();
                for id in ids {
                    if let Ok(value) = self.with_broker(id, &mut f) {
                        return Ok(value);
                    }
                }
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    fn single_broker(&self) -> bool {
        self.state.read().brokers.len() <= 1
    }

    /// Runs `f` for each leader group in parallel and collects the results.
    pub(crate) fn per_leader<I: Send, T: Send>(
        &self,
        groups: Vec<(i32, I)>,
        f: impl Fn(&Self, i32, I) -> Result<T> + Sync,
    ) -> Vec<(i32, Result<T>)> {
        if groups.len() <= 1 {
            return groups.into_iter().map(|(leader, item)| (leader, f(self, leader, item))).collect();
        }
        std::thread::scope(|scope| {
            let handles: Vec<_> = groups
                .into_iter()
                .map(|(leader, item)| {
                    let f = &f;
                    (leader, scope.spawn(move || f(self, leader, item)))
                })
                .collect();
            handles
                .into_iter()
                .map(|(leader, handle)| {
                    let result = handle.join().unwrap_or_else(|_| Err(Error::new("internal error (thread panicked)")));
                    (leader, result)
                })
                .collect()
        })
    }

    // ---------------------------------------------------------------- metadata

    /// Raw metadata request. `None` = every topic, `Some(vec![])` = no topic.
    pub fn metadata(&self, topics: Option<Vec<String>>, auto_create: bool) -> Result<MetadataResponse> {
        let request = MetadataRequest::default()
            .with_topics(topics.map(|names| {
                names
                    .into_iter()
                    .map(|name| MetadataRequestTopic::default().with_name(Some(topic_name(&name))))
                    .collect()
            }))
            .with_allow_auto_topic_creation(auto_create);
        let (_, response) = self.with_any(|conn| conn.send(&request, METADATA_CAP, REQUEST_TIMEOUT))?;
        let mut state = self.state.write();
        state.brokers = response
            .brokers
            .iter()
            .map(|b| {
                (
                    b.node_id.0,
                    BrokerInfo {
                        node_id: b.node_id.0,
                        host: b.host.to_string(),
                        port: b.port,
                        rack: b.rack.as_ref().map(|r| r.to_string()),
                    },
                )
            })
            .collect();
        state.controller_id = response.controller_id.0;
        state.cluster_id = response.cluster_id.as_ref().map(|c| c.to_string());
        Ok(response)
    }

    /// Lists the topics of the broker (internal ones flagged).
    pub fn list_topics(&self) -> Result<Vec<TopicInfo>> {
        let response = self
            .metadata(None, false)
            .map_err(|e| e.context(format!("Impossible de lister les topics de '{}'", self.bootstrap)))?;
        let mut topics: Vec<TopicInfo> = response
            .topics
            .iter()
            .filter(|t| t.error_code == 0)
            .filter_map(|t| {
                let name = t.name.as_ref()?.0.to_string();
                Some(TopicInfo {
                    internal: t.is_internal || name.starts_with('_'),
                    partitions: t.partitions.len() as i32,
                    replication_factor: t.partitions.first().map(|p| p.replica_nodes.len() as i32).unwrap_or(-1),
                    name,
                })
            })
            .collect();
        topics.sort_by_key(|a| a.name.to_lowercase());
        log::info!("listed {} topic(s) from {}", topics.len(), self.bootstrap);
        Ok(topics)
    }

    /// Cluster information (brokers, controller, id).
    pub fn cluster_info(&self) -> Result<ClusterInfo> {
        self.metadata(Some(Vec::new()), false)?;
        let state = self.state.read();
        Ok(ClusterInfo {
            cluster_id: state.cluster_id.clone(),
            controller_id: state.controller_id,
            brokers: state.brokers.values().cloned().collect(),
        })
    }

    /// Partitions (and leaders) of the given topics. Unknown topics are
    /// returned in the second element.
    pub fn partitions(&self, topics: &[String]) -> Result<(Vec<PartitionMeta>, Vec<String>)> {
        let response = self.metadata(Some(topics.to_vec()), false)?;
        let mut parts = Vec::new();
        let mut unknown = Vec::new();
        let mut seen = HashSet::new();
        for topic in &response.topics {
            let Some(name) = topic.name.as_ref().map(|n| n.0.to_string()) else {
                continue;
            };
            seen.insert(name.clone());
            if topic.error_code != 0 || topic.partitions.is_empty() {
                unknown.push(name);
                continue;
            }
            let arc: Arc<str> = Arc::from(name.as_str());
            for p in &topic.partitions {
                parts.push(PartitionMeta {
                    topic: arc.clone(),
                    partition: p.partition_index,
                    leader: p.leader_id.0,
                    replicas: p.replica_nodes.iter().map(|r| r.0).collect(),
                    isr: p.isr_nodes.iter().map(|r| r.0).collect(),
                });
            }
        }
        for topic in topics {
            if !seen.contains(topic) && !unknown.contains(topic) {
                unknown.push(topic.clone());
            }
        }
        parts.sort_by(|a, b| a.topic.cmp(&b.topic).then(a.partition.cmp(&b.partition)));
        Ok((parts, unknown))
    }

    /// Names of every non internal topic.
    pub fn topic_names(&self) -> Result<Vec<String>> {
        Ok(self.list_topics()?.into_iter().filter(|t| !t.internal).map(|t| t.name).collect())
    }

    // ----------------------------------------------------------------- offsets

    /// Offsets for a timestamp (`EARLIEST`, `LATEST` or a time in ms) per partition.
    /// Transient errors (leader election, topic being created) are retried with a
    /// metadata refresh; partitions still in error are omitted.
    pub(crate) fn list_offsets(&self, parts: &[PartitionMeta], timestamp: i64) -> Result<HashMap<PartKey, i64>> {
        let mut out: HashMap<PartKey, i64> = HashMap::with_capacity(parts.len());
        let mut pending: Vec<PartitionMeta> = parts.to_vec();
        let mut first_error = None;
        for attempt in 0..RETRIES {
            let (found, retry, error) = self.list_offsets_once(&pending, timestamp);
            out.extend(found);
            first_error = first_error.or(error);
            if retry.is_empty() || attempt + 1 == RETRIES {
                break;
            }
            std::thread::sleep(retry_backoff(attempt));
            pending = self.refresh_leaders(retry);
            if attempt >= 2 {
                // Offline partitions (no leader) won't come back in a few
                // hundred ms: stop waiting for them so one offline partition
                // does not slow every topic refresh down.
                pending.retain(|p| p.leader >= 0);
                if pending.is_empty() {
                    break;
                }
            }
        }
        if out.is_empty()
            && let Some(error) = first_error
        {
            return Err(error);
        }
        Ok(out)
    }

    /// One ListOffsets round: (offsets, partitions to retry, first hard error).
    fn list_offsets_once(
        &self,
        parts: &[PartitionMeta],
        timestamp: i64,
    ) -> (HashMap<PartKey, i64>, Vec<PartitionMeta>, Option<Error>) {
        let mut groups: BTreeMap<i32, Vec<&PartitionMeta>> = BTreeMap::new();
        for part in parts {
            groups.entry(part.leader).or_default().push(part);
        }
        let groups: Vec<(i32, Vec<&PartitionMeta>)> = groups.into_iter().collect();
        let results = self.per_leader(groups, |client, leader, group| {
            let mut by_topic: BTreeMap<Arc<str>, Vec<i32>> = BTreeMap::new();
            for part in &group {
                by_topic.entry(part.topic.clone()).or_default().push(part.partition);
            }
            let request = ListOffsetsRequest::default()
                .with_replica_id(BrokerId(-1))
                .with_isolation_level(0)
                .with_timeout_ms(REQUEST_TIMEOUT.as_millis() as i32)
                .with_topics(
                    by_topic
                        .into_iter()
                        .map(|(topic, partitions)| {
                            ListOffsetsTopic::default().with_name(topic_name(&topic)).with_partitions(
                                partitions
                                    .into_iter()
                                    .map(|p| {
                                        ListOffsetsPartition::default()
                                            .with_partition_index(p)
                                            .with_current_leader_epoch(-1)
                                            .with_timestamp(timestamp)
                                    })
                                    .collect(),
                            )
                        })
                        .collect(),
                );
            let (_, response) =
                client.with_broker(leader, |conn| conn.send(&request, LIST_OFFSETS_CAP, REQUEST_TIMEOUT))?;
            let mut ok = Vec::new();
            let mut failed = Vec::new();
            for topic in response.topics {
                let name: Arc<str> = Arc::from(topic.name.0.as_str());
                for p in topic.partitions {
                    if p.error_code == 0 {
                        ok.push(((name.clone(), p.partition_index), p.offset));
                    } else {
                        log::debug!(
                            "list offsets {}[{}]: {}",
                            name,
                            p.partition_index,
                            kafka_error_message(p.error_code)
                        );
                        failed.push(((name.clone(), p.partition_index), p.error_code));
                    }
                }
            }
            Ok((ok, failed))
        });
        let mut found = HashMap::new();
        let mut retry = Vec::new();
        let mut first_error = None;
        for (leader, result) in results {
            match result {
                Ok((ok, failed)) => {
                    found.extend(ok);
                    for (key, code) in failed {
                        if is_retriable(code)
                            && let Some(part) = parts.iter().find(|p| p.topic == key.0 && p.partition == key.1)
                        {
                            retry.push(part.clone());
                        }
                    }
                }
                Err(error) => {
                    // Network failure: retry every partition of this leader.
                    retry.extend(parts.iter().filter(|p| p.leader == leader).cloned());
                    first_error = first_error.or(Some(error));
                }
            }
        }
        // Normalise keys to the Arc<str> instances used by the callers.
        let mut normalised = HashMap::with_capacity(found.len());
        for part in parts {
            if let Some(offset) = found.get(&(part.topic.clone(), part.partition)) {
                normalised.insert((part.topic.clone(), part.partition), *offset);
            }
        }
        (normalised, retry, first_error)
    }

    /// Re-reads the leaders of the given partitions (keeps the old metadata on failure).
    pub(crate) fn refresh_leaders(&self, parts: Vec<PartitionMeta>) -> Vec<PartitionMeta> {
        let mut topics: Vec<String> = parts.iter().map(|p| p.topic.to_string()).collect();
        topics.sort();
        topics.dedup();
        match self.partitions(&topics) {
            Ok((fresh, _)) => {
                let fresh: HashMap<(&str, i32), &PartitionMeta> =
                    fresh.iter().map(|f| ((&*f.topic, f.partition), f)).collect();
                parts
                    .into_iter()
                    .map(|old| match fresh.get(&(&*old.topic, old.partition)) {
                        Some(f) => PartitionMeta { topic: old.topic.clone(), ..(*f).clone() },
                        None => old,
                    })
                    .collect()
            }
            Err(_) => parts,
        }
    }

    /// Low and high watermarks of each partition.
    pub fn watermarks(&self, parts: &[PartitionMeta]) -> Result<HashMap<PartKey, (i64, i64)>> {
        let (low, high) = std::thread::scope(|scope| {
            let low = scope.spawn(|| self.list_offsets(parts, EARLIEST));
            let high = self.list_offsets(parts, LATEST);
            (low.join().unwrap_or_else(|_| Err(Error::new("internal error"))), high)
        });
        let (low, high) = (low?, high?);
        let mut out = HashMap::with_capacity(parts.len());
        for part in parts {
            let key = (part.topic.clone(), part.partition);
            if let Some(h) = high.get(&key) {
                let l = low.get(&key).copied().unwrap_or(0);
                out.insert(key, (l.min(*h), *h));
            }
        }
        Ok(out)
    }

    /// Message count and watermarks for each topic.
    pub fn topic_stats(&self, topics: &[String]) -> Result<HashMap<String, TopicStats>> {
        let (parts, _) = self.partitions(topics)?;
        let marks = self.watermarks(&parts)?;
        let mut out: HashMap<String, TopicStats> = HashMap::new();
        for part in &parts {
            if let Some((low, high)) = marks.get(&(part.topic.clone(), part.partition)) {
                let stats = out.entry(part.topic.to_string()).or_default();
                stats.messages += (high - low).max(0);
                stats.partitions.push(PartitionOffsets { partition: part.partition, low: *low, high: *high });
            }
        }
        Ok(out)
    }

    // ----------------------------------------------------------------- reading

    /// The `count` latest messages of each partition of the given topics, in
    /// one pass (one fetch per leader and round). Ordered by timestamp, oldest
    /// first. Unknown topics are ignored and returned separately.
    pub fn latest_messages(&self, topics: &[String], count: usize) -> Result<(Vec<KafkaMessage>, Vec<String>)> {
        let count = count.max(1) as i64;
        let (parts, unknown) = self.partitions(topics)?;
        if parts.is_empty() {
            return Ok((Vec::new(), unknown));
        }
        let marks = self.watermarks(&parts)?;
        let records = self.latest_records(&parts, &marks, count)?;
        let mut messages: Vec<KafkaMessage> = records
            .into_iter()
            .flat_map(|((topic, partition), records)| {
                records.into_iter().map(move |r| to_message(&topic, partition, r))
            })
            .collect();
        messages.sort_by(|a, b| {
            a.timestamp
                .cmp(&b.timestamp)
                .then_with(|| a.topic.cmp(&b.topic))
                .then(a.partition.cmp(&b.partition))
                .then(a.offset.cmp(&b.offset))
        });
        log::info!("read {} message(s) from {} topic(s)", messages.len(), topics.len());
        Ok((messages, unknown))
    }

    /// The `count` latest records of each partition. Offsets without a record
    /// (transaction markers, compaction) are skipped by widening the window
    /// backwards a few times.
    fn latest_records(
        &self,
        parts: &[PartitionMeta],
        marks: &HashMap<PartKey, (i64, i64)>,
        count: i64,
    ) -> Result<HashMap<PartKey, Vec<Record>>> {
        const WIDENINGS: usize = 3;
        let max_bytes = (count.saturating_mul(2048)).min(i32::MAX as i64) as i32;
        let mut out: HashMap<PartKey, Vec<Record>> = HashMap::new();
        // (partition, start of the window read so far)
        let mut windows: Vec<(&PartitionMeta, i64, i64)> = parts
            .iter()
            .filter_map(|part| {
                let (low, high) = *marks.get(&(part.topic.clone(), part.partition))?;
                (high > low).then_some((part, low, high))
            })
            .collect();
        let mut first_round = true;
        for round in 0..=WIDENINGS {
            if windows.is_empty() {
                break;
            }
            let ranges: Vec<FetchRange> = windows
                .iter()
                .map(|&(part, low, end)| {
                    let have = out.get(&(part.topic.clone(), part.partition)).map_or(0, |r| r.len() as i64);
                    let missing = (count - have).max(1);
                    // Each widening looks further back than the previous one.
                    let span = if first_round { missing } else { missing.saturating_mul(4 << round).max(64) };
                    FetchRange::new(part, (end - span).max(low), end).with_max_bytes(max_bytes)
                })
                .collect();
            let starts: HashMap<PartKey, i64> =
                ranges.iter().map(|r| ((r.topic.clone(), r.partition), r.start)).collect();
            let read =
                if first_round { self.fetch_ranges(ranges)? } else { self.fetch_ranges(ranges).unwrap_or_default() };
            first_round = false;
            for (key, mut records) in read {
                let entry = out.entry(key).or_default();
                records.append(entry);
                *entry = records;
            }
            windows = windows
                .into_iter()
                .filter_map(|(part, low, _)| {
                    let key = (part.topic.clone(), part.partition);
                    let start = *starts.get(&key)?;
                    let have = out.get(&key).map_or(0, |r| r.len() as i64);
                    (have < count && start > low).then_some((part, low, start))
                })
                .collect();
        }
        for records in out.values_mut() {
            records.sort_by_key(|r| r.offset);
            records.dedup_by_key(|r| r.offset);
            let extra = records.len().saturating_sub(count as usize);
            records.drain(..extra);
        }
        Ok(out)
    }

    /// Reads one message (topic, partition, offset). `None` when the offset is
    /// outside the log (deleted or compacted).
    pub fn get_message(&self, topic: &str, partition: i32, offset: i64) -> Result<Option<KafkaMessage>> {
        let (parts, _) = self.partitions(&[topic.to_string()])?;
        let part = parts
            .into_iter()
            .find(|p| p.partition == partition)
            .ok_or_else(|| Error::new(format!("Le topic '{topic}' n'a pas de partition {partition}.")))?;
        let marks = self.watermarks(std::slice::from_ref(&part))?;
        let Some((low, high)) = marks.get(&(part.topic.clone(), partition)).copied() else {
            return Ok(None);
        };
        if offset < low || offset >= high {
            return Ok(None);
        }
        let mut records = self.fetch_ranges(vec![FetchRange::new(&part, offset, offset + 1).with_limit(1)])?;
        Ok(records
            .remove(&(part.topic.clone(), partition))
            .and_then(|mut r| r.pop())
            .filter(|r| r.offset == offset)
            .map(|r| to_message(&part.topic, partition, r)))
    }

    /// Describes a topic: bounds and first/last timestamps of each partition.
    pub fn topic_overview(&self, topic: &str) -> Result<TopicOverview> {
        let (parts, unknown) = self.partitions(&[topic.to_string()])?;
        if parts.is_empty() {
            return Err(Error::new(format!(
                "Impossible de lire le topic '{topic}' : {}",
                if unknown.is_empty() { "aucune partition" } else { "topic inconnu" }
            )));
        }
        let marks = self.watermarks(&parts)?;
        let firsts: Vec<FetchRange> = parts
            .iter()
            .filter_map(|p| {
                let (low, high) = *marks.get(&(p.topic.clone(), p.partition))?;
                (high > low).then(|| FetchRange::new(p, low, high).with_limit(1))
            })
            .collect();
        let (firsts, lasts) = std::thread::scope(|scope| {
            let f = scope.spawn(|| self.fetch_ranges(firsts));
            let l = self.latest_records(&parts, &marks, 1);
            (f.join().unwrap_or_else(|_| Err(Error::new("internal error"))), l)
        });
        let (firsts, lasts) = (firsts.unwrap_or_default(), lasts.unwrap_or_default());
        let partitions = parts
            .iter()
            .map(|p| {
                let key = (p.topic.clone(), p.partition);
                let (low, high) = marks.get(&key).copied().unwrap_or((0, 0));
                PartitionOverview {
                    partition: p.partition,
                    leader: p.leader,
                    replicas: p.replicas.clone(),
                    isr: p.isr.clone(),
                    low,
                    high,
                    first_timestamp: firsts.get(&key).and_then(|r| r.first()).map(|r| r.timestamp),
                    last_timestamp: lasts.get(&key).and_then(|r| r.last()).map(|r| r.timestamp),
                }
            })
            .collect();
        Ok(TopicOverview { topic: topic.to_string(), partitions })
    }

    // ----------------------------------------------------------------- writing

    /// Publishes one message. An unknown topic is created when the broker
    /// allows it (`auto.create.topics.enable`).
    pub fn produce(&self, message: &OutgoingMessage) -> Result<ProduceResult> {
        let topic = message.topic.trim();
        if topic.is_empty() {
            return Err(Error::new("Le nom du topic est obligatoire."));
        }
        let context = || format!("Impossible de publier sur '{topic}'");
        let mut parts = self.partitions_for_produce(topic).map_err(|e| e.context(context()))?;
        // The target partition is chosen once and kept across retries.
        let partition_id = match message.partition {
            Some(p) => {
                if !parts.iter().any(|meta| meta.partition == p) {
                    return Err(Error::new(format!("{} : la partition {p} n'existe pas", context())));
                }
                p
            }
            None => match message.key.as_deref().filter(|k| !k.is_empty()) {
                // Same choice as the Java client: murmur2 over the partition ids
                // (partitions are numbered 0..n).
                Some(key) => partition_for_key(key.as_bytes(), parts.len() as i32),
                None => {
                    let available: Vec<i32> = parts.iter().filter(|p| p.leader >= 0).map(|p| p.partition).collect();
                    let pool =
                        if available.is_empty() { parts.iter().map(|p| p.partition).collect() } else { available };
                    pool[self.round_robin.fetch_add(1, Ordering::Relaxed) % pool.len()]
                }
            },
        };

        let mut headers = IndexMap::new();
        for (name, value) in &message.headers {
            if !name.trim().is_empty() {
                headers.insert(
                    StrBytes::from_string(name.trim().to_string()),
                    Some(bytes::Bytes::from(value.clone().into_bytes())),
                );
            }
        }
        let record = Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: -1,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: TimestampType::Creation,
            offset: 0,
            sequence: -1,
            timestamp: chrono::Utc::now().timestamp_millis(),
            key: message.key.as_ref().filter(|k| !k.is_empty()).map(|k| bytes::Bytes::from(k.clone().into_bytes())),
            value: Some(bytes::Bytes::from(message.value.clone().into_bytes())),
            headers,
        };
        let mut batch = BytesMut::new();
        RecordBatchEncoder::encode(
            &mut batch,
            std::iter::once(&record),
            &RecordEncodeOptions { version: 2, compression: Compression::None },
        )
        .map_err(|e| Error::new(format!("{} : encodage impossible ({e})", context())))?;
        let batch = batch.freeze();
        let request = ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(REQUEST_TIMEOUT.as_millis() as i32)
            .with_topic_data(vec![TopicProduceData::default().with_name(topic_name(topic)).with_partition_data(vec![
                PartitionProduceData::default().with_index(partition_id).with_records(Some(batch)),
            ])]);

        let mut last_error = None;
        for attempt in 0..RETRIES {
            if attempt > 0 {
                std::thread::sleep(retry_backoff(attempt));
                if let Ok(fresh) = self.partitions_for_produce(topic) {
                    parts = fresh;
                }
            }
            let Some(leader) = parts.iter().find(|p| p.partition == partition_id).map(|p| p.leader) else {
                continue;
            };
            if leader < 0 {
                last_error = Some(Error::new(format!(
                    "{} : la partition {partition_id} n'a pas de leader (hors ligne)",
                    context()
                )));
                continue;
            }
            let response = match self.with_broker(leader, |conn| conn.send(&request, PRODUCE_CAP, REQUEST_TIMEOUT)) {
                Ok((_, response)) => response,
                Err(error) if error.is_uncertain() => {
                    // Sending again could publish the message twice.
                    return Err(Error::new(format!(
                        "{} : {error} — le message a peut-être été publié, vérifiez le topic avant de renvoyer",
                        context()
                    )));
                }
                Err(error) => {
                    last_error = Some(error.context(context()));
                    continue;
                }
            };
            let result = response
                .responses
                .first()
                .and_then(|t| t.partition_responses.first())
                .ok_or_else(|| Error::new(format!("{} : réponse vide du broker", context())))?;
            if result.error_code == 0 {
                log::info!("produced 1 message to {topic}[{partition_id}]@{}", result.base_offset);
                return Ok(ProduceResult { partition: partition_id, offset: result.base_offset });
            }
            let detail = result.error_message.as_ref().map(|m| format!(" — {m}")).unwrap_or_default();
            let error = Error::new(format!("{} : {}{detail}", context(), kafka_error_message(result.error_code)));
            // 7 = REQUEST_TIMED_OUT and 20 = NOT_ENOUGH_REPLICAS_AFTER_APPEND:
            // the record is already in the leader's log, a retry would duplicate it.
            if !is_retriable(result.error_code) || matches!(result.error_code, 7 | 20) {
                return Err(error);
            }
            log::debug!("produce retry {attempt}: {error}");
            last_error = Some(error);
        }
        Err(last_error.unwrap_or_else(|| Error::new(format!("{} : aucun leader disponible", context()))))
    }

    fn partitions_for_produce(&self, topic: &str) -> Result<Vec<PartitionMeta>> {
        for attempt in 0..12 {
            let response = self.metadata(Some(vec![topic.to_string()]), true)?;
            let meta = response.topics.iter().find(|t| t.name.as_ref().map(|n| n.0.as_str() == topic).unwrap_or(false));
            if let Some(meta) = meta {
                // A freshly created topic has no leaders for a moment; a partition
                // still offline after a few attempts is reported when used.
                let ready = meta.error_code == 0
                    && !meta.partitions.is_empty()
                    && (attempt >= 3 || meta.partitions.iter().all(|p| p.leader_id.0 >= 0));
                if ready {
                    let arc: Arc<str> = Arc::from(topic);
                    let mut parts: Vec<PartitionMeta> = meta
                        .partitions
                        .iter()
                        .map(|p| PartitionMeta {
                            topic: arc.clone(),
                            partition: p.partition_index,
                            leader: p.leader_id.0,
                            replicas: p.replica_nodes.iter().map(|r| r.0).collect(),
                            isr: p.isr_nodes.iter().map(|r| r.0).collect(),
                        })
                        .collect();
                    parts.sort_by_key(|p| p.partition);
                    return Ok(parts);
                }
                // 3 = UNKNOWN_TOPIC_OR_PARTITION, 5 = LEADER_NOT_AVAILABLE (creation in progress)
                let retriable = matches!(meta.error_code, 0 | 3 | 5);
                if !retriable || (meta.error_code == 3 && attempt >= 3) {
                    return Err(Error::new(if meta.error_code == 3 {
                        "le topic n'existe pas et le broker n'autorise pas sa création automatique".to_string()
                    } else {
                        kafka_error_message(meta.error_code)
                    }));
                }
            }
            std::thread::sleep(Duration::from_millis(250));
        }
        Err(Error::new("le topic n'est pas disponible (création en cours ?)"))
    }

    /// Deletes every record of the topic (DeleteRecords up to the high watermark).
    pub fn clear_topic(&self, topic: &str) -> Result<()> {
        let context = || format!("Impossible de vider le topic '{topic}'");
        let (parts, unknown) = self.partitions(&[topic.to_string()]).map_err(|e| e.context(context()))?;
        if parts.is_empty() {
            return Err(Error::new(format!(
                "{} : {}",
                context(),
                if unknown.is_empty() { "aucune partition" } else { "topic inconnu" }
            )));
        }
        let mut groups: BTreeMap<i32, Vec<i32>> = BTreeMap::new();
        for part in &parts {
            groups.entry(part.leader).or_default().push(part.partition);
        }
        let groups: Vec<_> = groups.into_iter().collect();
        let results = self.per_leader(groups, |client, leader, partitions| {
            let request =
                DeleteRecordsRequest::default().with_timeout_ms(REQUEST_TIMEOUT.as_millis() as i32).with_topics(vec![
                    DeleteRecordsTopic::default().with_name(topic_name(topic)).with_partitions(
                        partitions
                            .iter()
                            .map(|p| DeleteRecordsPartition::default().with_partition_index(*p).with_offset(-1))
                            .collect(),
                    ),
                ]);
            let (_, response) =
                client.with_broker(leader, |conn| conn.send(&request, DELETE_RECORDS_CAP, REQUEST_TIMEOUT))?;
            let failures: Vec<String> = response
                .topics
                .iter()
                .flat_map(|t| t.partitions.iter())
                .filter(|p| p.error_code != 0)
                .map(|p| format!("partition {} : {}", p.partition_index, kafka_error_message(p.error_code)))
                .collect();
            if failures.is_empty() { Ok(()) } else { Err(Error::new(failures.join("; "))) }
        });
        let failures: Vec<String> = results.into_iter().filter_map(|(_, r)| r.err().map(|e| e.to_string())).collect();
        if failures.is_empty() {
            log::info!("cleared topic {topic}");
            Ok(())
        } else {
            Err(Error::new(format!("{} : {}", context(), failures.join("; "))))
        }
    }

    /// Creates a topic.
    pub fn create_topic(
        &self,
        name: &str,
        partitions: i32,
        replication: i16,
        configs: &[(String, String)],
    ) -> Result<()> {
        use kafka_protocol::messages::create_topics_request::CreatableTopicConfig;
        let context = || format!("Impossible de créer le topic '{name}'");
        let request =
            CreateTopicsRequest::default().with_timeout_ms(REQUEST_TIMEOUT.as_millis() as i32).with_topics(vec![
                CreatableTopic::default()
                    .with_name(topic_name(name))
                    .with_num_partitions(partitions)
                    .with_replication_factor(replication)
                    .with_configs(
                        configs
                            .iter()
                            .map(|(k, v)| {
                                CreatableTopicConfig::default()
                                    .with_name(StrBytes::from_string(k.clone()))
                                    .with_value(Some(StrBytes::from_string(v.clone())))
                            })
                            .collect(),
                    ),
            ]);
        let send = || {
            self.with_controller(|conn| conn.send(&request, CREATE_TOPICS_CAP, REQUEST_TIMEOUT))
                .map_err(|e| e.context(context()))
        };
        let (_, mut response) = send()?;
        if response.topics.first().is_some_and(|t| t.error_code == NOT_CONTROLLER) {
            let _ = self.metadata(Some(Vec::new()), false);
            response = send()?.1;
        }
        if let Some(result) = response.topics.first().filter(|t| t.error_code != 0) {
            let detail = result.error_message.as_ref().map(|m| format!(" — {m}")).unwrap_or_default();
            return Err(Error::new(format!("{} : {}{detail}", context(), kafka_error_message(result.error_code))));
        }
        log::info!("created topic {name} ({partitions} partition(s), RF {replication})");
        Ok(())
    }

    /// Deletes a topic.
    pub fn delete_topic(&self, name: &str) -> Result<()> {
        let context = || format!("Impossible de supprimer le topic '{name}'");
        let request = DeleteTopicsRequest::default()
            .with_timeout_ms(REQUEST_TIMEOUT.as_millis() as i32)
            .with_topic_names(vec![topic_name(name)]);
        let send = || {
            self.with_controller(|conn| conn.send(&request, DELETE_TOPICS_CAP, REQUEST_TIMEOUT))
                .map_err(|e| e.context(context()))
        };
        let (_, mut response) = send()?;
        if response.responses.first().is_some_and(|t| t.error_code == NOT_CONTROLLER) {
            let _ = self.metadata(Some(Vec::new()), false);
            response = send()?.1;
        }
        if let Some(result) = response.responses.first().filter(|t| t.error_code != 0) {
            return Err(Error::new(format!("{} : {}", context(), kafka_error_message(result.error_code))));
        }
        log::info!("deleted topic {name}");
        Ok(())
    }
}

pub(crate) fn topic_name(name: &str) -> TopicName {
    TopicName(StrBytes::from_string(name.to_string()))
}

pub(crate) fn to_message(topic: &Arc<str>, partition: i32, record: Record) -> KafkaMessage {
    let value_size = record.value.as_ref().map(|v| v.len()).unwrap_or(0);
    KafkaMessage {
        topic: topic.clone(),
        partition,
        offset: record.offset,
        timestamp: record.timestamp,
        key: format_binary(record.key.as_deref()),
        value: format_binary(record.value.as_deref()),
        headers: record
            .headers
            .iter()
            .map(|(k, v)| (k.to_string(), format_binary(v.as_deref()).unwrap_or_default()))
            .collect(),
        value_size,
    }
}

/// Kafka errors worth retrying after a metadata refresh (leader moves, topic creation…).
pub(crate) fn is_retriable(code: i16) -> bool {
    use kafka_protocol::error::ParseResponseErrorCode;
    code.err().map(|e| e.is_retriable()).unwrap_or(false) || matches!(code, 3 | 5 | 6)
}

pub(crate) fn retry_backoff(attempt: u32) -> Duration {
    Duration::from_millis((100 * (attempt as u64 + 1)).min(800))
}

fn is_connect_error(error: &Error) -> bool {
    let message = error.message();
    message.starts_with("cannot connect") || message.starts_with("cannot resolve")
}

/// Splits `host:port,host2` into addresses (default port 9092).
pub(crate) fn parse_bootstrap(bootstrap: &str) -> Vec<String> {
    bootstrap
        .split([',', ';', ' '])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            let s = s.trim_start_matches("PLAINTEXT://").trim_start_matches("plaintext://").trim_end_matches('/');
            if s.rsplit_once(':').map(|(_, port)| port.parse::<u16>().is_ok()).unwrap_or(false) {
                s.to_string()
            } else {
                format!("{s}:9092")
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bootstrap_parsing() {
        assert_eq!(parse_bootstrap("localhost"), vec!["localhost:9092"]);
        assert_eq!(parse_bootstrap(" a:1 , PLAINTEXT://b:2,c "), vec!["a:1", "b:2", "c:9092"]);
        assert!(parse_bootstrap("  ").is_empty());
    }
}
