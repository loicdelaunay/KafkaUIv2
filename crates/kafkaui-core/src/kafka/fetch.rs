//! Range reads: fetch `[start, end)` of many partitions at once, grouping the
//! partitions by leader (one Fetch request per leader and round, leaders in
//! parallel). This is the workhorse behind "latest N", search, overview and
//! single message reads.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes};
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::{BrokerId, FetchRequest};
use kafka_protocol::records::{Record, RecordBatchDecoder};

use super::client::{KafkaClient, PartKey, PartitionMeta, topic_name};
use super::conn::Connection;
use crate::error::{Error, Result, kafka_error_message};

pub(crate) const FETCH_CAP: i16 = 12;
const DEFAULT_PARTITION_MAX_BYTES: i32 = 1024 * 1024;
/// Smallest per partition size asked for (grows when a message is larger).
pub(crate) const MIN_PARTITION_MAX_BYTES: i32 = 64 * 1024;
const MAX_PARTITION_MAX_BYTES: i32 = 64 * 1024 * 1024;
const REQUEST_MAX_BYTES: i32 = 64 * 1024 * 1024;
const RANGE_DEADLINE: Duration = Duration::from_secs(60);
const MAX_RANGE_ERRORS: u32 = 6;

#[derive(Debug, Clone)]
pub(crate) struct FetchRange {
    pub topic: Arc<str>,
    pub partition: i32,
    pub leader: i32,
    /// Next offset to read (inclusive).
    pub start: i64,
    /// End offset (exclusive).
    pub end: i64,
    /// Stop after this many records.
    pub limit: Option<usize>,
    /// Also keep records from this offset up to `start` when the first batch
    /// returned contains them (backwards readers avoid fetching it twice).
    keep_from: i64,
    max_bytes: i32,
    errors: u32,
}

impl FetchRange {
    pub fn new(part: &PartitionMeta, start: i64, end: i64) -> Self {
        Self {
            topic: part.topic.clone(),
            partition: part.partition,
            leader: part.leader,
            start,
            end,
            limit: None,
            keep_from: start,
            max_bytes: DEFAULT_PARTITION_MAX_BYTES,
            errors: 0,
        }
    }

    /// Stops after `limit` records; a small limit also asks for less data.
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        if limit <= 16 {
            self.max_bytes = MIN_PARTITION_MAX_BYTES;
        }
        self
    }

    /// Per partition size of each fetch (it still grows for a larger message).
    pub fn with_max_bytes(mut self, max_bytes: i32) -> Self {
        self.max_bytes = max_bytes.clamp(MIN_PARTITION_MAX_BYTES, DEFAULT_PARTITION_MAX_BYTES);
        self
    }

    /// See `keep_from`.
    pub fn keep_from(mut self, offset: i64) -> Self {
        self.keep_from = offset.min(self.start);
        self
    }

    fn key(&self) -> PartKey {
        (self.topic.clone(), self.partition)
    }
}

/// What one partition returned in a fetch response.
pub(crate) struct PartitionData {
    pub topic: Arc<str>,
    pub partition: i32,
    pub error_code: i16,
    pub high_watermark: i64,
    pub records: Vec<Record>,
    /// Offset following the last complete batch (None when nothing decoded).
    pub next_offset: Option<i64>,
    /// Bytes were returned but no complete batch fitted (message too large).
    pub truncated: bool,
}

/// One Fetch request on `conn` for the given `(topic, partition, offset, max_bytes)`.
pub(crate) fn fetch_once(
    conn: &mut Connection,
    partitions: &[(Arc<str>, i32, i64, i32)],
    max_wait_ms: i32,
) -> Result<Vec<PartitionData>> {
    let mut by_topic: BTreeMap<Arc<str>, Vec<FetchPartition>> = BTreeMap::new();
    for (topic, partition, offset, max_bytes) in partitions {
        by_topic.entry(topic.clone()).or_default().push(
            FetchPartition::default()
                .with_partition(*partition)
                .with_current_leader_epoch(-1)
                .with_fetch_offset(*offset)
                .with_last_fetched_epoch(-1)
                .with_log_start_offset(-1)
                .with_partition_max_bytes(*max_bytes),
        );
    }
    let request = FetchRequest::default()
        .with_replica_id(BrokerId(-1))
        .with_max_wait_ms(max_wait_ms)
        .with_min_bytes(1)
        .with_max_bytes(REQUEST_MAX_BYTES)
        .with_isolation_level(0)
        .with_session_id(0)
        .with_session_epoch(-1)
        .with_topics(
            by_topic
                .into_iter()
                .map(|(topic, partitions)| {
                    FetchTopic::default().with_topic(topic_name(&topic)).with_partitions(partitions)
                })
                .collect(),
        );
    let timeout = Duration::from_millis(max_wait_ms.max(0) as u64) + Duration::from_secs(30);
    let (_, response) = conn.send(&request, FETCH_CAP, timeout)?;
    if response.error_code != 0 {
        return Err(Error::new(format!("fetch failed: {}", kafka_error_message(response.error_code))));
    }
    let mut out = Vec::new();
    for topic in response.responses {
        let name: Arc<str> = Arc::from(topic.topic.0.as_str());
        for p in topic.partitions {
            let mut data = PartitionData {
                topic: name.clone(),
                partition: p.partition_index,
                error_code: p.error_code,
                high_watermark: p.high_watermark,
                records: Vec::new(),
                next_offset: None,
                truncated: false,
            };
            if let Some(bytes) = p.records {
                decode_batches(bytes, &mut data);
            }
            out.push(data);
        }
    }
    Ok(out)
}

/// Splits the raw record set into complete batches and decodes them. A
/// trailing partial batch (cut by `partition_max_bytes`) is ignored.
fn decode_batches(mut bytes: Bytes, data: &mut PartitionData) {
    const HEADER: usize = 8 + 4; // base offset + batch length
    let had_bytes = !bytes.is_empty();
    let mut decoded_any = false;
    while bytes.len() >= HEADER {
        let base_offset = i64::from_be_bytes(bytes[0..8].try_into().unwrap());
        let batch_length = i32::from_be_bytes(bytes[8..12].try_into().unwrap());
        if batch_length <= 0 {
            break;
        }
        let total = HEADER + batch_length as usize;
        if bytes.len() < total {
            break;
        }
        let mut batch = bytes.split_to(total);
        decoded_any = true;
        let magic = batch.get(16).copied().unwrap_or(0);
        if magic != 2 || batch.len() < 27 {
            // Legacy message format: skip it but keep progressing.
            data.next_offset = Some(data.next_offset.unwrap_or(i64::MIN).max(base_offset + 1));
            continue;
        }
        let last_offset_delta = i32::from_be_bytes(batch[23..27].try_into().unwrap());
        let next = base_offset + last_offset_delta as i64 + 1;
        data.next_offset = Some(data.next_offset.unwrap_or(i64::MIN).max(next));
        match RecordBatchDecoder::decode(&mut batch) {
            Ok(set) => data.records.extend(set.records.into_iter().filter(|r| !r.control)),
            Err(error) => log::warn!("cannot decode batch {}[{}]@{base_offset}: {error}", data.topic, data.partition),
        }
        // Make sure the slice is consumed even if the decoder stopped early.
        let remaining = batch.remaining();
        batch.advance(remaining);
    }
    data.truncated = had_bytes && !decoded_any;
}

/// Records read by `fetch_ranges_detailed`, and the ranges that could not be
/// read to their end (errors, deadline, oversized message).
pub(crate) struct RangeRead {
    pub records: HashMap<PartKey, Vec<Record>>,
    pub incomplete: HashSet<PartKey>,
}

impl KafkaClient {
    /// Reads every `[start, end)` range (records with offset in range, control
    /// records skipped). Ranges with errors are simply cut short.
    pub(crate) fn fetch_ranges(&self, ranges: Vec<FetchRange>) -> Result<HashMap<PartKey, Vec<Record>>> {
        self.fetch_ranges_detailed(ranges).map(|read| read.records)
    }

    /// Like `fetch_ranges`, also reporting the ranges cut short.
    pub(crate) fn fetch_ranges_detailed(&self, ranges: Vec<FetchRange>) -> Result<RangeRead> {
        let mut out: HashMap<PartKey, Vec<Record>> = HashMap::new();
        let mut incomplete: HashSet<PartKey> = HashSet::new();
        let mut pending: Vec<FetchRange> = ranges.into_iter().filter(|r| r.end > r.start).collect();
        let deadline = Instant::now() + RANGE_DEADLINE;
        let mut first_error: Option<Error> = None;
        let mut refresh_needed = false;

        while !pending.is_empty() && Instant::now() < deadline {
            if refresh_needed {
                refresh_needed = false;
                // Give the cluster time to settle (leader election, topic creation).
                std::thread::sleep(Duration::from_millis(150));
                let topics: Vec<String> = {
                    let mut t: Vec<String> = pending.iter().map(|r| r.topic.to_string()).collect();
                    t.sort();
                    t.dedup();
                    t
                };
                if let Ok((parts, _)) = self.partitions(&topics) {
                    let leaders: HashMap<(&str, i32), i32> =
                        parts.iter().map(|p| ((&*p.topic, p.partition), p.leader)).collect();
                    for range in &mut pending {
                        if let Some(leader) = leaders.get(&(&*range.topic, range.partition)) {
                            range.leader = *leader;
                        }
                    }
                }
            }

            let mut groups: BTreeMap<i32, Vec<usize>> = BTreeMap::new();
            for (index, range) in pending.iter().enumerate() {
                groups.entry(range.leader).or_default().push(index);
            }
            let requests: Vec<(i32, Vec<(Arc<str>, i32, i64, i32)>)> = groups
                .into_iter()
                .map(|(leader, indexes)| {
                    let parts = indexes
                        .iter()
                        .map(|&i| {
                            let r = &pending[i];
                            (r.topic.clone(), r.partition, r.start, r.max_bytes)
                        })
                        .collect();
                    (leader, parts)
                })
                .collect();
            let results = self.per_leader(requests, |client, leader, parts| {
                client.with_broker(leader, |conn| fetch_once(conn, &parts, 100))
            });

            let mut progressed = false;
            let mut out_of_range: Vec<usize> = Vec::new();
            let index: HashMap<PartKey, usize> = pending.iter().enumerate().map(|(i, r)| (r.key(), i)).collect();
            for (leader, result) in results {
                let responses = match result {
                    Ok(responses) => responses,
                    Err(error) => {
                        log::warn!("fetch from broker {leader} failed: {error}");
                        for range in pending.iter_mut().filter(|r| r.leader == leader) {
                            range.errors += 1;
                        }
                        first_error = first_error.or(Some(error));
                        refresh_needed = true;
                        continue;
                    }
                };
                for data in responses {
                    let Some(&range_index) = index.get(&(data.topic.clone(), data.partition)) else {
                        continue;
                    };
                    let range = &mut pending[range_index];
                    match data.error_code {
                        0 => {}
                        1 => {
                            // OFFSET_OUT_OF_RANGE: the response has no usable
                            // log start, resolved below with ListOffsets.
                            out_of_range.push(range_index);
                            continue;
                        }
                        code => {
                            log::debug!("fetch {}[{}]: {}", data.topic, data.partition, kafka_error_message(code));
                            range.errors += if super::client::is_retriable(code) { 1 } else { MAX_RANGE_ERRORS };
                            refresh_needed = true;
                            if range.errors >= MAX_RANGE_ERRORS {
                                first_error = first_error.or(Some(Error::new(format!(
                                    "{}[{}] : {}",
                                    data.topic,
                                    data.partition,
                                    kafka_error_message(code)
                                ))));
                                incomplete.insert(range.key());
                                range.end = range.start;
                            }
                            continue;
                        }
                    }
                    if data.high_watermark >= 0 && data.high_watermark < range.end {
                        range.end = data.high_watermark.max(range.start);
                    }
                    let key = range.key();
                    let entry = out.entry(key).or_default();
                    let keep_from = range.keep_from.min(range.start);
                    // Lower bound used once: later fetches start on batch boundaries.
                    range.keep_from = i64::MAX;
                    for record in data.records {
                        if record.offset >= keep_from && record.offset < range.end {
                            if let Some(limit) = range.limit
                                && entry.len() >= limit
                            {
                                break;
                            }
                            entry.push(record);
                        }
                    }
                    if let Some(next) = data.next_offset {
                        if next > range.start {
                            range.start = next;
                            progressed = true;
                        }
                    } else if data.truncated {
                        // A message is larger than the per partition limit.
                        if range.max_bytes < MAX_PARTITION_MAX_BYTES {
                            range.max_bytes = (range.max_bytes * 4).min(MAX_PARTITION_MAX_BYTES);
                            progressed = true;
                        } else {
                            incomplete.insert(range.key());
                            range.end = range.start;
                        }
                    } else if data.high_watermark >= 0 && data.high_watermark <= range.start {
                        range.end = range.start;
                    }
                    if let Some(limit) = range.limit
                        && entry.len() >= limit
                    {
                        range.end = range.start;
                    }
                }
            }

            if !out_of_range.is_empty() {
                // Records were deleted under the range (retention, purge) or the
                // topic was recreated: continue from the real log start.
                let parts: Vec<PartitionMeta> = out_of_range
                    .iter()
                    .map(|&i| PartitionMeta {
                        topic: pending[i].topic.clone(),
                        partition: pending[i].partition,
                        leader: pending[i].leader,
                        replicas: Vec::new(),
                        isr: Vec::new(),
                    })
                    .collect();
                let earliest = self.list_offsets(&parts, super::client::EARLIEST).unwrap_or_default();
                for &i in &out_of_range {
                    let range = &mut pending[i];
                    match earliest.get(&range.key()) {
                        Some(&low) if low > range.start => {
                            range.start = low;
                            progressed = true;
                        }
                        Some(_) => range.end = range.start,
                        None => range.errors += 1,
                    }
                }
            }

            for range in &pending {
                if range.start < range.end && range.errors >= MAX_RANGE_ERRORS {
                    incomplete.insert(range.key());
                }
            }
            pending.retain(|r| r.start < r.end && r.errors < MAX_RANGE_ERRORS);
            if !progressed && !refresh_needed {
                // Nothing moved (empty responses): avoid spinning forever.
                for range in &mut pending {
                    range.errors += 1;
                }
            }
        }
        // Ranges still pending ran out of time.
        incomplete.extend(pending.iter().map(FetchRange::key));

        if out.is_empty()
            && let Some(error) = first_error
        {
            return Err(error);
        }
        for records in out.values_mut() {
            records.sort_by_key(|r| r.offset);
            records.dedup_by_key(|r| r.offset);
        }
        Ok(RangeRead { records: out, incomplete })
    }
}
