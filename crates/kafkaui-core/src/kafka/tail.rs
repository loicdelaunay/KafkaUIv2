//! Live tail: follows the new messages of one or many topics. One background
//! thread coordinates long-poll fetches (one per leader, in parallel) on
//! dedicated connections and pushes batches through an async channel.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use super::client::{KafkaClient, PartKey, PartitionMeta, to_message};
use super::conn::Connection;
use super::fetch::fetch_once;
use crate::model::KafkaMessage;

const LONG_POLL_MS: i32 = 400;
const PARTITION_MAX_BYTES: i32 = 1024 * 1024;
const TOPIC_REFRESH: Duration = Duration::from_secs(15);

/// What to follow.
#[derive(Debug, Clone)]
pub enum TailTarget {
    Topics(Vec<String>),
    /// Every non internal topic, including topics created while tailing.
    AllTopics,
}

#[derive(Debug, Clone)]
pub enum TailEvent {
    /// New messages (oldest first).
    Messages(Vec<KafkaMessage>),
    /// A recoverable error (the tail keeps retrying).
    Error(String),
    /// The tail is (again) receiving data.
    Connected,
}

/// Stops the tail when dropped.
pub struct TailHandle {
    stop: Arc<AtomicBool>,
}

impl TailHandle {
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    pub fn is_stopped(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }
}

impl Drop for TailHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

struct Position {
    meta: PartitionMeta,
    offset: i64,
}

impl KafkaClient {
    /// Starts following `target` from the current end of each partition.
    pub fn tail(self: &Arc<Self>, target: TailTarget, sender: async_channel::Sender<TailEvent>) -> TailHandle {
        let stop = Arc::new(AtomicBool::new(false));
        let handle = TailHandle { stop: stop.clone() };
        let client = self.clone();
        std::thread::Builder::new()
            .name("kafka-tail".into())
            .spawn(move || run_tail(client, target, sender, stop))
            .ok();
        handle
    }
}

fn resolve_topics(client: &KafkaClient, target: &TailTarget) -> crate::Result<Vec<String>> {
    match target {
        TailTarget::Topics(topics) => Ok(topics.clone()),
        TailTarget::AllTopics => client.topic_names(),
    }
}

fn run_tail(
    client: Arc<KafkaClient>,
    target: TailTarget,
    sender: async_channel::Sender<TailEvent>,
    stop: Arc<AtomicBool>,
) {
    let mut positions: HashMap<PartKey, Position> = HashMap::new();
    let mut known_topics: HashSet<String> = HashSet::new();
    let mut connections: HashMap<i32, Connection> = HashMap::new();
    let mut initialised = false;
    let mut last_refresh = Instant::now();
    let mut in_error = false;
    let mut needs_leader_refresh = false;

    while !stop.load(Ordering::Relaxed) && !sender.is_closed() {
        // (Re)discover topics and partitions.
        if !initialised || last_refresh.elapsed() >= TOPIC_REFRESH || needs_leader_refresh {
            match discover(&client, &target, &mut positions, &mut known_topics, initialised) {
                Ok(()) => {
                    initialised = true;
                    needs_leader_refresh = false;
                    last_refresh = Instant::now();
                }
                Err(error) => {
                    if !in_error {
                        let _ = sender.try_send(TailEvent::Error(error.to_string()));
                        in_error = true;
                    }
                    sleep_unless_stopped(&stop, Duration::from_secs(2));
                    continue;
                }
            }
        }
        if positions.is_empty() {
            sleep_unless_stopped(&stop, Duration::from_millis(500));
            continue;
        }

        // Group partitions by leader and long-poll every leader in parallel.
        let mut groups: BTreeMap<i32, Vec<(Arc<str>, i32, i64, i32)>> = BTreeMap::new();
        for position in positions.values() {
            groups.entry(position.meta.leader).or_default().push((
                position.meta.topic.clone(),
                position.meta.partition,
                position.offset,
                PARTITION_MAX_BYTES,
            ));
        }
        for leader in groups.keys() {
            if !connections.contains_key(leader) {
                match client.open_dedicated(*leader) {
                    Ok(conn) => {
                        connections.insert(*leader, conn);
                    }
                    Err(error) => {
                        if !in_error {
                            let _ = sender.try_send(TailEvent::Error(error.to_string()));
                            in_error = true;
                        }
                    }
                }
            }
        }
        let mut work: Vec<(i32, &mut Connection, Vec<(Arc<str>, i32, i64, i32)>)> = Vec::new();
        for (leader, conn) in connections.iter_mut() {
            if let Some(parts) = groups.remove(leader) {
                work.push((*leader, conn, parts));
            }
        }
        if work.is_empty() {
            sleep_unless_stopped(&stop, Duration::from_secs(2));
            needs_leader_refresh = true;
            continue;
        }
        let results: Vec<(i32, crate::Result<Vec<super::fetch::PartitionData>>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = work
                .into_iter()
                .map(|(leader, conn, parts)| (leader, scope.spawn(move || fetch_once(conn, &parts, LONG_POLL_MS))))
                .collect();
            handles
                .into_iter()
                .map(|(leader, h)| {
                    (leader, h.join().unwrap_or_else(|_| Err(crate::Error::new("tail thread panicked"))))
                })
                .collect()
        });

        let mut batch: Vec<KafkaMessage> = Vec::new();
        let mut any_ok = false;
        for (leader, result) in results {
            match result {
                Ok(responses) => {
                    any_ok = true;
                    for data in responses {
                        let key: PartKey = (data.topic.clone(), data.partition);
                        let Some(position) = positions.get_mut(&key) else {
                            continue;
                        };
                        match data.error_code {
                            0 => {}
                            1 => {
                                // Out of range (topic cleared): restart at the end.
                                position.offset = if data.high_watermark >= 0 {
                                    data.high_watermark
                                } else {
                                    data.log_start_offset.max(0)
                                };
                                continue;
                            }
                            _ => {
                                needs_leader_refresh = true;
                                continue;
                            }
                        }
                        let topic = position.meta.topic.clone();
                        for record in data.records {
                            if record.offset >= position.offset {
                                batch.push(to_message(&topic, data.partition, record));
                            }
                        }
                        if let Some(next) = data.next_offset {
                            position.offset = position.offset.max(next);
                        } else if data.high_watermark >= 0 && data.high_watermark < position.offset {
                            // Topic was cleared / recreated.
                            position.offset = data.high_watermark;
                        }
                    }
                }
                Err(error) => {
                    log::warn!("tail fetch from broker {leader} failed: {error}");
                    connections.remove(&leader);
                    needs_leader_refresh = true;
                    if !in_error {
                        let _ = sender.try_send(TailEvent::Error(error.to_string()));
                        in_error = true;
                    }
                }
            }
        }
        if any_ok && in_error {
            in_error = false;
            let _ = sender.try_send(TailEvent::Connected);
        }
        if !batch.is_empty() {
            batch.sort_by(|a, b| a.timestamp.cmp(&b.timestamp).then(a.offset.cmp(&b.offset)));
            if sender.try_send(TailEvent::Messages(batch)).is_err() && sender.is_closed() {
                break;
            }
        }
        if !any_ok {
            sleep_unless_stopped(&stop, Duration::from_secs(1));
        }
    }
    log::debug!("tail stopped");
}

fn discover(
    client: &KafkaClient,
    target: &TailTarget,
    positions: &mut HashMap<PartKey, Position>,
    known_topics: &mut HashSet<String>,
    initialised: bool,
) -> crate::Result<()> {
    let topics = resolve_topics(client, target)?;
    let (parts, _) = client.partitions(&topics)?;
    let new_parts: Vec<PartitionMeta> =
        parts.iter().filter(|p| !positions.contains_key(&(p.topic.clone(), p.partition))).cloned().collect();
    // Update leaders of known partitions.
    for part in &parts {
        if let Some(position) = positions.get_mut(&(part.topic.clone(), part.partition)) {
            position.meta.leader = part.leader;
        }
    }
    if !new_parts.is_empty() {
        // New partitions start at the end, except topics/partitions that
        // appeared after the tail started: those are read from their start.
        let start_at = if initialised {
            client.list_offsets(&new_parts, super::client::EARLIEST)?
        } else {
            client.list_offsets(&new_parts, super::client::LATEST)?
        };
        for part in new_parts {
            let key = (part.topic.clone(), part.partition);
            let brand_new_topic = initialised && !known_topics.contains(&*part.topic);
            let offset = match start_at.get(&key) {
                Some(offset) => *offset,
                None if brand_new_topic => 0,
                None => continue,
            };
            positions.insert(key, Position { meta: part, offset });
        }
    }
    for topic in topics {
        known_topics.insert(topic);
    }
    Ok(())
}

fn sleep_unless_stopped(stop: &AtomicBool, duration: Duration) {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(50));
    }
}
