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
const MIN_LEADER_REFRESH: Duration = Duration::from_secs(1);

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
    let mut state = DiscoverState::default();
    let mut connections: HashMap<i32, Connection> = HashMap::new();
    let mut initialised = false;
    let mut last_refresh = Instant::now();
    let mut in_error = false;
    let mut needs_leader_refresh = false;
    let mut round: usize = 0;
    let report = |in_error: &mut bool, message: String| {
        if !*in_error {
            let _ = sender.try_send(TailEvent::Error(message));
            *in_error = true;
        }
    };

    while !stop.load(Ordering::Relaxed) && !sender.is_closed() {
        round = round.wrapping_add(1);
        // (Re)discover topics and partitions; leader changes are refreshed at
        // most once a second so a broken partition cannot cause a request storm.
        let refresh_due = last_refresh.elapsed() >= TOPIC_REFRESH
            || (needs_leader_refresh && last_refresh.elapsed() >= MIN_LEADER_REFRESH);
        if !initialised || refresh_due {
            match discover(&client, &target, &mut state, initialised) {
                Ok(newly_missing) => {
                    initialised = true;
                    needs_leader_refresh = false;
                    last_refresh = Instant::now();
                    if let Some(topic) = newly_missing.first() {
                        report(&mut in_error, format!("Le topic '{topic}' est introuvable (supprimé ?)"));
                    }
                }
                Err(error) => {
                    last_refresh = Instant::now();
                    report(&mut in_error, error.to_string());
                    sleep_unless_stopped(&stop, Duration::from_secs(2));
                    continue;
                }
            }
        }

        // Group the readable partitions by leader and long-poll every leader in
        // parallel. Offline partitions (no leader) and vanished topics wait for
        // the next refresh instead of failing every round.
        let mut groups: BTreeMap<i32, Vec<(Arc<str>, i32, i64, i32)>> = BTreeMap::new();
        for position in state.positions.values() {
            if position.meta.leader < 0 || state.missing.contains(&*position.meta.topic) {
                continue;
            }
            groups.entry(position.meta.leader).or_default().push((
                position.meta.topic.clone(),
                position.meta.partition,
                position.offset,
                PARTITION_MAX_BYTES,
            ));
        }
        if groups.is_empty() {
            // Nothing readable (topic missing, partitions offline): check the
            // metadata again, at most once a second (MIN_LEADER_REFRESH).
            needs_leader_refresh = true;
            sleep_unless_stopped(&stop, Duration::from_millis(500));
            continue;
        }
        for (leader, parts) in groups.iter_mut() {
            // Rotate the order so a partition with a large next batch cannot
            // starve the others of the response size.
            let shift = round % parts.len();
            parts.rotate_left(shift);
            if !connections.contains_key(leader) {
                match client.open_dedicated(*leader) {
                    Ok(conn) => {
                        connections.insert(*leader, conn);
                    }
                    Err(error) => report(&mut in_error, error.to_string()),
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
        let mut partition_errors = 0usize;
        let mut out_of_range: Vec<PartitionMeta> = Vec::new();
        for (leader, result) in results {
            match result {
                Ok(responses) => {
                    any_ok = true;
                    for data in responses {
                        let key: PartKey = (data.topic.clone(), data.partition);
                        let Some(position) = state.positions.get_mut(&key) else {
                            continue;
                        };
                        match data.error_code {
                            0 => {}
                            1 => {
                                // OFFSET_OUT_OF_RANGE: the response carries no
                                // usable watermark, ask for the real bounds.
                                out_of_range.push(position.meta.clone());
                                partition_errors += 1;
                                continue;
                            }
                            _ => {
                                needs_leader_refresh = true;
                                partition_errors += 1;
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
                    report(&mut in_error, error.to_string());
                }
            }
        }
        if !out_of_range.is_empty() {
            reset_out_of_range(&client, &out_of_range, &mut state.positions);
        }
        if any_ok && in_error && partition_errors == 0 {
            in_error = false;
            let _ = sender.try_send(TailEvent::Connected);
        }
        if !batch.is_empty() {
            batch.sort_by(|a, b| a.timestamp.cmp(&b.timestamp).then(a.offset.cmp(&b.offset)));
            // Back-pressure instead of dropping: positions already moved past
            // these records, so a dropped batch would be lost for good.
            if !send_or_wait(&sender, &stop, TailEvent::Messages(batch)) {
                break;
            }
        } else if partition_errors > 0 {
            // Brokers answer errors immediately (no long poll): don't spin.
            sleep_unless_stopped(&stop, Duration::from_millis(300));
        }
        if !any_ok {
            sleep_unless_stopped(&stop, Duration::from_secs(1));
        }
    }
    log::debug!("tail stopped");
}

/// Sends `event`, waiting while the channel is full. False when the receiver
/// is gone or the tail was stopped.
fn send_or_wait(sender: &async_channel::Sender<TailEvent>, stop: &AtomicBool, mut event: TailEvent) -> bool {
    loop {
        match sender.try_send(event) {
            Ok(()) => return true,
            Err(async_channel::TrySendError::Closed(_)) => return false,
            Err(async_channel::TrySendError::Full(back)) => {
                if stop.load(Ordering::Relaxed) {
                    return false;
                }
                event = back;
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

/// Moves partitions that answered OFFSET_OUT_OF_RANGE back into their log:
/// to the oldest message when retention or a purge removed the position, to
/// the end otherwise (topic recreated or truncated).
fn reset_out_of_range(client: &KafkaClient, parts: &[PartitionMeta], positions: &mut HashMap<PartKey, Position>) {
    let earliest = client.list_offsets(parts, super::client::EARLIEST).unwrap_or_default();
    let latest = client.list_offsets(parts, super::client::LATEST).unwrap_or_default();
    for part in parts {
        let key = (part.topic.clone(), part.partition);
        let (Some(low), Some(high)) = (earliest.get(&key), latest.get(&key)) else {
            continue;
        };
        if let Some(position) = positions.get_mut(&key) {
            let reset = if position.offset < *low { *low } else { *high };
            log::info!(
                "tail {}[{}]: offset {} out of range, moving to {reset}",
                part.topic,
                part.partition,
                position.offset
            );
            position.offset = reset;
        }
    }
}

#[derive(Default)]
struct DiscoverState {
    positions: HashMap<PartKey, Position>,
    known_topics: HashSet<String>,
    /// Topics followed but currently absent from the cluster.
    missing: HashSet<String>,
    /// Partitions that existed when the tail started but whose end offset could
    /// not be read then: they must still start at the end, not replay history.
    unresolved_at_start: HashSet<PartKey>,
}

/// Refreshes topics, partitions and leaders. Returns the topics that just went
/// missing.
fn discover(
    client: &KafkaClient,
    target: &TailTarget,
    state: &mut DiscoverState,
    initialised: bool,
) -> crate::Result<Vec<String>> {
    let topics = resolve_topics(client, target)?;
    let (parts, unknown) = client.partitions(&topics)?;

    // Topics that vanished: deleted ones are dropped when following every
    // topic (a recreated topic is then read as a new one); an explicitly
    // followed topic is kept and paused until it comes back.
    let present: HashSet<&str> = parts.iter().map(|p| &*p.topic).collect();
    let followed: HashSet<String> = state.positions.keys().map(|(t, _)| t.to_string()).collect();
    let mut newly_missing = Vec::new();
    let mut missing = HashSet::new();
    for topic in followed {
        if !present.contains(topic.as_str()) || unknown.contains(&topic) {
            if !state.missing.contains(&topic) {
                newly_missing.push(topic.clone());
            }
            missing.insert(topic);
        }
    }
    if matches!(target, TailTarget::AllTopics) {
        state.positions.retain(|(topic, _), _| !missing.contains(&**topic));
        for topic in &missing {
            state.known_topics.remove(topic);
        }
        newly_missing.clear();
        missing.clear();
    }
    // Topics back after being missing: a recreated topic restarts its offsets,
    // so a position past its new end is moved to its start.
    let back: Vec<PartitionMeta> = state
        .positions
        .values()
        .filter(|p| state.missing.contains(&*p.meta.topic) && !missing.contains(&*p.meta.topic))
        .map(|p| p.meta.clone())
        .collect();
    state.missing = missing;
    if !back.is_empty() {
        let earliest = client.list_offsets(&back, super::client::EARLIEST).unwrap_or_default();
        let latest = client.list_offsets(&back, super::client::LATEST).unwrap_or_default();
        for part in back {
            let key = (part.topic.clone(), part.partition);
            if let (Some(low), Some(high), Some(position)) =
                (earliest.get(&key), latest.get(&key), state.positions.get_mut(&key))
                && position.offset > *high
            {
                position.offset = *low;
            }
        }
    }

    let new_parts: Vec<PartitionMeta> =
        parts.iter().filter(|p| !state.positions.contains_key(&(p.topic.clone(), p.partition))).cloned().collect();
    // Update leaders of known partitions.
    for part in &parts {
        if let Some(position) = state.positions.get_mut(&(part.topic.clone(), part.partition)) {
            position.meta.leader = part.leader;
        }
    }
    if !new_parts.is_empty() {
        // Partitions present at start begin at the end; topics/partitions that
        // appeared while tailing are read from their start.
        let (at_end, at_start): (Vec<PartitionMeta>, Vec<PartitionMeta>) = new_parts
            .into_iter()
            .partition(|p| !initialised || state.unresolved_at_start.contains(&(p.topic.clone(), p.partition)));
        let mut start_at =
            if at_end.is_empty() { HashMap::new() } else { client.list_offsets(&at_end, super::client::LATEST)? };
        if !at_start.is_empty() {
            start_at.extend(client.list_offsets(&at_start, super::client::EARLIEST)?);
        }
        for part in at_end.into_iter().chain(at_start) {
            let key = (part.topic.clone(), part.partition);
            let brand_new_topic = initialised && !state.known_topics.contains(&*part.topic);
            let offset = match start_at.get(&key) {
                Some(offset) => *offset,
                None if brand_new_topic => 0,
                None => {
                    if !initialised {
                        state.unresolved_at_start.insert(key);
                    }
                    continue;
                }
            };
            state.unresolved_at_start.remove(&key);
            state.positions.insert(key, Position { meta: part, offset });
        }
    }
    for topic in topics {
        if !unknown.contains(&topic) {
            state.known_topics.insert(topic);
        }
    }
    Ok(newly_missing)
}

fn sleep_unless_stopped(stop: &AtomicBool, duration: Duration) {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(50));
    }
}
