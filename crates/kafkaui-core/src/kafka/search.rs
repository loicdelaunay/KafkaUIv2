//! Paginated search, newest to oldest. Partitions are read backwards in
//! chunks (round robin) until `max_results` matches or `max_scanned` messages;
//! the cursor encodes the next (inclusive, backwards) offset of each partition.

use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine as _;
use kafka_protocol::records::Record;
use regex::bytes::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};

use super::client::{KafkaClient, PartKey, PartitionMeta, to_message};
use super::fetch::FetchRange;
use crate::error::{Error, Result};
use crate::model::*;

const CHUNK: i64 = 500;
/// Estimated bytes per record used to size the fetches of a search round.
const BYTES_PER_RECORD: i64 = 2048;
/// Rounds a partition may fail before it is reported as unreadable.
const MAX_PARTITION_FAILURES: u32 = 2;
const MAX_TOPICS_PER_SEARCH: usize = 50;

#[derive(Serialize, Deserialize)]
struct CursorEntry {
    t: String,
    p: i32,
    n: i64,
}

pub fn encode_cursor(entries: &[(String, i32, i64)]) -> Option<String> {
    if entries.is_empty() {
        return None;
    }
    let list: Vec<CursorEntry> = entries.iter().map(|(t, p, n)| CursorEntry { t: t.clone(), p: *p, n: *n }).collect();
    let json = serde_json::to_vec(&list).ok()?;
    Some(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json))
}

/// Decodes a cursor; an unreadable cursor gives `None` (search restarts).
pub fn decode_cursor(cursor: &str) -> Option<Vec<(String, i32, i64)>> {
    let cursor = cursor.trim();
    if cursor.is_empty() {
        return None;
    }
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(cursor.trim_end_matches('=')).ok()?;
    let list: Vec<CursorEntry> = serde_json::from_slice(&bytes).ok()?;
    if list.is_empty() {
        return None;
    }
    Some(list.into_iter().map(|e| (e.t, e.p, e.n)).collect())
}

fn build_regex(request: &SearchRequest) -> Result<Option<Regex>> {
    let Some(text) = request.text.as_deref().filter(|t| !t.is_empty()) else {
        return Ok(None);
    };
    let pattern = if request.regex { text.to_string() } else { regex::escape(text) };
    RegexBuilder::new(&pattern)
        .case_insensitive(!request.case_sensitive)
        .dot_matches_new_line(true)
        .size_limit(10 * 1024 * 1024)
        .build()
        .map(Some)
        .map_err(|e| Error::new(format!("Expression de recherche invalide '{text}' : {e}")))
}

fn matches(record: &Record, request: &SearchRequest, regex: Option<&Regex>) -> bool {
    let Some(regex) = regex else {
        return true;
    };
    let test = |bytes: &[u8]| !bytes.is_empty() && regex.is_match(bytes);
    if request.search_in_value && record.value.as_deref().map(test).unwrap_or(false) {
        return true;
    }
    if request.search_in_key && record.key.as_deref().map(test).unwrap_or(false) {
        return true;
    }
    if request.search_in_headers {
        for value in record.headers.values().flatten() {
            if test(value) {
                return true;
            }
        }
    }
    false
}

struct Cursor {
    meta: PartitionMeta,
    /// Next offset to read, backwards (inclusive).
    next: i64,
    /// Lowest readable offset (log start or `from` bound).
    low: i64,
    /// Rounds where the partition could not be read to the end.
    failures: u32,
}

impl KafkaClient {
    pub fn search(&self, request: &SearchRequest, cursor: Option<&str>) -> Result<SearchResult> {
        let max_scanned = request.max_scanned.clamp(1, SEARCH_MAX_MAX_SCANNED);
        let max_results = request.max_results.clamp(1, SEARCH_MAX_MAX_RESULTS);
        let regex = build_regex(request)?;
        let resume = cursor.and_then(decode_cursor);

        // Resolve the partitions to read.
        let mut unreadable = Vec::new();
        let mut notice = None;
        let topics: Vec<String> = match &resume {
            Some(entries) => {
                let mut t: Vec<String> = entries.iter().map(|e| e.0.clone()).collect();
                t.sort();
                t.dedup();
                t
            }
            None if request.topics.iter().any(|t| !t.trim().is_empty()) => {
                let mut t: Vec<String> =
                    request.topics.iter().map(|t| t.trim().to_string()).filter(|t| !t.is_empty()).collect();
                t.dedup();
                t.truncate(MAX_TOPICS_PER_SEARCH);
                t
            }
            None => {
                let mut all = self.topic_names()?;
                if all.len() > MAX_TOPICS_PER_SEARCH {
                    notice = Some(format!(
                        "Recherche limitée aux {MAX_TOPICS_PER_SEARCH} premiers topics (sur {}).",
                        all.len()
                    ));
                    all.truncate(MAX_TOPICS_PER_SEARCH);
                }
                all
            }
        };
        if topics.is_empty() {
            return Ok(SearchResult {
                exhausted: true,
                notice: Some("Le broker n'a aucun topic lisible.".into()),
                ..Default::default()
            });
        }
        let (parts, unknown) = self.partitions(&topics)?;
        if !unknown.is_empty() {
            notice = Some(format!("Topic(s) inconnu(s) ou illisible(s) : {}.", unknown.join(", ")));
            unreadable = unknown;
        }
        let parts: Vec<PartitionMeta> = match &resume {
            Some(entries) => {
                parts.into_iter().filter(|p| entries.iter().any(|e| *e.0 == *p.topic && e.1 == p.partition)).collect()
            }
            None => {
                parts.into_iter().filter(|p| request.partition.is_none_or(|wanted| wanted == p.partition)).collect()
            }
        };
        if parts.is_empty() {
            return Ok(SearchResult {
                exhausted: true,
                unreadable_topics: unreadable,
                notice: notice.or_else(|| {
                    request.partition.map(|p| format!("Aucune partition {p} dans les topics sélectionnés."))
                }),
                ..Default::default()
            });
        }

        let marks = self.watermarks(&parts)?;
        let from_offsets = match request.from {
            Some(from) => Some(self.list_offsets(&parts, from)?),
            None => None,
        };
        let to_offsets = match request.to {
            Some(to) => Some(self.list_offsets(&parts, to.saturating_add(1))?),
            None => None,
        };
        let mut cursors: Vec<Cursor> = Vec::new();
        for part in parts {
            let key: PartKey = (part.topic.clone(), part.partition);
            let Some((low, high)) = marks.get(&key).copied() else {
                continue;
            };
            let mut low = low;
            if let Some(from) = from_offsets.as_ref() {
                match from.get(&key) {
                    Some(offset) if *offset >= 0 => low = low.max(*offset),
                    // No message after `from` in this partition.
                    _ => continue,
                }
            }
            let mut end = high; // exclusive
            if let Some(to) = to_offsets.as_ref()
                && let Some(offset) = to.get(&key).filter(|o| **o >= 0)
            {
                end = end.min(*offset);
            }
            let mut next = end - 1;
            if let Some(entries) = &resume
                && let Some(entry) = entries.iter().find(|e| *e.0 == *part.topic && e.1 == part.partition)
            {
                next = next.min(entry.2);
            }
            if next >= low {
                cursors.push(Cursor { meta: part, next, low, failures: 0 });
            }
        }

        let mut found: Vec<KafkaMessage> = Vec::new();
        let mut skipped: Vec<String> = Vec::new();
        let mut scanned = 0usize;
        while scanned < max_scanned && found.len() < max_results {
            let active: Vec<usize> = (0..cursors.len()).filter(|&i| cursors[i].next >= cursors[i].low).collect();
            if active.is_empty() {
                break;
            }
            let budget = ((max_scanned - scanned) as i64 / active.len() as i64).clamp(1, CHUNK);
            // Ask for about what the budget needs instead of 1 MB per partition.
            let max_bytes = (budget * BYTES_PER_RECORD).min(i32::MAX as i64) as i32;
            let ranges: Vec<FetchRange> = active
                .iter()
                .map(|&i| {
                    let c = &cursors[i];
                    let start = (c.next - budget + 1).max(c.low);
                    // Older records of the first batch are kept: the next round
                    // would fetch that batch again.
                    FetchRange::new(&c.meta, start, c.next + 1).with_max_bytes(max_bytes).keep_from(c.low)
                })
                .collect();
            let starts: HashMap<PartKey, i64> =
                ranges.iter().map(|r| ((r.topic.clone(), r.partition), r.start)).collect();
            let read = self.fetch_ranges_detailed(ranges)?;
            let mut records = read.records;
            for &index in &active {
                let cursor = &mut cursors[index];
                let key: PartKey = (cursor.meta.topic.clone(), cursor.meta.partition);
                if read.incomplete.contains(&key) {
                    // The newest part of the range may be missing: moving the
                    // cursor would skip it. Retry, then report the partition.
                    cursor.failures += 1;
                    if cursor.failures >= MAX_PARTITION_FAILURES {
                        log::warn!("search: {}[{}] unreadable, skipped", cursor.meta.topic, cursor.meta.partition);
                        skipped.push(format!("{}[{}]", cursor.meta.topic, cursor.meta.partition));
                        cursor.next = cursor.low - 1;
                    }
                    continue;
                }
                cursor.failures = 0;
                let range_start = starts.get(&key).copied().unwrap_or(cursor.low);
                let mut list = records.remove(&key).unwrap_or_default();
                list.sort_by_key(|r| std::cmp::Reverse(r.offset));
                let mut stopped_early = false;
                for record in list {
                    if scanned >= max_scanned || found.len() >= max_results {
                        stopped_early = true;
                        break;
                    }
                    if record.offset > cursor.next {
                        continue;
                    }
                    scanned += 1;
                    cursor.next = record.offset - 1;
                    let in_time = request.to.is_none_or(|to| record.timestamp <= to)
                        && request.from.is_none_or(|from| record.timestamp >= from);
                    if in_time && matches(&record, request, regex.as_ref()) {
                        found.push(to_message(&cursor.meta.topic, cursor.meta.partition, record));
                    }
                }
                if !stopped_early {
                    // Gaps (compaction, transaction markers): jump before the range.
                    cursor.next = cursor.next.min(range_start - 1);
                }
            }
        }

        let remaining: Vec<(String, i32, i64)> = cursors
            .iter()
            .filter(|c| c.next >= c.low)
            .map(|c| (c.meta.topic.to_string(), c.meta.partition, c.next))
            .collect();
        let exhausted = remaining.is_empty();
        let next_cursor = if exhausted { None } else { encode_cursor(&remaining) };
        if !exhausted {
            notice = Some(format!(
                "Résultats partiels : {scanned} message(s) analysé(s). Continuez pour remonter vers les messages plus anciens."
            ));
        }
        if !skipped.is_empty() {
            let unread = format!("Partition(s) illisible(s), non parcourue(s) : {}.", skipped.join(", "));
            notice = Some(match notice {
                Some(previous) => format!("{previous} {unread}"),
                None => unread,
            });
        }
        found.sort_by(KafkaMessage::newest_first);
        log::info!("search {:?}: {} match(es) over {scanned} scanned message(s)", request.text, found.len());
        Ok(SearchResult { messages: found, scanned, exhausted, next_cursor, unreadable_topics: unreadable, notice })
    }
}

#[allow(dead_code)]
fn _assert_send(_: Arc<KafkaClient>) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_roundtrip() {
        let entries = vec![("orders".to_string(), 0, 41), ("orders".to_string(), 2, 7)];
        let encoded = encode_cursor(&entries).unwrap();
        assert!(!encoded.contains('='));
        assert_eq!(decode_cursor(&encoded).unwrap(), entries);
        assert!(decode_cursor("not a cursor!").is_none());
        assert!(decode_cursor("").is_none());
    }

    #[test]
    fn invalid_regex_is_reported() {
        let request = SearchRequest { text: Some("(".into()), regex: true, ..Default::default() };
        assert!(build_regex(&request).is_err());
        let request = SearchRequest { text: Some("(".into()), ..Default::default() };
        assert!(build_regex(&request).unwrap().unwrap().is_match(b"a(b"));
    }
}
