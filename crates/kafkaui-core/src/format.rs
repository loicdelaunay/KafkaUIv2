//! Formatting helpers shared by the UI and the MCP server.

use base64::Engine as _;
use chrono::{Local, TimeZone};

/// Byte → string policy: valid UTF-8 without control characters (other than
/// tab, CR and LF) is returned as text, anything else as base64.
pub fn format_binary(content: Option<&[u8]>) -> Option<String> {
    let content = content?;
    match std::str::from_utf8(content) {
        Ok(text) if text.chars().all(|c| !c.is_control() || matches!(c, '\t' | '\n' | '\r')) => Some(text.to_string()),
        _ => Some(base64::engine::general_purpose::STANDARD.encode(content)),
    }
}

/// `yyyy-MM-dd HH:mm:ss.fff +zz:zz` in local time.
pub fn format_timestamp(ms: i64) -> String {
    match Local.timestamp_millis_opt(ms).single() {
        Some(dt) => dt.format("%Y-%m-%d %H:%M:%S%.3f %:z").to_string(),
        None => ms.to_string(),
    }
}

/// Short local time (`HH:mm:ss`).
pub fn format_time(ms: i64) -> String {
    match Local.timestamp_millis_opt(ms).single() {
        Some(dt) => dt.format("%H:%M:%S").to_string(),
        None => ms.to_string(),
    }
}

/// ISO 8601 / RFC 3339 timestamp (UTC offset of the local zone).
pub fn format_iso(ms: i64) -> String {
    match Local.timestamp_millis_opt(ms).single() {
        Some(dt) => dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, false),
        None => ms.to_string(),
    }
}

/// Parses an ISO 8601 date/time (with or without offset, or a bare date).
pub fn parse_timestamp(value: &str) -> Option<i64> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(value) {
        return Some(dt.timestamp_millis());
    }
    for pattern in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M"] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(value, pattern) {
            return Local.from_local_datetime(&naive).single().map(|dt| dt.timestamp_millis());
        }
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        let naive = date.and_hms_opt(0, 0, 0)?;
        return Local.from_local_datetime(&naive).single().map(|dt| dt.timestamp_millis());
    }
    value.parse::<i64>().ok()
}

/// Human readable byte size.
pub fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["o", "Ko", "Mo", "Go", "To"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 { format!("{bytes} {}", UNITS[0]) } else { format!("{value:.1} {}", UNITS[unit]) }
}

/// Thousands separated integer (`12 345`).
pub fn format_count(value: i64) -> String {
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, ch) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push('\u{202F}');
        }
        out.push(ch);
    }
    if negative { format!("-{out}") } else { out }
}

/// Number formatting used by the dashboards (`12`, `12.35`).
pub fn format_number(value: f64) -> String {
    if (value.fract()).abs() < f64::EPSILON {
        format!("{value:.0}")
    } else {
        let text = format!("{value:.2}");
        text.trim_end_matches('0').trim_end_matches('.').to_string()
    }
}

/// Truncates on a char boundary and appends an ellipsis, collapsing new lines.
pub fn truncate_single_line(value: &str, max_chars: usize) -> String {
    let mut out = String::with_capacity(max_chars.min(value.len()) + 1);
    let mut count = 0;
    let mut last_space = false;
    for ch in value.chars() {
        if count >= max_chars {
            out.push('…');
            return out;
        }
        let ch = if ch.is_whitespace() { ' ' } else { ch };
        if ch == ' ' && last_space {
            continue;
        }
        last_space = ch == ' ';
        out.push(ch);
        count += 1;
    }
    out
}

/// Normalises CRLF/CR to LF.
pub fn normalize_line_endings(text: &str) -> String {
    if text.contains('\r') { text.replace("\r\n", "\n").replace('\r', "\n") } else { text.to_string() }
}

/// Validates a JSON document. `Ok(())` when valid, otherwise the parser error.
pub fn validate_json(text: &str) -> Result<(), String> {
    if text.trim().is_empty() {
        return Err("document vide".into());
    }
    match serde_json::from_str::<serde::de::IgnoredAny>(text) {
        Ok(_) => Ok(()),
        Err(error) => {
            Err(format!("{} (ligne {}, colonne {})", describe_json_error(&error), error.line(), error.column()))
        }
    }
}

fn describe_json_error(error: &serde_json::Error) -> String {
    let text = error.to_string();
    // serde_json appends " at line X column Y": we print it ourselves.
    match text.find(" at line ") {
        Some(index) => text[..index].to_string(),
        None => text,
    }
}

/// Pretty prints a JSON value (2 spaces, key order preserved).
/// Returns `None` when the text is not valid JSON.
pub fn pretty_json(text: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(text).ok()?;
    serde_json::to_string_pretty(&value).ok()
}

/// Token classes for JSON syntax highlighting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonToken {
    Key,
    String,
    Number,
    Literal,
    Punctuation,
}

/// Tokenises (tolerantly) a JSON text into highlighted byte ranges.
/// Whitespace is not reported. Works on invalid JSON too.
pub fn json_tokens(json: &str) -> Vec<(std::ops::Range<usize>, JsonToken)> {
    let bytes = json.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    let n = bytes.len();
    while i < n {
        let c = bytes[i];
        if c == b'"' {
            let start = i;
            i += 1;
            while i < n && bytes[i] != b'"' {
                if bytes[i] == b'\\' {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            i = (i + 1).min(n);
            let mut look = i;
            while look < n && (bytes[look] as char).is_ascii_whitespace() {
                look += 1;
            }
            let kind = if look < n && bytes[look] == b':' { JsonToken::Key } else { JsonToken::String };
            tokens.push((start..i, kind));
        } else if c.is_ascii_digit() || (c == b'-' && i + 1 < n && bytes[i + 1].is_ascii_digit()) {
            let start = i;
            while i < n && (bytes[i].is_ascii_digit() || matches!(bytes[i], b'.' | b'e' | b'E' | b'+' | b'-')) {
                i += 1;
            }
            tokens.push((start..i, JsonToken::Number));
        } else if json[i..].starts_with("true") {
            tokens.push((i..i + 4, JsonToken::Literal));
            i += 4;
        } else if json[i..].starts_with("false") {
            tokens.push((i..i + 5, JsonToken::Literal));
            i += 5;
        } else if json[i..].starts_with("null") {
            tokens.push((i..i + 4, JsonToken::Literal));
            i += 4;
        } else if matches!(c, b'{' | b'}' | b'[' | b']' | b':' | b',') {
            tokens.push((i..i + 1, JsonToken::Punctuation));
            i += 1;
        } else {
            // Advance one full UTF-8 character.
            i += utf8_len(c);
        }
    }
    tokens
}

fn utf8_len(first: u8) -> usize {
    match first {
        0x00..=0x7F => 1,
        0xC0..=0xDF => 2,
        0xE0..=0xEF => 3,
        _ => 4,
    }
}

/// Context of the caret inside a JSON document: the dotted key path of the
/// string value being edited and the byte range of its content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonValueContext {
    pub path: String,
    pub content_start: usize,
    pub content_end: usize,
    pub current: String,
}

/// Finds whether `caret` (byte offset) is inside a string value and returns its
/// key path (`a.b.c`). Arrays of scalars keep the array key as path.
pub fn json_value_context(json: &str, caret: usize) -> Option<JsonValueContext> {
    let bytes = json.as_bytes();
    let n = bytes.len();
    let mut path: Vec<Option<String>> = Vec::new();
    let mut pending_key: Option<String> = None;
    // For each open array: whether its key was pushed on `path`.
    let mut arrays: Vec<bool> = Vec::new();
    let mut i = 0;
    while i < n {
        let c = bytes[i];
        if c == b'"' {
            i += 1;
            let content_start = i;
            while i < n {
                match bytes[i] {
                    b'\\' => i += 2,
                    b'"' => break,
                    _ => i += 1,
                }
            }
            let content_end = i.min(n);
            i = (i + 1).min(n);
            let mut look = i;
            while look < n && (bytes[look] as char).is_ascii_whitespace() {
                look += 1;
            }
            let is_key = look < n && bytes[look] == b':';
            if is_key {
                if caret >= content_start && caret <= content_end {
                    return None;
                }
                pending_key = Some(json[content_start..content_end].to_string());
                continue;
            }
            if caret >= content_start && caret <= content_end {
                let mut segments: Vec<String> = path.iter().flatten().cloned().collect();
                if let Some(key) = pending_key.clone() {
                    segments.push(key);
                }
                return Some(JsonValueContext {
                    path: segments.join("."),
                    content_start,
                    content_end,
                    current: json[content_start..content_end].to_string(),
                });
            }
            pending_key = None;
            continue;
        }
        match c {
            b'{' => {
                path.push(pending_key.take());
            }
            b'}' => {
                path.pop();
            }
            b'[' => {
                let mut look = i + 1;
                while look < n && (bytes[look] as char).is_ascii_whitespace() {
                    look += 1;
                }
                let pushed = look < n && bytes[look] == b'{' && pending_key.is_some();
                if pushed {
                    path.push(pending_key.take());
                }
                arrays.push(pushed);
            }
            b']' => {
                if arrays.pop().unwrap_or(false) {
                    path.pop();
                }
                pending_key = None;
            }
            b':' | b',' => {}
            _ if (c as char).is_ascii_whitespace() => {}
            _ => {
                pending_key = None;
            }
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_text_is_kept() {
        assert_eq!(format_binary(Some(b"hello\tworld\n")), Some("hello\tworld\n".into()));
        assert_eq!(format_binary(Some(b"")), Some(String::new()));
        assert_eq!(format_binary(None), None);
    }

    #[test]
    fn binary_invalid_utf8_is_base64() {
        assert_eq!(format_binary(Some(&[0xff, 0xfe])), Some("//4=".into()));
    }

    #[test]
    fn binary_control_chars_are_base64() {
        assert_eq!(format_binary(Some(&[b'a', 0])), Some("YQA=".into()));
    }

    #[test]
    fn json_validation_reports_position() {
        assert!(validate_json(r#"{"a":1}"#).is_ok());
        let error = validate_json("{\"a\":}").unwrap_err();
        assert!(error.contains("ligne 1"), "{error}");
    }

    #[test]
    fn pretty_json_preserves_order() {
        let pretty = pretty_json(r#"{"b":1,"a":[true,null]}"#).unwrap();
        assert!(pretty.find("\"b\"").unwrap() < pretty.find("\"a\"").unwrap());
    }

    #[test]
    fn tokens_classify_keys_and_values() {
        let tokens = json_tokens(r#"{"k": "v", "n": -1.5, "b": true}"#);
        let kinds: Vec<_> = tokens.iter().map(|t| t.1).collect();
        assert_eq!(kinds[1], JsonToken::Key);
        assert_eq!(kinds[3], JsonToken::String);
        assert!(kinds.contains(&JsonToken::Number));
        assert!(kinds.contains(&JsonToken::Literal));
    }

    #[test]
    fn value_context_finds_nested_path() {
        let json = r#"{"a": {"b": "xy"}, "list": [{"c": "z"}], "tags": ["q"]}"#;
        let caret = json.find("xy").unwrap() + 1;
        let ctx = json_value_context(json, caret).unwrap();
        assert_eq!(ctx.path, "a.b");
        assert_eq!(ctx.current, "xy");
        let caret = json.find("\"z\"").unwrap() + 1;
        assert_eq!(json_value_context(json, caret).unwrap().path, "list.c");
        let caret = json.find("\"q\"").unwrap() + 1;
        assert_eq!(json_value_context(json, caret).unwrap().path, "tags");
        let caret = json.find("list").unwrap() + 1;
        assert!(json_value_context(json, caret).is_none());
    }

    #[test]
    fn count_and_truncate() {
        assert_eq!(format_count(1234567), "1\u{202F}234\u{202F}567");
        assert_eq!(truncate_single_line("a\nb  c", 10), "a b c");
        assert_eq!(truncate_single_line("abcdef", 3), "abc…");
        assert_eq!(format_number(2.0), "2");
        assert_eq!(format_number(2.345), "2.35");
    }

    #[test]
    fn parse_timestamps() {
        assert!(parse_timestamp("2024-01-01T00:00:00Z").is_some());
        assert!(parse_timestamp("2024-01-01").is_some());
        assert!(parse_timestamp("2024-01-01 10:20").is_some());
        assert!(parse_timestamp("nope").is_none());
    }
}
