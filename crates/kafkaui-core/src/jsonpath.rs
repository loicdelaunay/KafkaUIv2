//! Reads one property of a JSON message from a path such as `data.temperature`
//! or `items[0].price`. Never fails: invalid JSON, a malformed path or a
//! missing property all return `None`.

use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    Property(String),
    Index(usize),
}

/// Text value of the property: strings raw, numbers/booleans as JSON, objects
/// and arrays as compact JSON. `null` and missing values give `None`.
pub fn read(json: Option<&str>, path: &str) -> Option<String> {
    let json = json?;
    if json.trim().is_empty() || path.trim().is_empty() {
        return None;
    }
    let steps = parse_path(path)?;
    let root: Value = serde_json::from_str(json).ok()?;
    let mut current = &root;
    for step in &steps {
        current = match step {
            Step::Index(index) => current.as_array()?.get(*index)?,
            Step::Property(name) => {
                let object = current.as_object()?;
                match object.get(name) {
                    Some(value) => value,
                    None => object.iter().find(|(key, _)| key.eq_ignore_ascii_case(name)).map(|(_, value)| value)?,
                }
            }
        };
    }
    match current {
        Value::Null => None,
        Value::String(text) => Some(text.clone()),
        other => Some(other.to_string()),
    }
}

fn parse_path(path: &str) -> Option<Vec<Step>> {
    let mut path = path.trim();
    if let Some(rest) = path.strip_prefix('$') {
        path = rest;
    }
    let bytes = path.as_bytes();
    let mut steps = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'.' => i += 1,
            b'[' => {
                let close = path[i..].find(']')? + i;
                let index: usize = path[i + 1..close].trim().parse().ok()?;
                steps.push(Step::Index(index));
                i = close + 1;
            }
            _ => {
                let start = i;
                while i < bytes.len() && bytes[i] != b'.' && bytes[i] != b'[' {
                    i += 1;
                }
                let name = &path[start..i];
                if name.is_empty() {
                    return None;
                }
                steps.push(Step::Property(name.to_string()));
            }
        }
    }
    if steps.is_empty() { None } else { Some(steps) }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOC: &str = r#"{"data":{"temperature":21.5,"name":"s1","ok":true},"items":[{"price":3}],"n":null}"#;

    #[test]
    fn reads_nested_values() {
        assert_eq!(read(Some(DOC), "data.temperature").as_deref(), Some("21.5"));
        assert_eq!(read(Some(DOC), "$.data.name").as_deref(), Some("s1"));
        assert_eq!(read(Some(DOC), "items[0].price").as_deref(), Some("3"));
        assert_eq!(read(Some(DOC), "DATA.OK").as_deref(), Some("true"));
        assert_eq!(read(Some(DOC), "items").as_deref(), Some(r#"[{"price":3}]"#));
    }

    #[test]
    fn missing_or_invalid_gives_none() {
        assert_eq!(read(Some(DOC), "data.nope"), None);
        assert_eq!(read(Some(DOC), "items[3]"), None);
        assert_eq!(read(Some(DOC), "items[x]"), None);
        assert_eq!(read(Some(DOC), "items[0"), None);
        assert_eq!(read(Some(DOC), "n"), None);
        assert_eq!(read(Some("not json"), "a"), None);
        assert_eq!(read(None, "a"), None);
        assert_eq!(read(Some(DOC), ""), None);
    }
}
