//! SQLite storage (`kafkaui.db` next to the executable): settings, saved
//! connections, shortcut templates, watches and the produce history.

use std::path::Path;
use std::sync::Arc;

use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::error::Result;

const SCHEMA_VERSION: i32 = 2;

/// Thread safe handle on the database.
#[derive(Clone)]
pub struct Storage {
    conn: Arc<Mutex<Connection>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedConnection {
    pub id: i64,
    pub name: String,
    pub bootstrap: String,
    pub last_used: Option<i64>,
}

/// One click button that sends a predefined message.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShortcutTemplate {
    pub id: String,
    pub name: String,
    pub topic: String,
    pub key: String,
    pub payload: String,
    pub last_sent: Option<i64>,
    /// Full name of the `.proto` message of the payload (empty: none).
    #[serde(default)]
    pub schema: String,
}

/// Dashboard card: reads the `count` latest messages of a topic and shows a
/// JSON property.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicWatch {
    pub id: String,
    pub title: String,
    pub topic: String,
    pub count: i64,
    pub json_path: String,
    pub unit: String,
    /// Full name of the `.proto` message of the topic (empty: none).
    #[serde(default)]
    pub schema: String,
}

impl Default for TopicWatch {
    fn default() -> Self {
        Self {
            id: String::new(),
            title: String::new(),
            topic: String::new(),
            count: 10,
            json_path: String::new(),
            unit: String::new(),
            schema: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProducedMessage {
    pub id: i64,
    pub timestamp: i64,
    pub topic: String,
    pub key: String,
    pub value: String,
}

/// Adds a column unless the table already has it.
fn add_column(conn: &Connection, table: &str, column: &str, definition: &str) -> Result<()> {
    let exists = conn
        .prepare(&format!("PRAGMA table_info({table})"))?
        .query_map([], |row| row.get::<_, String>(1))?
        .flatten()
        .any(|name| name.eq_ignore_ascii_case(column));
    if !exists {
        conn.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN {column} {definition};"))?;
    }
    Ok(())
}

/// New random identifier (hex).
pub fn new_id() -> String {
    format!("{:016x}{:08x}", rand::random::<u64>(), rand::random::<u32>())
}

impl Storage {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)?;
        Self::init(conn)
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;",
        )?;
        let version: i32 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if version < 1 {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS connections (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    bootstrap TEXT NOT NULL UNIQUE,
                    last_used INTEGER
                 );
                 CREATE TABLE IF NOT EXISTS templates (
                    id TEXT PRIMARY KEY,
                    position INTEGER NOT NULL,
                    name TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    key TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    last_sent INTEGER
                 );
                 CREATE TABLE IF NOT EXISTS watches (
                    id TEXT PRIMARY KEY,
                    position INTEGER NOT NULL,
                    title TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    count INTEGER NOT NULL,
                    json_path TEXT NOT NULL,
                    unit TEXT NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS produce_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp INTEGER NOT NULL,
                    topic TEXT NOT NULL,
                    key TEXT NOT NULL,
                    value TEXT NOT NULL
                 );",
            )?;
        }
        if version < 2 {
            // .proto message attached to shortcuts and watches.
            add_column(&conn, "templates", "schema", "TEXT NOT NULL DEFAULT ''")?;
            add_column(&conn, "watches", "schema", "TEXT NOT NULL DEFAULT ''")?;
        }
        conn.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION};"))?;
        Ok(Self { conn: Arc::new(Mutex::new(conn)) })
    }

    // ------------------------------------------------------------- settings

    pub fn get_raw(&self, key: &str) -> Option<String> {
        self.conn
            .lock()
            .query_row("SELECT value FROM settings WHERE key = ?1", [key], |row| row.get(0))
            .optional()
            .ok()
            .flatten()
    }

    pub fn set_raw(&self, key: &str, value: &str) {
        let result = self.conn.lock().execute(
            "INSERT INTO settings (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        );
        if let Err(error) = result {
            log::warn!("cannot save setting {key}: {error}");
        }
    }

    pub fn remove(&self, key: &str) {
        let _ = self.conn.lock().execute("DELETE FROM settings WHERE key = ?1", [key]);
    }

    /// Typed setting (JSON). Corrupted values are ignored.
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        self.get_raw(key).and_then(|raw| serde_json::from_str(&raw).ok())
    }

    pub fn get_or<T: DeserializeOwned>(&self, key: &str, default: T) -> T {
        self.get(key).unwrap_or(default)
    }

    pub fn set<T: Serialize + ?Sized>(&self, key: &str, value: &T) {
        if let Ok(raw) = serde_json::to_string(value) {
            self.set_raw(key, &raw);
        }
    }

    // ---------------------------------------------------------- connections

    pub fn connections(&self) -> Vec<SavedConnection> {
        let conn = self.conn.lock();
        let Ok(mut statement) = conn.prepare(
            "SELECT id, name, bootstrap, last_used FROM connections
             ORDER BY last_used IS NULL, last_used DESC, name COLLATE NOCASE",
        ) else {
            return Vec::new();
        };
        statement
            .query_map([], |row| {
                Ok(SavedConnection {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    bootstrap: row.get(2)?,
                    last_used: row.get(3)?,
                })
            })
            .map(|rows| rows.flatten().collect())
            .unwrap_or_default()
    }

    /// Records a successful connection (creates or touches the entry).
    pub fn touch_connection(&self, bootstrap: &str, name: Option<&str>) -> Result<()> {
        let now = chrono::Utc::now().timestamp_millis();
        let default_name = name.map(str::to_string).unwrap_or_else(|| bootstrap.to_string());
        self.conn.lock().execute(
            "INSERT INTO connections (name, bootstrap, last_used) VALUES (?1, ?2, ?3)
             ON CONFLICT(bootstrap) DO UPDATE SET last_used = excluded.last_used",
            params![default_name, bootstrap, now],
        )?;
        Ok(())
    }

    pub fn rename_connection(&self, id: i64, name: &str) -> Result<()> {
        self.conn.lock().execute("UPDATE connections SET name = ?1 WHERE id = ?2", params![name, id])?;
        Ok(())
    }

    pub fn delete_connection(&self, id: i64) -> Result<()> {
        self.conn.lock().execute("DELETE FROM connections WHERE id = ?1", [id])?;
        Ok(())
    }

    // ------------------------------------------------------------ templates

    pub fn templates(&self) -> Vec<ShortcutTemplate> {
        let conn = self.conn.lock();
        let Ok(mut statement) = conn
            .prepare("SELECT id, name, topic, key, payload, last_sent, schema FROM templates ORDER BY position, rowid")
        else {
            return Vec::new();
        };
        statement
            .query_map([], |row| {
                Ok(ShortcutTemplate {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    topic: row.get(2)?,
                    key: row.get(3)?,
                    payload: row.get(4)?,
                    last_sent: row.get(5)?,
                    schema: row.get(6)?,
                })
            })
            .map(|rows| rows.flatten().collect())
            .unwrap_or_default()
    }

    /// Replaces the whole template list (keeps the given order).
    pub fn save_templates(&self, templates: &[ShortcutTemplate]) -> Result<()> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM templates", [])?;
        for (position, t) in templates.iter().enumerate() {
            tx.execute(
                "INSERT INTO templates (id, position, name, topic, key, payload, last_sent, schema)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![t.id, position as i64, t.name, t.topic, t.key, t.payload, t.last_sent, t.schema],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    // -------------------------------------------------------------- watches

    pub fn watches(&self) -> Vec<TopicWatch> {
        let conn = self.conn.lock();
        let Ok(mut statement) = conn
            .prepare("SELECT id, title, topic, count, json_path, unit, schema FROM watches ORDER BY position, rowid")
        else {
            return Vec::new();
        };
        statement
            .query_map([], |row| {
                Ok(TopicWatch {
                    id: row.get(0)?,
                    title: row.get(1)?,
                    topic: row.get(2)?,
                    count: row.get(3)?,
                    json_path: row.get(4)?,
                    unit: row.get(5)?,
                    schema: row.get(6)?,
                })
            })
            .map(|rows| rows.flatten().collect())
            .unwrap_or_default()
    }

    pub fn save_watches(&self, watches: &[TopicWatch]) -> Result<()> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM watches", [])?;
        for (position, w) in watches.iter().enumerate() {
            tx.execute(
                "INSERT INTO watches (id, position, title, topic, count, json_path, unit, schema)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![w.id, position as i64, w.title, w.topic, w.count, w.json_path, w.unit, w.schema],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    // -------------------------------------------------------------- history

    pub fn add_history(&self, topic: &str, key: &str, value: &str) {
        let now = chrono::Utc::now().timestamp_millis();
        let conn = self.conn.lock();
        let _ = conn.execute(
            "INSERT INTO produce_history (timestamp, topic, key, value) VALUES (?1, ?2, ?3, ?4)",
            params![now, topic, key, value],
        );
        let _ = conn.execute(
            "DELETE FROM produce_history WHERE id NOT IN
             (SELECT id FROM produce_history ORDER BY id DESC LIMIT 100)",
            [],
        );
    }

    pub fn history(&self) -> Vec<ProducedMessage> {
        let conn = self.conn.lock();
        let Ok(mut statement) =
            conn.prepare("SELECT id, timestamp, topic, key, value FROM produce_history ORDER BY id DESC LIMIT 100")
        else {
            return Vec::new();
        };
        statement
            .query_map([], |row| {
                Ok(ProducedMessage {
                    id: row.get(0)?,
                    timestamp: row.get(1)?,
                    topic: row.get(2)?,
                    key: row.get(3)?,
                    value: row.get(4)?,
                })
            })
            .map(|rows| rows.flatten().collect())
            .unwrap_or_default()
    }

    pub fn clear_history(&self) {
        let _ = self.conn.lock().execute("DELETE FROM produce_history", []);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_roundtrip() {
        let storage = Storage::open_in_memory().unwrap();
        assert_eq!(storage.get::<i32>("missing"), None);
        storage.set("count", &42);
        storage.set("count", &43);
        assert_eq!(storage.get::<i32>("count"), Some(43));
        storage.set_raw("broken", "{not json");
        assert_eq!(storage.get::<Vec<i32>>("broken"), None);
        assert_eq!(storage.get_or("broken", 7), 7);
        storage.remove("count");
        assert_eq!(storage.get::<i32>("count"), None);
    }

    #[test]
    fn connections_are_upserted() {
        let storage = Storage::open_in_memory().unwrap();
        storage.touch_connection("localhost:9092", None).unwrap();
        storage.touch_connection("localhost:9092", None).unwrap();
        storage.touch_connection("prod:9092", Some("Prod")).unwrap();
        let list = storage.connections();
        assert_eq!(list.len(), 2);
        let prod = list.iter().find(|c| c.bootstrap == "prod:9092").unwrap();
        assert_eq!(prod.name, "Prod");
        storage.rename_connection(prod.id, "Production").unwrap();
        storage.delete_connection(list[0].id).unwrap();
        assert_eq!(storage.connections().len(), 1);
    }

    #[test]
    fn templates_and_watches_keep_order() {
        let storage = Storage::open_in_memory().unwrap();
        let templates = vec![
            ShortcutTemplate { id: new_id(), name: "B".into(), topic: "t".into(), ..Default::default() },
            ShortcutTemplate {
                id: new_id(),
                name: "A".into(),
                topic: "t".into(),
                schema: "demo.v1.Order".into(),
                ..Default::default()
            },
        ];
        storage.save_templates(&templates).unwrap();
        assert_eq!(storage.templates(), templates);
        let watches = vec![TopicWatch {
            id: new_id(),
            title: "Temp".into(),
            topic: "sensors".into(),
            json_path: "data.t".into(),
            unit: "°C".into(),
            schema: "demo.v1.Sensor".into(),
            ..Default::default()
        }];
        storage.save_watches(&watches).unwrap();
        assert_eq!(storage.watches(), watches);
    }

    #[test]
    fn version_1_database_is_migrated() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v1.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE templates (id TEXT PRIMARY KEY, position INTEGER NOT NULL, name TEXT NOT NULL,
                    topic TEXT NOT NULL, key TEXT NOT NULL, payload TEXT NOT NULL, last_sent INTEGER);
                 CREATE TABLE watches (id TEXT PRIMARY KEY, position INTEGER NOT NULL, title TEXT NOT NULL,
                    topic TEXT NOT NULL, count INTEGER NOT NULL, json_path TEXT NOT NULL, unit TEXT NOT NULL);
                 INSERT INTO templates VALUES ('t1', 0, 'Old', 'topic', '', '{}', NULL);
                 INSERT INTO watches VALUES ('w1', 0, 'Old', 'topic', 5, 'a.b', '');
                 PRAGMA user_version = 1;",
            )
            .unwrap();
        }
        let storage = Storage::open(&path).unwrap();
        let templates = storage.templates();
        assert_eq!(templates.len(), 1);
        assert_eq!(templates[0].schema, "");
        let mut watches = storage.watches();
        assert_eq!(watches[0].json_path, "a.b");
        watches[0].schema = "demo.Sensor".into();
        storage.save_watches(&watches).unwrap();
        assert_eq!(storage.watches()[0].schema, "demo.Sensor");
        // Reopening does not migrate twice.
        drop(storage);
        assert_eq!(Storage::open(&path).unwrap().watches()[0].schema, "demo.Sensor");
    }

    #[test]
    fn history_is_capped() {
        let storage = Storage::open_in_memory().unwrap();
        for i in 0..120 {
            storage.add_history("t", "", &i.to_string());
        }
        let history = storage.history();
        assert_eq!(history.len(), 100);
        assert_eq!(history[0].value, "119");
        storage.clear_history();
        assert!(storage.history().is_empty());
    }
}
