//! Embedded MCP server (Model Context Protocol, streamable HTTP transport,
//! JSON responses). Exposes the connected Kafka cluster to AI assistants:
//! `list_topics`, `get_topic_info`, `search_messages`, `get_message`,
//! `tail_messages` and (opt-in) `produce_message`.

use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::{Error, Result};
use crate::format::{format_iso, parse_timestamp};
use crate::kafka::ConnectionSlot;
use crate::model::*;

pub const DEFAULT_PORT: u16 = 4318;
pub const ENDPOINT: &str = "/mcp";
const MAX_VALUE_CHARS: usize = 4_000;
const SUPPORTED_PROTOCOLS: [&str; 3] = ["2025-06-18", "2025-03-26", "2024-11-05"];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct McpSettings {
    pub enabled: bool,
    pub port: u16,
    pub token: String,
    pub writes_enabled: bool,
}

impl Default for McpSettings {
    fn default() -> Self {
        Self { enabled: true, port: DEFAULT_PORT, token: new_token(), writes_enabled: false }
    }
}

impl McpSettings {
    pub fn url(&self) -> String {
        format!("http://localhost:{}{ENDPOINT}", if self.port == 0 { DEFAULT_PORT } else { self.port })
    }
}

/// Random 256 bit hex token.
pub fn new_token() -> String {
    (0..32).map(|_| format!("{:02x}", rand::random::<u8>())).collect()
}

/// Live status shared with the UI.
#[derive(Default)]
pub struct McpStatus {
    pub running: AtomicBool,
    pub tool_calls: AtomicU64,
    inner: Mutex<StatusText>,
    /// Incremented on every change (cheap polling from the UI).
    pub revision: AtomicU64,
}

#[derive(Default, Clone)]
struct StatusText {
    url: Option<String>,
    last_error: Option<String>,
    last_tool: Option<String>,
}

impl McpStatus {
    pub fn url(&self) -> Option<String> {
        self.inner.lock().url.clone()
    }

    pub fn last_error(&self) -> Option<String> {
        self.inner.lock().last_error.clone()
    }

    pub fn last_tool(&self) -> Option<String> {
        self.inner.lock().last_tool.clone()
    }

    fn bump(&self) {
        self.revision.fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_error(&self, error: Option<String>) {
        self.inner.lock().last_error = error;
        self.bump();
    }

    fn set_running(&self, url: Option<String>) {
        self.running.store(url.is_some(), Ordering::Relaxed);
        self.inner.lock().url = url;
        self.bump();
    }

    fn record_call(&self, tool: &str) {
        self.tool_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.lock().last_tool = Some(format!("{tool} à {}", chrono::Local::now().format("%H:%M:%S")));
        self.bump();
    }
}

/// A running server; stops when dropped.
pub struct McpServer {
    server: Arc<tiny_http::Server>,
    stop: Arc<AtomicBool>,
    status: Arc<McpStatus>,
    pub url: String,
}

impl Drop for McpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.server.unblock();
        self.status.set_running(None);
    }
}

struct Context {
    slot: ConnectionSlot,
    token: String,
    writes_enabled: bool,
    status: Arc<McpStatus>,
}

impl McpServer {
    /// Starts listening on `127.0.0.1:port` (0 = any free port).
    pub fn start(settings: &McpSettings, slot: ConnectionSlot, status: Arc<McpStatus>) -> Result<Self> {
        let server = tiny_http::Server::http(("127.0.0.1", settings.port)).map_err(|e| {
            let error = Error::new(format!("Impossible d'écouter sur le port {} : {e}", settings.port));
            status.set_error(Some(error.to_string()));
            error
        })?;
        let port = server.server_addr().to_ip().map(|a| a.port()).unwrap_or(settings.port);
        let url = format!("http://localhost:{port}{ENDPOINT}");
        let server = Arc::new(server);
        let stop = Arc::new(AtomicBool::new(false));
        let context = Arc::new(Context {
            slot,
            token: settings.token.clone(),
            writes_enabled: settings.writes_enabled,
            status: status.clone(),
        });
        {
            let server = server.clone();
            let stop = stop.clone();
            std::thread::Builder::new()
                .name("mcp-server".into())
                .spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        match server.recv_timeout(Duration::from_millis(250)) {
                            Ok(Some(request)) => {
                                let context = context.clone();
                                std::thread::spawn(move || handle_http(request, &context));
                            }
                            Ok(None) => {}
                            Err(_) => break,
                        }
                    }
                })
                .map_err(|e| Error::new(format!("cannot start MCP thread: {e}")))?;
        }
        status.set_error(None);
        status.set_running(Some(url.clone()));
        log::info!("MCP server listening on {url}");
        Ok(Self { server, stop, status, url })
    }
}

fn header<'a>(request: &'a tiny_http::Request, name: &str) -> Option<&'a str> {
    request.headers().iter().find(|h| h.field.as_str().as_str().eq_ignore_ascii_case(name)).map(|h| h.value.as_str())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn respond(request: tiny_http::Request, status: u16, body: String, extra: &[(&str, String)]) {
    let mut response = tiny_http::Response::from_string(body).with_status_code(status);
    let content_type =
        if status == 200 || status == 401 { "application/json; charset=utf-8" } else { "text/plain; charset=utf-8" };
    if let Ok(h) = tiny_http::Header::from_bytes("Content-Type", content_type) {
        response.add_header(h);
    }
    for (name, value) in extra {
        if let Ok(h) = tiny_http::Header::from_bytes(name.as_bytes(), value.as_bytes()) {
            response.add_header(h);
        }
    }
    let _ = request.respond(response);
}

fn handle_http(mut request: tiny_http::Request, context: &Context) {
    // DNS rebinding protection: only local origins.
    if let Some(origin) = header(&request, "Origin") {
        let local =
            ["http://localhost", "http://127.0.0.1", "https://localhost", "https://127.0.0.1", "vscode-webview://"]
                .iter()
                .any(|prefix| origin.starts_with(prefix));
        if !local && origin != "null" {
            respond(request, 403, "Forbidden origin".into(), &[]);
            return;
        }
    }
    let provided = header(&request, "Authorization")
        .and_then(|v| v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")))
        .map(str::trim)
        .or_else(|| header(&request, "X-KafkaUI-Mcp-Token"))
        .unwrap_or("")
        .to_string();
    if context.token.is_empty() || !constant_time_eq(provided.as_bytes(), context.token.as_bytes()) {
        respond(
            request,
            401,
            r#"{"error":"invalid or missing MCP token"}"#.into(),
            &[("WWW-Authenticate", "Bearer".into())],
        );
        return;
    }
    let path = request.url().split('?').next().unwrap_or("").trim_end_matches('/').to_string();
    if !path.eq_ignore_ascii_case(ENDPOINT) {
        respond(request, 404, "Not found".into(), &[]);
        return;
    }
    match request.method() {
        tiny_http::Method::Post => {}
        tiny_http::Method::Delete | tiny_http::Method::Options => {
            respond(request, 204, String::new(), &[]);
            return;
        }
        // No server initiated stream: GET is not offered.
        _ => {
            respond(request, 405, "Method not allowed".into(), &[("Allow", "POST, DELETE".into())]);
            return;
        }
    }
    let mut body = String::new();
    if request.as_reader().take(16 * 1024 * 1024).read_to_string(&mut body).is_err() {
        respond(request, 400, "Invalid body".into(), &[]);
        return;
    }
    let Ok(payload) = serde_json::from_str::<Value>(&body) else {
        let error = rpc_error(Value::Null, -32700, "Parse error");
        respond(request, 200, error.to_string(), &[]);
        return;
    };
    let session =
        header(&request, "Mcp-Session-Id").map(str::to_string).unwrap_or_else(|| new_token()[..32].to_string());
    let session_header = [("Mcp-Session-Id", session)];
    let reply = match payload {
        Value::Array(items) => {
            let replies: Vec<Value> = items.into_iter().filter_map(|item| handle_rpc(item, context)).collect();
            if replies.is_empty() { None } else { Some(Value::Array(replies)) }
        }
        single => handle_rpc(single, context),
    };
    match reply {
        Some(value) => respond(request, 200, value.to_string(), &session_header),
        None => respond(request, 202, String::new(), &session_header),
    }
}

fn rpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn rpc_result(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

/// Handles one JSON-RPC message; `None` for notifications and responses.
fn handle_rpc(message: Value, context: &Context) -> Option<Value> {
    let id = message.get("id").cloned();
    let method = message.get("method").and_then(Value::as_str);
    let (Some(id), Some(method)) = (id, method) else {
        return None;
    };
    let params = message.get("params").cloned().unwrap_or(Value::Null);
    Some(match method {
        "initialize" => {
            let requested = params.get("protocolVersion").and_then(Value::as_str).unwrap_or("");
            let version =
                SUPPORTED_PROTOCOLS.iter().find(|v| **v == requested).copied().unwrap_or(SUPPORTED_PROTOCOLS[0]);
            rpc_result(
                id,
                json!({
                    "protocolVersion": version,
                    "capabilities": { "tools": { "listChanged": false } },
                    "serverInfo": { "name": "KafkaUI", "version": crate::APP_VERSION },
                    "instructions": "KafkaUI expose le cluster Kafka connecté dans l'application. Commencez par list_topics, puis get_topic_info, search_messages ou tail_messages. Les messages sont identifiés par (topic, partition, offset) et lisibles en entier avec get_message."
                }),
            )
        }
        "ping" => rpc_result(id, json!({})),
        "tools/list" => rpc_result(id, json!({ "tools": tool_definitions() })),
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("").to_string();
            let arguments = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            context.status.record_call(&name);
            match call_tool(&name, &arguments, context) {
                Ok(output) => rpc_result(
                    id,
                    json!({
                        "content": [{ "type": "text", "text": serde_json::to_string_pretty(&output).unwrap_or_default() }],
                        "structuredContent": output,
                        "isError": false
                    }),
                ),
                Err(ToolError::Unknown) => rpc_error(id, -32602, &format!("Unknown tool: {name}")),
                Err(ToolError::Failed(message)) => {
                    rpc_result(id, json!({ "content": [{ "type": "text", "text": message }], "isError": true }))
                }
            }
        }
        _ => rpc_error(id, -32601, &format!("Method not found: {method}")),
    })
}

enum ToolError {
    Unknown,
    Failed(String),
}

impl From<Error> for ToolError {
    fn from(error: Error) -> Self {
        ToolError::Failed(error.to_string())
    }
}

pub const TOOL_DESCRIPTIONS: [(&str, &str); 6] = [
    ("list_topics", "Liste les topics du broker (nom, partitions, réplication)."),
    ("get_topic_info", "Décrit un topic : partitions, offsets, volume, plage temporelle."),
    ("search_messages", "Recherche texte/regex, filtres horodatage et partition, pagination par curseur."),
    ("get_message", "Lit un message exact (topic + partition + offset), valeur complète."),
    ("tail_messages", "Derniers N messages d'un ou plusieurs topics."),
    ("produce_message", "Publie un message (uniquement si l'écriture est autorisée)."),
];

fn tool_definitions() -> Value {
    json!([
        {
            "name": "list_topics",
            "description": "Liste les topics du broker Kafka connecté dans KafkaUI, avec leur nombre de partitions. Point de départ pour explorer les données : les noms retournés alimentent les autres outils.",
            "inputSchema": { "type": "object", "properties": {} },
            "annotations": { "readOnlyHint": true }
        },
        {
            "name": "get_topic_info",
            "description": "Décrit un topic : nombre de partitions, offsets et volume de chaque partition, horodatage du message le plus ancien et du plus récent.",
            "inputSchema": {
                "type": "object",
                "properties": { "topic": { "type": "string", "description": "Nom du topic." } },
                "required": ["topic"]
            },
            "annotations": { "readOnlyHint": true }
        },
        {
            "name": "search_messages",
            "description": "Recherche dans les messages Kafka, du plus récent vers le plus ancien. `topics` : noms séparés par des virgules (vide = tous les topics). `text` : texte cherché (`regex` = true pour une expression régulière ; vide = liste les messages les plus récents). `from`/`to` : bornes ISO 8601. La réponse contient `matches`, `scanned`, `exhausted`, `nextCursor` et `notice` : si `exhausted` est faux, rappeler l'outil avec `cursor` = `nextCursor`.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "topics": { "type": "string", "description": "Noms de topics séparés par des virgules (vide = tous)." },
                    "text": { "type": "string", "description": "Texte cherché ; vide = messages les plus récents." },
                    "searchInKey": { "type": "boolean", "description": "Chercher aussi dans la clé." },
                    "searchInValue": { "type": "boolean", "description": "Chercher dans la valeur (vrai par défaut)." },
                    "searchInHeaders": { "type": "boolean", "description": "Chercher aussi dans les en-têtes." },
                    "caseSensitive": { "type": "boolean", "description": "Sensible à la casse." },
                    "regex": { "type": "boolean", "description": "Interpréter text comme une expression régulière." },
                    "partition": { "type": "integer", "description": "Restreindre à une partition." },
                    "from": { "type": "string", "description": "Borne basse d'horodatage (ISO 8601)." },
                    "to": { "type": "string", "description": "Borne haute d'horodatage (ISO 8601)." },
                    "maxResults": { "type": "integer", "description": "Messages renvoyés au maximum (défaut 50, max 1000)." },
                    "maxScanned": { "type": "integer", "description": "Messages analysés au maximum (défaut 20000, max 200000)." },
                    "cursor": { "type": "string", "description": "Curseur de reprise (nextCursor)." }
                }
            },
            "annotations": { "readOnlyHint": true }
        },
        {
            "name": "get_message",
            "description": "Lit le message exact identifié par topic, partition et offset et renvoie sa valeur complète, sa clé et ses en-têtes.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "topic": { "type": "string" },
                    "partition": { "type": "integer" },
                    "offset": { "type": "integer" }
                },
                "required": ["topic", "partition", "offset"]
            },
            "annotations": { "readOnlyHint": true }
        },
        {
            "name": "tail_messages",
            "description": "Renvoie les N derniers messages (par partition) d'un topic ou d'une liste de topics séparés par des virgules. `includeValues` = false pour ne voir que les métadonnées.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "topics": { "type": "string", "description": "Nom du topic, ou plusieurs noms séparés par des virgules." },
                    "count": { "type": "integer", "description": "Messages par partition (défaut 20, max 500)." },
                    "includeValues": { "type": "boolean", "description": "Renvoyer la valeur (vrai par défaut)." }
                },
                "required": ["topics"]
            },
            "annotations": { "readOnlyHint": true }
        },
        {
            "name": "produce_message",
            "description": "Publie un message sur un topic (écriture). Disponible uniquement si l'écriture est autorisée dans KafkaUI > Réglages > MCP.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "topic": { "type": "string" },
                    "value": { "type": "string", "description": "Valeur (texte ou JSON)." },
                    "key": { "type": "string", "description": "Clé (facultative)." }
                },
                "required": ["topic", "value"]
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": false }
        }
    ])
}

fn arg_str<'a>(args: &'a Value, name: &str) -> Option<&'a str> {
    args.get(name).and_then(Value::as_str).filter(|s| !s.is_empty())
}

fn arg_bool(args: &Value, name: &str) -> Option<bool> {
    args.get(name).and_then(|v| v.as_bool().or_else(|| v.as_str().map(|s| s.eq_ignore_ascii_case("true"))))
}

fn arg_i64(args: &Value, name: &str) -> Option<i64> {
    args.get(name).and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.trim().parse().ok())))
}

fn split_topics(value: Option<&str>) -> Vec<String> {
    let mut topics: Vec<String> =
        value.unwrap_or("").split([',', ';', '\n']).map(|t| t.trim().to_string()).filter(|t| !t.is_empty()).collect();
    topics.dedup();
    topics
}

fn describe_message(message: &KafkaMessage, full_value: bool) -> Value {
    let mut value = message.value.clone();
    let mut truncated = false;
    if let Some(text) = value.as_mut()
        && !full_value
        && text.chars().count() > MAX_VALUE_CHARS
    {
        *text = text.chars().take(MAX_VALUE_CHARS).collect();
        truncated = true;
    }
    let headers: serde_json::Map<String, Value> =
        message.headers.iter().map(|(k, v)| (k.clone(), Value::String(v.clone()))).collect();
    json!({
        "topic": &*message.topic,
        "partition": message.partition,
        "offset": message.offset,
        "timestamp": format_iso(message.timestamp),
        "key": message.key,
        "value": value,
        "valueTruncated": truncated,
        "valueLength": message.value.as_ref().map(|v| v.chars().count()).unwrap_or(0),
        "headers": if headers.is_empty() { Value::Null } else { Value::Object(headers) }
    })
}

fn call_tool(name: &str, args: &Value, context: &Context) -> std::result::Result<Value, ToolError> {
    let known = TOOL_DESCRIPTIONS.iter().any(|(n, _)| *n == name);
    if !known {
        return Err(ToolError::Unknown);
    }
    let client = context.slot.get().ok_or_else(|| {
        ToolError::Failed("KafkaUI n'est connecté à aucun broker : connectez-vous dans l'application.".into())
    })?;
    let broker = client.bootstrap().to_string();
    match name {
        "list_topics" => {
            let topics = client.list_topics()?;
            let visible: Vec<&TopicInfo> = topics.iter().filter(|t| !t.internal).collect();
            Ok(json!({
                "broker": broker,
                "count": visible.len(),
                "topics": visible.iter().map(|t| json!({
                    "name": t.name,
                    "partitions": t.partitions,
                    "replicationFactor": t.replication_factor
                })).collect::<Vec<_>>()
            }))
        }
        "get_topic_info" => {
            let topic = arg_str(args, "topic").ok_or_else(|| ToolError::Failed("`topic` est obligatoire.".into()))?;
            let overview = client.topic_overview(topic)?;
            Ok(json!({
                "broker": broker,
                "topic": overview.topic,
                "partitionCount": overview.partitions.len(),
                "totalMessages": overview.total_messages(),
                "partitions": overview.partitions.iter().map(|p| json!({
                    "id": p.partition,
                    "leader": p.leader,
                    "lowOffset": p.low,
                    "highOffset": p.high,
                    "messages": (p.high - p.low).max(0),
                    "firstTimestamp": p.first_timestamp.map(format_iso),
                    "lastTimestamp": p.last_timestamp.map(format_iso)
                })).collect::<Vec<_>>()
            }))
        }
        "search_messages" => {
            let parse_time = |field: &str| -> std::result::Result<Option<i64>, ToolError> {
                match arg_str(args, field) {
                    None => Ok(None),
                    Some(text) => parse_timestamp(text).map(Some).ok_or_else(|| {
                        ToolError::Failed(format!("`{field}` n'est pas une date ISO 8601 valide : {text}"))
                    }),
                }
            };
            let request = SearchRequest {
                topics: split_topics(arg_str(args, "topics")),
                text: arg_str(args, "text").map(str::to_string),
                search_in_key: arg_bool(args, "searchInKey").unwrap_or(false),
                search_in_value: arg_bool(args, "searchInValue").unwrap_or(true),
                search_in_headers: arg_bool(args, "searchInHeaders").unwrap_or(false),
                case_sensitive: arg_bool(args, "caseSensitive").unwrap_or(false),
                regex: arg_bool(args, "regex").unwrap_or(false),
                partition: arg_i64(args, "partition").map(|p| p as i32),
                from: parse_time("from")?,
                to: parse_time("to")?,
                max_results: arg_i64(args, "maxResults").unwrap_or(SEARCH_DEFAULT_MAX_RESULTS as i64).max(1) as usize,
                max_scanned: arg_i64(args, "maxScanned").unwrap_or(SEARCH_DEFAULT_MAX_SCANNED as i64).max(1) as usize,
            };
            let result = client.search(&request, arg_str(args, "cursor"))?;
            let mut summary = format!("{} match(es) over {} scanned message(s)", result.messages.len(), result.scanned);
            if !result.exhausted {
                summary.push_str("; more results available: call again with `cursor` = nextCursor");
            }
            Ok(json!({
                "searchedText": request.text,
                "isRegex": request.regex,
                "summary": summary,
                "count": result.messages.len(),
                "scanned": result.scanned,
                "exhausted": result.exhausted,
                "nextCursor": result.next_cursor,
                "unreadableTopics": result.unreadable_topics,
                "notice": result.notice,
                "matches": result.messages.iter().map(|m| describe_message(m, false)).collect::<Vec<_>>()
            }))
        }
        "get_message" => {
            let topic = arg_str(args, "topic").ok_or_else(|| ToolError::Failed("`topic` est obligatoire.".into()))?;
            let partition = arg_i64(args, "partition")
                .ok_or_else(|| ToolError::Failed("`partition` est obligatoire.".into()))?
                as i32;
            let offset =
                arg_i64(args, "offset").ok_or_else(|| ToolError::Failed("`offset` est obligatoire.".into()))?;
            match client.get_message(topic, partition, offset)? {
                Some(message) => Ok(json!({ "found": true, "message": describe_message(&message, true) })),
                None => Ok(json!({
                    "found": false,
                    "topic": topic,
                    "partition": partition,
                    "offset": offset,
                    "message": format!("No message at {topic}[{partition}]@{offset} (offset hors du log actuel, message supprimé ou compacté).")
                })),
            }
        }
        "tail_messages" => {
            let topics = split_topics(arg_str(args, "topics"));
            if topics.is_empty() {
                return Err(ToolError::Failed("`topics` est obligatoire (noms séparés par des virgules).".into()));
            }
            let count = arg_i64(args, "count").unwrap_or(20).clamp(1, 500) as usize;
            let include_values = arg_bool(args, "includeValues").unwrap_or(true);
            let (mut messages, _) = client.latest_messages(&topics, count)?;
            messages.sort_by(KafkaMessage::newest_first);
            Ok(json!({
                "topics": topics,
                "requested": count,
                "count": messages.len(),
                "messages": messages.iter().map(|m| {
                    let mut value = describe_message(m, false);
                    if !include_values
                        && let Some(object) = value.as_object_mut() {
                            object.remove("value");
                        }
                    value
                }).collect::<Vec<_>>()
            }))
        }
        "produce_message" => {
            if !context.writes_enabled {
                return Err(ToolError::Failed(
                    "Écriture désactivée : activez « Autoriser l'écriture » dans KafkaUI > Réglages > MCP.".into(),
                ));
            }
            let topic = arg_str(args, "topic").ok_or_else(|| ToolError::Failed("`topic` est obligatoire.".into()))?;
            let value = args.get("value").and_then(Value::as_str).unwrap_or("").to_string();
            let key = arg_str(args, "key").map(str::to_string);
            let result = client.produce(&OutgoingMessage {
                topic: topic.to_string(),
                key: key.clone(),
                value: value.clone(),
                ..Default::default()
            })?;
            Ok(json!({
                "produced": true,
                "topic": topic,
                "key": key,
                "partition": result.partition,
                "offset": result.offset,
                "bytes": value.len()
            }))
        }
        _ => Err(ToolError::Unknown),
    }
}

/// `mcp.json` snippet for VS Code / Claude clients.
pub fn client_config(url: &str, token: &str) -> String {
    serde_json::to_string_pretty(&json!({
        "servers": {
            "kafkaui": {
                "type": "http",
                "url": url,
                "headers": { "Authorization": format!("Bearer {token}") }
            }
        }
    }))
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn post(url: &str, token: &str, body: Value) -> (u16, String) {
        let agent = ureq::Agent::new_with_config(ureq::Agent::config_builder().http_status_as_error(false).build());
        let mut response = agent
            .post(url)
            .header("Authorization", &format!("Bearer {token}"))
            .header("Accept", "application/json, text/event-stream")
            .send_json(body)
            .unwrap();
        let status = response.status().as_u16();
        (status, response.body_mut().read_to_string().unwrap_or_default())
    }

    #[test]
    fn server_speaks_json_rpc() {
        let settings = McpSettings { enabled: true, port: 0, token: "secret".into(), writes_enabled: false };
        let status = Arc::new(McpStatus::default());
        let server = McpServer::start(&settings, ConnectionSlot::default(), status.clone()).unwrap();
        assert!(status.running.load(Ordering::Relaxed));

        let (code, body) = post(
            &server.url,
            "secret",
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}),
        );
        assert_eq!(code, 200);
        let value: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["result"]["protocolVersion"], "2025-03-26");

        let (code, _) = post(&server.url, "secret", json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
        assert_eq!(code, 202);

        let (_, body) = post(&server.url, "secret", json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}));
        let value: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["result"]["tools"].as_array().unwrap().len(), 6);

        // Not connected: tool error, not protocol error.
        let (_, body) = post(
            &server.url,
            "secret",
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_topics","arguments":{}}}),
        );
        let value: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["result"]["isError"], true);
        assert_eq!(status.tool_calls.load(Ordering::Relaxed), 1);

        let (code, _) = post(&server.url, "wrong", json!({"jsonrpc":"2.0","id":4,"method":"ping"}));
        assert_eq!(code, 401);
        drop(server);
        assert!(!status.running.load(Ordering::Relaxed));
    }
}
