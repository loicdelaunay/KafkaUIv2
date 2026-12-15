//! `.proto` schema loader: scans a folder (recursively), extracts messages and
//! enums, and generates ready-to-fill JSON templates. Enum fields are listed
//! with their JSON path to drive the editor auto-completion.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use parking_lot::Mutex;
use serde_json::{Map, Value};

use crate::error::{Error, Result};

const MAX_TEMPLATE_DEPTH: usize = 12;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtoField {
    pub name: String,
    pub type_name: String,
    /// Field number (`= 3`).
    pub number: i64,
    pub repeated: bool,
    pub optional: bool,
    pub is_map: bool,
    pub map_key_type: Option<String>,
    pub oneof: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtoMessage {
    pub name: String,
    pub full_name: String,
    pub fields: Vec<ProtoField>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtoEnum {
    pub name: String,
    pub full_name: String,
    pub values: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct ProtoFile {
    pub path: PathBuf,
    pub syntax: Option<String>,
    pub package: Option<String>,
    pub messages: Vec<ProtoMessage>,
    pub enums: Vec<ProtoEnum>,
}

/// Format of the JSON keys of generated templates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum JsonKeyStyle {
    #[default]
    CamelCase,
    PascalCase,
    Original,
}

impl JsonKeyStyle {
    pub const ALL: [JsonKeyStyle; 3] = [Self::CamelCase, Self::PascalCase, Self::Original];

    pub fn label(self) -> &'static str {
        match self {
            Self::CamelCase => "camelCase",
            Self::PascalCase => "PascalCase",
            Self::Original => "Nom .proto",
        }
    }
}

/// An enum field reachable from a message, with its JSON key path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumFieldHint {
    pub path: Vec<String>,
    pub enum_name: String,
    pub values: Vec<String>,
}

impl EnumFieldHint {
    pub fn path_string(&self) -> String {
        self.path.join(".")
    }

    pub fn short_enum_name(&self) -> &str {
        short_name(&self.enum_name)
    }
}

/// What the type of a field resolves to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldKind {
    /// `int32`, `string`, `bool`…
    Scalar,
    /// `google.protobuf.*` types with a JSON mapping (Timestamp, wrappers…).
    WellKnown,
    /// Full name of the enum.
    Enum(String),
    /// Full name of the message.
    Message(String),
    /// Type not found in the loaded schemas.
    Unknown,
}

/// A leaf value reachable from a message, with its JSON path (`lines[0].qty`):
/// suggestions for the JSON property of the watches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldPath {
    pub path: String,
    /// Readable type (`double`, `enum Status`, `Timestamp`, `map<string, Line>`).
    pub type_label: String,
    /// The value is a number (min/max/average make sense).
    pub numeric: bool,
}

/// `demo.v1.Order.Line` -> `Line`.
pub fn short_name(full_name: &str) -> &str {
    full_name.rsplit('.').next().unwrap_or(full_name)
}

fn is_numeric_type(type_name: &str) -> bool {
    matches!(
        type_name.trim_start_matches('.'),
        "double"
            | "float"
            | "int32"
            | "int64"
            | "uint32"
            | "uint64"
            | "sint32"
            | "sint64"
            | "fixed32"
            | "fixed64"
            | "sfixed32"
            | "sfixed64"
            | "google.protobuf.DoubleValue"
            | "google.protobuf.FloatValue"
            | "google.protobuf.Int32Value"
            | "google.protobuf.Int64Value"
            | "google.protobuf.UInt32Value"
            | "google.protobuf.UInt64Value"
    )
}

/// Every message and enum of a folder.
#[derive(Debug, Clone)]
pub struct ProtoCatalog {
    pub root: PathBuf,
    pub files: Vec<ProtoFile>,
    pub messages: HashMap<String, ProtoMessage>,
    pub enums: HashMap<String, ProtoEnum>,
    /// Message full name -> file name.
    pub sources: HashMap<String, String>,
}

impl ProtoCatalog {
    pub fn new(root: PathBuf, files: Vec<ProtoFile>) -> Self {
        let mut messages = HashMap::new();
        let mut enums = HashMap::new();
        let mut sources = HashMap::new();
        for file in &files {
            let file_name = file.path.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_default();
            for message in &file.messages {
                messages.entry(message.full_name.clone()).or_insert_with(|| message.clone());
                sources.entry(message.full_name.clone()).or_insert_with(|| file_name.clone());
            }
            for e in &file.enums {
                enums.entry(e.full_name.clone()).or_insert_with(|| e.clone());
            }
        }
        Self { root, files, messages, enums, sources }
    }

    /// Message names sorted case-insensitively.
    pub fn message_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.messages.keys().cloned().collect();
        names.sort_by_key(|n| n.to_lowercase());
        names
    }

    /// JSON template for a message (2 space indent, nested messages expanded).
    pub fn json_template(&self, full_name: &str, style: JsonKeyStyle) -> Result<String> {
        if !self.messages.contains_key(full_name) {
            return Err(Error::new(format!("Message introuvable dans les schémas chargés : {full_name}")));
        }
        let value = self.build_message(full_name, &mut HashSet::new(), 0, style);
        Ok(serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".into()))
    }

    fn build_message(&self, full_name: &str, path: &mut HashSet<String>, depth: usize, style: JsonKeyStyle) -> Value {
        if depth >= MAX_TEMPLATE_DEPTH || !path.insert(full_name.to_string()) {
            return Value::Object(Map::new());
        }
        let Some(message) = self.messages.get(full_name) else {
            path.remove(full_name);
            return Value::Object(Map::new());
        };
        let mut object = Map::new();
        for field in &message.fields {
            object.insert(
                apply_key_style(&field.name, style),
                self.build_field(field, full_name, path, depth + 1, style),
            );
        }
        path.remove(full_name);
        Value::Object(object)
    }

    fn build_field(
        &self,
        field: &ProtoField,
        scope: &str,
        path: &mut HashSet<String>,
        depth: usize,
        style: JsonKeyStyle,
    ) -> Value {
        if field.is_map {
            return Value::Object(Map::new());
        }
        if field.repeated {
            return Value::Array(Vec::new());
        }
        if let Some(value) = scalar_default(&field.type_name) {
            return value;
        }
        if let Some(value) = well_known_default(&field.type_name) {
            return value;
        }
        if let Some(resolved) = self.resolve_type(&field.type_name, scope) {
            if self.messages.contains_key(&resolved) {
                return self.build_message(&resolved, path, depth, style);
            }
            if let Some(e) = self.enums.get(&resolved) {
                return Value::String(e.values.first().cloned().unwrap_or_default());
            }
        }
        Value::Object(Map::new())
    }

    /// Enum fields reachable from the message, with paths in `style`.
    pub fn enum_fields(&self, full_name: &str, style: JsonKeyStyle) -> Result<Vec<EnumFieldHint>> {
        let message = self
            .messages
            .get(full_name)
            .ok_or_else(|| Error::new(format!("Message introuvable dans les schémas chargés : {full_name}")))?;
        let mut results = Vec::new();
        self.collect_enum_hints(message, &[], &mut HashSet::new(), 0, style, &mut results);
        Ok(results)
    }

    fn collect_enum_hints(
        &self,
        message: &ProtoMessage,
        current: &[String],
        visited: &mut HashSet<String>,
        depth: usize,
        style: JsonKeyStyle,
        results: &mut Vec<EnumFieldHint>,
    ) {
        if depth >= MAX_TEMPLATE_DEPTH || !visited.insert(message.full_name.clone()) {
            return;
        }
        for field in &message.fields {
            let mut path = current.to_vec();
            path.push(apply_key_style(&field.name, style));
            let Some(resolved) = self.resolve_type(&field.type_name, &message.full_name) else {
                continue;
            };
            if !field.is_map
                && let Some(e) = self.enums.get(&resolved)
            {
                results.push(EnumFieldHint { path, enum_name: e.full_name.clone(), values: e.values.clone() });
                continue;
            }
            if let Some(child) = self.messages.get(&resolved) {
                self.collect_enum_hints(child, &path, visited, depth + 1, style, results);
            }
        }
        visited.remove(&message.full_name);
    }

    /// What the type of `field` (declared in message `scope`) resolves to.
    pub fn field_kind(&self, field: &ProtoField, scope: &str) -> FieldKind {
        if scalar_default(&field.type_name).is_some() {
            return FieldKind::Scalar;
        }
        if well_known_default(&field.type_name).is_some() {
            return FieldKind::WellKnown;
        }
        match self.resolve_type(&field.type_name, scope) {
            Some(resolved) if self.enums.contains_key(&resolved) => FieldKind::Enum(resolved),
            Some(resolved) => FieldKind::Message(resolved),
            None => FieldKind::Unknown,
        }
    }

    /// Readable type of a field, without its `repeated` mark (`int32`,
    /// `enum Status`, `Line`, `Timestamp`, `map<string, Line>`).
    pub fn type_label(&self, field: &ProtoField, scope: &str) -> String {
        let base = match self.field_kind(field, scope) {
            FieldKind::Scalar | FieldKind::Unknown => field.type_name.clone(),
            FieldKind::WellKnown => short_name(&field.type_name).to_string(),
            FieldKind::Enum(full) => format!("enum {}", short_name(&full)),
            FieldKind::Message(full) => short_name(&full).to_string(),
        };
        match (&field.map_key_type, field.is_map) {
            (Some(key), true) => format!("map<{key}, {}>", base.trim_start_matches("enum ")),
            _ => base,
        }
    }

    /// Every leaf value reachable from the message with its JSON path in
    /// `style` (repeated fields use their first element: `lines[0].qty`).
    pub fn field_paths(&self, full_name: &str, style: JsonKeyStyle) -> Result<Vec<FieldPath>> {
        let message = self
            .messages
            .get(full_name)
            .ok_or_else(|| Error::new(format!("Message introuvable dans les schémas chargés : {full_name}")))?;
        let mut results = Vec::new();
        self.collect_paths(message, "", &mut HashSet::new(), 0, style, &mut results);
        Ok(results)
    }

    fn collect_paths(
        &self,
        message: &ProtoMessage,
        prefix: &str,
        visited: &mut HashSet<String>,
        depth: usize,
        style: JsonKeyStyle,
        results: &mut Vec<FieldPath>,
    ) {
        if depth >= MAX_TEMPLATE_DEPTH || !visited.insert(message.full_name.clone()) {
            return;
        }
        for field in &message.fields {
            let key = apply_key_style(&field.name, style);
            let mut path = if prefix.is_empty() { key } else { format!("{prefix}.{key}") };
            let type_label = self.type_label(field, &message.full_name);
            if field.is_map {
                results.push(FieldPath { path, type_label, numeric: false });
                continue;
            }
            if field.repeated {
                path.push_str("[0]");
            }
            match self.field_kind(field, &message.full_name) {
                FieldKind::Message(child) => {
                    if let Some(child) = self.messages.get(&child) {
                        self.collect_paths(child, &path, visited, depth + 1, style, results);
                    }
                }
                _ => results.push(FieldPath { path, type_label, numeric: is_numeric_type(&field.type_name) }),
            }
        }
        visited.remove(&message.full_name);
    }

    /// Resolves a field type to a message/enum full name (absolute names,
    /// same package, nested scopes).
    pub fn resolve_type(&self, type_name: &str, scope: &str) -> Option<String> {
        let mut candidates = Vec::new();
        if let Some(absolute) = type_name.strip_prefix('.') {
            candidates.push(absolute.to_string());
        } else {
            let mut current = scope.to_string();
            while !current.is_empty() {
                candidates.push(format!("{current}.{type_name}"));
                current = match current.rfind('.') {
                    Some(dot) => current[..dot].to_string(),
                    None => String::new(),
                };
            }
            candidates.push(type_name.to_string());
        }
        candidates.into_iter().find(|c| self.messages.contains_key(c) || self.enums.contains_key(c))
    }
}

/// `alerts_indexes` -> `alertsIndexes` (camel) / `AlertsIndexes` (pascal).
pub fn apply_key_style(name: &str, style: JsonKeyStyle) -> String {
    if style == JsonKeyStyle::Original || name.is_empty() {
        return name.to_string();
    }
    let mut upper_next = style == JsonKeyStyle::PascalCase;
    let mut out = String::with_capacity(name.len());
    for c in name.chars() {
        if c == '_' {
            upper_next = true;
            continue;
        }
        if upper_next {
            out.extend(c.to_uppercase());
        } else {
            out.push(c);
        }
        upper_next = false;
    }
    if out.is_empty() { name.to_string() } else { out }
}

fn scalar_default(type_name: &str) -> Option<Value> {
    Some(match type_name {
        "double" | "float" => serde_json::json!(0.0),
        "int32" | "int64" | "uint32" | "uint64" | "sint32" | "sint64" | "fixed32" | "fixed64" | "sfixed32"
        | "sfixed64" => serde_json::json!(0),
        "bool" => Value::Bool(false),
        "string" | "bytes" => Value::String(String::new()),
        _ => return None,
    })
}

fn well_known_default(type_name: &str) -> Option<Value> {
    let name = type_name.trim_start_matches('.');
    Some(match name {
        "google.protobuf.Timestamp" => Value::String("2024-01-01T00:00:00Z".into()),
        "google.protobuf.Duration" | "google.protobuf.FieldMask" => Value::String(String::new()),
        "google.protobuf.Struct" | "google.protobuf.Empty" => Value::Object(Map::new()),
        "google.protobuf.ListValue" => Value::Array(Vec::new()),
        "google.protobuf.Value" | "google.protobuf.NullValue" => Value::Null,
        "google.protobuf.Any" => serde_json::json!({ "@type": "" }),
        "google.protobuf.BoolValue" => Value::Bool(false),
        "google.protobuf.StringValue" | "google.protobuf.BytesValue" => Value::String(String::new()),
        "google.protobuf.FloatValue" | "google.protobuf.DoubleValue" => serde_json::json!(0.0),
        "google.protobuf.Int32Value"
        | "google.protobuf.Int64Value"
        | "google.protobuf.UInt32Value"
        | "google.protobuf.UInt64Value" => serde_json::json!(0),
        _ => return None,
    })
}

// ---------------------------------------------------------------- loading

struct CacheEntry {
    signature: String,
    catalog: Arc<ProtoCatalog>,
}

static CACHE: Mutex<Option<HashMap<PathBuf, CacheEntry>>> = Mutex::new(None);

fn resolve_root(root: &str) -> Result<PathBuf> {
    let root = root.trim().trim_matches('"');
    if root.is_empty() {
        return Err(Error::new("Saisissez le chemin du dossier contenant les fichiers .proto."));
    }
    let path = PathBuf::from(root);
    let path = std::fs::canonicalize(&path).unwrap_or(path);
    if !path.is_dir() {
        return Err(Error::new(format!("Le dossier n'existe pas : {}", path.display())));
    }
    Ok(path)
}

fn proto_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().map(|e| e.eq_ignore_ascii_case("proto")).unwrap_or(false) {
                files.push(path);
            }
        }
    }
    files.sort_by_key(|p| p.to_string_lossy().to_lowercase());
    files
}

fn signature(files: &[PathBuf]) -> String {
    let mut out = String::new();
    for file in files {
        let meta = std::fs::metadata(file).ok();
        let len = meta.as_ref().map(|m| m.len()).unwrap_or(0);
        let modified = meta
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
            .map(|d| d.as_millis())
            .unwrap_or(0);
        out.push_str(&format!("{}|{len}|{modified};", file.display()));
    }
    out
}

/// Loads a folder, reusing the cached catalog while no `.proto` file changed.
/// `force` always re-parses.
pub fn load_folder(root: &str, force: bool) -> Result<Arc<ProtoCatalog>> {
    let root = resolve_root(root)?;
    let files = proto_files(&root);
    if files.is_empty() {
        return Err(Error::new(format!("Aucun fichier .proto trouvé dans {}.", root.display())));
    }
    let sig = signature(&files);
    if !force
        && let Some(entry) = CACHE.lock().as_ref().and_then(|c| c.get(&root))
        && entry.signature == sig
    {
        return Ok(entry.catalog.clone());
    }
    let parsed: Vec<ProtoFile> = files
        .iter()
        .filter_map(|path| match std::fs::read_to_string(path) {
            Ok(text) => Some(parse_file(path, &text)),
            Err(error) => {
                log::warn!("cannot read {}: {error}", path.display());
                None
            }
        })
        .collect();
    let catalog = Arc::new(ProtoCatalog::new(root.clone(), parsed));
    CACHE.lock().get_or_insert_with(HashMap::new).insert(root, CacheEntry { signature: sig, catalog: catalog.clone() });
    Ok(catalog)
}

// ---------------------------------------------------------------- parsing

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Ident,
    Number,
    Str,
    Symbol,
}

#[derive(Debug, Clone)]
struct Token {
    kind: Kind,
    text: String,
}

fn tokenize(source: &str) -> Vec<Token> {
    let chars: Vec<char> = source.chars().collect();
    let mut tokens = Vec::new();
    let mut i = 0;
    let n = chars.len();
    while i < n {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        if c == '/' && i + 1 < n && chars[i + 1] == '/' {
            while i < n && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }
        if c == '/' && i + 1 < n && chars[i + 1] == '*' {
            i += 2;
            while i + 1 < n && !(chars[i] == '*' && chars[i + 1] == '/') {
                i += 1;
            }
            i = (i + 2).min(n);
            continue;
        }
        if c == '"' || c == '\'' {
            let quote = c;
            let start = i;
            i += 1;
            while i < n && chars[i] != quote {
                if chars[i] == '\\' {
                    i += 1;
                }
                i += 1;
            }
            i = (i + 1).min(n);
            tokens.push(Token { kind: Kind::Str, text: chars[start..i].iter().collect() });
            continue;
        }
        if c.is_ascii_digit() {
            let start = i;
            while i < n && (chars[i].is_ascii_alphanumeric() || chars[i] == '.' || chars[i] == '_') {
                i += 1;
            }
            tokens.push(Token { kind: Kind::Number, text: chars[start..i].iter().collect() });
            continue;
        }
        if c.is_alphabetic()
            || c == '_'
            || (c == '.' && i + 1 < n && (chars[i + 1].is_alphabetic() || chars[i + 1] == '_'))
        {
            let start = i;
            i += 1;
            while i < n && (chars[i].is_alphanumeric() || chars[i] == '_' || chars[i] == '.') {
                i += 1;
            }
            tokens.push(Token { kind: Kind::Ident, text: chars[start..i].iter().collect() });
            continue;
        }
        tokens.push(Token { kind: Kind::Symbol, text: c.to_string() });
        i += 1;
    }
    tokens
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    messages: Vec<ProtoMessage>,
    enums: Vec<ProtoEnum>,
    syntax: Option<String>,
    package: Option<String>,
}

/// Parses one `.proto` file (tolerant: unknown statements are skipped).
pub fn parse_file(path: &Path, text: &str) -> ProtoFile {
    let mut parser =
        Parser { tokens: tokenize(text), pos: 0, messages: Vec::new(), enums: Vec::new(), syntax: None, package: None };
    parser.parse();
    ProtoFile {
        path: path.to_path_buf(),
        syntax: parser.syntax,
        package: parser.package,
        messages: parser.messages,
        enums: parser.enums,
    }
}

fn join(prefix: &str, name: &str) -> String {
    if prefix.is_empty() || name.is_empty() { format!("{prefix}{name}") } else { format!("{prefix}.{name}") }
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn at_end(&self) -> bool {
        self.pos >= self.tokens.len()
    }

    fn is_symbol(&self, symbol: &str) -> bool {
        matches!(self.peek(), Some(t) if t.kind == Kind::Symbol && t.text == symbol)
    }

    fn ident_text(&self) -> Option<String> {
        self.peek().filter(|t| t.kind == Kind::Ident).map(|t| t.text.clone())
    }

    /// Value of the current number token (decimal, hex or octal), 0 if unreadable.
    fn number_text(&self) -> i64 {
        let text = self.peek().map(|t| t.text.as_str()).unwrap_or("");
        if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
            i64::from_str_radix(hex, 16).unwrap_or(0)
        } else if text.len() > 1 && text.starts_with('0') {
            i64::from_str_radix(&text[1..], 8).unwrap_or(0)
        } else {
            text.parse().unwrap_or(0)
        }
    }

    fn match_symbol(&mut self, symbol: &str) -> bool {
        if self.is_symbol(symbol) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn parse(&mut self) {
        while !self.at_end() {
            if self.match_symbol(";") {
                continue;
            }
            match self.ident_text().as_deref() {
                Some("syntax") | Some("edition") => {
                    self.pos += 1;
                    self.match_symbol("=");
                    if let Some(t) = self.peek().filter(|t| t.kind == Kind::Str) {
                        self.syntax = Some(t.text.trim_matches(['"', '\'']).to_string());
                        self.pos += 1;
                    }
                    self.skip_statement();
                }
                Some("package") => {
                    self.pos += 1;
                    if let Some(name) = self.ident_text() {
                        self.package = Some(name);
                        self.pos += 1;
                    }
                    self.skip_statement();
                }
                Some("message") => {
                    let prefix = self.package.clone().unwrap_or_default();
                    self.parse_message(&prefix);
                }
                Some("enum") => {
                    let prefix = self.package.clone().unwrap_or_default();
                    self.parse_enum(&prefix);
                }
                Some("service") | Some("extend") => self.skip_block(),
                Some(_) => self.skip_statement(),
                None => self.pos += 1,
            }
        }
    }

    fn parse_message(&mut self, prefix: &str) {
        self.pos += 1; // message
        let name = self.ident_text().unwrap_or_default();
        if !name.is_empty() {
            self.pos += 1;
        }
        let full_name = join(prefix, &name);
        let mut fields = Vec::new();
        if !self.match_symbol("{") {
            if !full_name.is_empty() {
                self.messages.push(ProtoMessage { name, full_name, fields });
            }
            return;
        }
        while !self.at_end() {
            if self.match_symbol("}") {
                break;
            }
            if self.match_symbol(";") {
                continue;
            }
            match self.ident_text().as_deref() {
                Some("message") => {
                    self.parse_message(&full_name);
                    continue;
                }
                Some("enum") => {
                    self.parse_enum(&full_name);
                    continue;
                }
                Some("oneof") => {
                    self.parse_oneof(&mut fields);
                    continue;
                }
                Some("option") | Some("reserved") | Some("extensions") | Some("extend") => {
                    if self.ident_text().as_deref() == Some("extend") {
                        self.skip_block();
                    } else {
                        self.skip_statement();
                    }
                    continue;
                }
                Some("group") => {
                    self.skip_block();
                    continue;
                }
                _ => {}
            }
            match self.try_parse_field() {
                Some(field) => fields.push(field),
                None => self.skip_statement_or_advance(),
            }
        }
        self.messages.push(ProtoMessage { name, full_name, fields });
    }

    fn parse_oneof(&mut self, fields: &mut Vec<ProtoField>) {
        self.pos += 1; // oneof
        let oneof = self.ident_text();
        if oneof.is_some() {
            self.pos += 1;
        }
        if !self.match_symbol("{") {
            return;
        }
        while !self.at_end() {
            if self.match_symbol("}") {
                return;
            }
            if self.match_symbol(";") {
                continue;
            }
            if matches!(self.ident_text().as_deref(), Some("option") | Some("reserved")) {
                self.skip_statement();
                continue;
            }
            match self.try_parse_field() {
                Some(mut field) => {
                    field.oneof = oneof.clone();
                    fields.push(field);
                }
                None => self.skip_statement_or_advance(),
            }
        }
    }

    fn parse_enum(&mut self, prefix: &str) {
        self.pos += 1; // enum
        let name = self.ident_text().unwrap_or_default();
        if !name.is_empty() {
            self.pos += 1;
        }
        let full_name = join(prefix, &name);
        let mut values = Vec::new();
        if !self.match_symbol("{") {
            self.enums.push(ProtoEnum { name, full_name, values });
            return;
        }
        while !self.at_end() {
            if self.match_symbol("}") {
                break;
            }
            if self.match_symbol(";") {
                continue;
            }
            if let Some(text) = self.ident_text() {
                if text == "option" || text == "reserved" {
                    self.skip_statement();
                    continue;
                }
                self.pos += 1;
                if self.match_symbol("=") {
                    self.match_symbol("-");
                    if matches!(self.peek(), Some(t) if t.kind == Kind::Number) {
                        self.pos += 1;
                    }
                    values.push(text);
                }
            } else {
                self.pos += 1;
            }
            self.skip_statement();
        }
        self.enums.push(ProtoEnum { name, full_name, values });
    }

    fn try_parse_field(&mut self) -> Option<ProtoField> {
        let save = self.pos;
        let mut repeated = false;
        let mut optional = false;
        while let Some(modifier) = self.ident_text() {
            match modifier.as_str() {
                "repeated" => repeated = true,
                "optional" => optional = true,
                "required" => {}
                _ => break,
            }
            self.pos += 1;
        }
        if self.ident_text().as_deref() == Some("map")
            && self.tokens.get(self.pos + 1).map(|t| t.text == "<").unwrap_or(false)
        {
            let field = self.try_parse_map(repeated, optional);
            if field.is_some() {
                self.skip_statement();
            } else {
                self.pos = save;
            }
            return field;
        }
        let type_name = self.ident_text()?;
        self.pos += 1;
        let Some(name) = self.ident_text() else {
            self.pos = save;
            return None;
        };
        self.pos += 1;
        if !self.match_symbol("=") || !matches!(self.peek(), Some(t) if t.kind == Kind::Number) {
            self.pos = save;
            return None;
        }
        let number = self.number_text();
        self.pos += 1;
        self.skip_statement();
        Some(ProtoField { name, type_name, number, repeated, optional, is_map: false, map_key_type: None, oneof: None })
    }

    fn try_parse_map(&mut self, repeated: bool, optional: bool) -> Option<ProtoField> {
        self.pos += 1; // map
        if !self.match_symbol("<") {
            return None;
        }
        let key = self.ident_text()?;
        self.pos += 1;
        if !self.match_symbol(",") {
            return None;
        }
        let value = self.ident_text()?;
        self.pos += 1;
        if !self.match_symbol(">") {
            return None;
        }
        let name = self.ident_text()?;
        self.pos += 1;
        if !self.match_symbol("=") || !matches!(self.peek(), Some(t) if t.kind == Kind::Number) {
            return None;
        }
        let number = self.number_text();
        self.pos += 1;
        Some(ProtoField {
            name,
            type_name: value,
            number,
            repeated,
            optional,
            is_map: true,
            map_key_type: Some(key),
            oneof: None,
        })
    }

    /// Skips to the end of the current statement (`;`), stopping before a
    /// closing bracket of the enclosing block.
    fn skip_statement(&mut self) {
        let mut depth = 0i32;
        while let Some(token) = self.peek() {
            if token.kind == Kind::Symbol {
                match token.text.as_str() {
                    ";" if depth == 0 => {
                        self.pos += 1;
                        return;
                    }
                    "}" | "]" | ")" if depth == 0 => return,
                    "{" | "[" | "(" => depth += 1,
                    "}" | "]" | ")" => depth -= 1,
                    _ => {}
                }
            }
            self.pos += 1;
        }
    }

    fn skip_statement_or_advance(&mut self) {
        let before = self.pos;
        self.skip_statement();
        if self.pos == before && !self.is_symbol("}") {
            self.pos += 1;
        }
    }

    fn skip_block(&mut self) {
        let mut depth = 0i32;
        while let Some(token) = self.peek() {
            if token.kind == Kind::Symbol && token.text == "{" {
                depth += 1;
            } else if token.kind == Kind::Symbol && token.text == "}" {
                depth -= 1;
                if depth <= 0 {
                    self.pos += 1;
                    return;
                }
            } else if token.kind == Kind::Symbol && token.text == ";" && depth == 0 {
                self.pos += 1;
                return;
            }
            self.pos += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"
        syntax = "proto3";
        package demo.v1;
        import "google/protobuf/timestamp.proto";
        option csharp_namespace = "Demo";

        // An order
        message Order {
          string order_id = 1;
          Status status = 2 [deprecated = true];
          repeated Line lines = 3;
          map<string, Line> by_sku = 4;
          google.protobuf.Timestamp created_at = 5;
          Customer customer = 6;
          oneof payment {
            string card = 7;
            Wallet wallet = 8;
          }
          message Line { string sku = 1; int32 qty = 2; Unit unit = 3; }
          enum Unit { UNIT_UNSPECIFIED = 0; PIECE = 1; KG = 2; }
          reserved 9, 10;
        }
        message Customer { string name = 1; Order.Unit preferred = 2; Customer referrer = 3; }
        message Wallet { bool enabled = 1; }
        enum Status { STATUS_UNSPECIFIED = 0; PAID = 1; SHIPPED = -2; }
        service Orders { rpc Get (Order) returns (Order); }
    "#;

    fn catalog() -> ProtoCatalog {
        ProtoCatalog::new(PathBuf::from("."), vec![parse_file(Path::new("demo.proto"), SAMPLE)])
    }

    #[test]
    fn parses_messages_and_enums() {
        let file = parse_file(Path::new("demo.proto"), SAMPLE);
        assert_eq!(file.package.as_deref(), Some("demo.v1"));
        assert_eq!(file.syntax.as_deref(), Some("proto3"));
        let names: Vec<_> = file.messages.iter().map(|m| m.full_name.as_str()).collect();
        assert!(names.contains(&"demo.v1.Order"));
        assert!(names.contains(&"demo.v1.Order.Line"));
        let order = file.messages.iter().find(|m| m.name == "Order").unwrap();
        assert_eq!(order.fields.len(), 8);
        assert!(order.fields.iter().any(|f| f.is_map && f.name == "by_sku"));
        assert_eq!(order.fields.iter().filter(|f| f.oneof.is_some()).count(), 2);
        let status = file.enums.iter().find(|e| e.name == "Status").unwrap();
        assert_eq!(status.values, vec!["STATUS_UNSPECIFIED", "PAID", "SHIPPED"]);
    }

    #[test]
    fn template_uses_key_style_and_defaults() {
        let json = catalog().json_template("demo.v1.Order", JsonKeyStyle::CamelCase).unwrap();
        let value: Value = serde_json::from_str(&json).unwrap();
        assert_eq!(value["orderId"], "");
        assert_eq!(value["status"], "STATUS_UNSPECIFIED");
        assert_eq!(value["lines"], serde_json::json!([]));
        assert_eq!(value["bySku"], serde_json::json!({}));
        assert_eq!(value["createdAt"], "2024-01-01T00:00:00Z");
        assert_eq!(value["customer"]["preferred"], "UNIT_UNSPECIFIED");
        // Recursive reference is cut.
        assert_eq!(value["customer"]["referrer"], serde_json::json!({}));
        let pascal = catalog().json_template("demo.v1.Order", JsonKeyStyle::PascalCase).unwrap();
        assert!(pascal.contains("\"OrderId\""));
        let original = catalog().json_template("demo.v1.Order", JsonKeyStyle::Original).unwrap();
        assert!(original.contains("\"order_id\""));
    }

    #[test]
    fn enum_hints_have_paths() {
        let hints = catalog().enum_fields("demo.v1.Order", JsonKeyStyle::CamelCase).unwrap();
        let paths: Vec<String> = hints.iter().map(|h| h.path_string()).collect();
        assert!(paths.contains(&"status".to_string()));
        assert!(paths.contains(&"lines.unit".to_string()));
        assert!(paths.contains(&"customer.preferred".to_string()));
        let status = hints.iter().find(|h| h.path_string() == "status").unwrap();
        assert_eq!(status.short_enum_name(), "Status");
    }

    #[test]
    fn field_numbers_are_parsed() {
        let file = parse_file(Path::new("demo.proto"), SAMPLE);
        let order = file.messages.iter().find(|m| m.name == "Order").unwrap();
        let numbers: Vec<i64> = order.fields.iter().map(|f| f.number).collect();
        assert_eq!(numbers, vec![1, 2, 3, 4, 5, 6, 7, 8]);
    }

    #[test]
    fn field_kinds_and_labels() {
        let catalog = catalog();
        let order = &catalog.messages["demo.v1.Order"];
        let field = |name: &str| order.fields.iter().find(|f| f.name == name).unwrap();
        assert_eq!(catalog.field_kind(field("order_id"), "demo.v1.Order"), FieldKind::Scalar);
        assert_eq!(catalog.field_kind(field("status"), "demo.v1.Order"), FieldKind::Enum("demo.v1.Status".into()));
        assert_eq!(
            catalog.field_kind(field("lines"), "demo.v1.Order"),
            FieldKind::Message("demo.v1.Order.Line".into())
        );
        assert_eq!(catalog.field_kind(field("created_at"), "demo.v1.Order"), FieldKind::WellKnown);
        assert_eq!(catalog.type_label(field("status"), "demo.v1.Order"), "enum Status");
        assert_eq!(catalog.type_label(field("by_sku"), "demo.v1.Order"), "map<string, Line>");
        assert_eq!(catalog.type_label(field("created_at"), "demo.v1.Order"), "Timestamp");
    }

    #[test]
    fn field_paths_list_leaves() {
        let paths = catalog().field_paths("demo.v1.Order", JsonKeyStyle::CamelCase).unwrap();
        let find = |path: &str| paths.iter().find(|p| p.path == path).unwrap_or_else(|| panic!("{path} missing"));
        assert!(!find("orderId").numeric);
        assert_eq!(find("status").type_label, "enum Status");
        assert!(find("lines[0].qty").numeric);
        assert_eq!(find("lines[0].unit").type_label, "enum Unit");
        assert_eq!(find("bySku").type_label, "map<string, Line>");
        assert_eq!(find("createdAt").type_label, "Timestamp");
        assert_eq!(find("customer.name").type_label, "string");
        assert!(find("wallet.enabled").type_label == "bool");
        // Recursive reference is cut (customer.referrer.* is not expanded).
        assert!(!paths.iter().any(|p| p.path.starts_with("customer.referrer.")));
        // Message containers are not leaves.
        assert!(!paths.iter().any(|p| p.path == "customer"));
        let original = catalog().field_paths("demo.v1.Order", JsonKeyStyle::Original).unwrap();
        assert!(original.iter().any(|p| p.path == "lines[0].qty"));
        assert!(original.iter().any(|p| p.path == "order_id"));
    }

    #[test]
    fn key_style_conversion() {
        assert_eq!(apply_key_style("alerts_indexes", JsonKeyStyle::CamelCase), "alertsIndexes");
        assert_eq!(apply_key_style("alerts_indexes", JsonKeyStyle::PascalCase), "AlertsIndexes");
        assert_eq!(apply_key_style("alerts_indexes", JsonKeyStyle::Original), "alerts_indexes");
    }

    #[test]
    fn load_folder_reads_recursively() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub/demo.proto"), SAMPLE).unwrap();
        let catalog = load_folder(dir.path().to_str().unwrap(), false).unwrap();
        assert!(catalog.messages.contains_key("demo.v1.Wallet"));
        assert!(load_folder("Z:/does/not/exist", false).is_err());
    }
}
