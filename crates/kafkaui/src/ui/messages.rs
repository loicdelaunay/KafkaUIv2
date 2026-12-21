//! Message table shared by the topic view, the all-topics view and search
//! results: virtualized rows, resizable/toggleable columns (persisted),
//! per-column filters, live tail with batched UI updates and a detail panel
//! with a read-only JSON editor.

use std::collections::{HashMap, VecDeque};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use gpui_kit::assets::IconName;
use gpui_kit::component::input::{Editor, EditorState, Input, InputEvent, InputState};
use gpui_kit::component::{h_resizable, resizable_panel};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::KafkaMessage;
use kafkaui_core::format::{format_bytes, format_count, format_timestamp, pretty_json, truncate_single_line};
use kafkaui_core::kafka::{TailEvent, TailHandle, TailTarget};
use serde::{Deserialize, Serialize};

use super::m3::{Btn, Checkbox, IconBtn, Tone, TypeScale, banner, empty_state, icon, linear_progress, live_dot, pill};
use crate::shell::Shell;
use crate::state::{AppState, spawn_blocking};
use crate::theme::{M3, M3Ext, state_layer};

const ROW_HEIGHT: f32 = 34.;
const MONO: &str = "Consolas";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ViewMode {
    Topic(String),
    All,
    /// Rows provided by the owner (search results): no load/live controls.
    Static,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Col {
    Topic,
    Partition,
    Offset,
    Timestamp,
    Key,
    Size,
    Value,
}

impl Col {
    fn title(self) -> &'static str {
        match self {
            Col::Topic => "Topic",
            Col::Partition => "Partition",
            Col::Offset => "Offset",
            Col::Timestamp => "Horodatage",
            Col::Key => "Clé",
            Col::Size => "Taille",
            Col::Value => "Valeur",
        }
    }

    fn default_width(self) -> f32 {
        match self {
            Col::Topic => 180.,
            Col::Partition => 90.,
            Col::Offset => 100.,
            Col::Timestamp => 220.,
            Col::Key => 160.,
            Col::Size => 90.,
            Col::Value => 300.,
        }
    }

    fn mono(self) -> bool {
        matches!(self, Col::Key | Col::Value | Col::Offset)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ColState {
    col: Col,
    width: f32,
    visible: bool,
}

fn default_columns(mode: &ViewMode) -> Vec<ColState> {
    let mut cols = Vec::new();
    if !matches!(mode, ViewMode::Topic(_)) {
        cols.push(Col::Topic);
    }
    cols.extend([Col::Partition, Col::Offset, Col::Timestamp, Col::Key, Col::Size, Col::Value]);
    cols.into_iter().map(|col| ColState { col, width: col.default_width(), visible: col != Col::Size }).collect()
}

pub struct Row {
    pub msg: Arc<KafkaMessage>,
    time: SharedString,
    key: SharedString,
    value: SharedString,
    size: SharedString,
}

impl Row {
    fn new(msg: KafkaMessage) -> Self {
        Self {
            time: format_timestamp(msg.timestamp).into(),
            key: msg.key.as_deref().map(|k| truncate_single_line(k, 120)).unwrap_or_default().into(),
            value: msg.value.as_deref().map(|v| truncate_single_line(v, 400)).unwrap_or_default().into(),
            size: format_bytes(msg.value_size as u64).into(),
            msg: Arc::new(msg),
        }
    }

    fn cell(&self, col: Col) -> SharedString {
        match col {
            Col::Topic => SharedString::from(self.msg.topic.to_string()),
            Col::Partition => self.msg.partition.to_string().into(),
            Col::Offset => self.msg.offset.to_string().into(),
            Col::Timestamp => self.time.clone(),
            Col::Key => self.key.clone(),
            Col::Size => self.size.clone(),
            Col::Value => self.value.clone(),
        }
    }

    /// `filters` hold lowercase needles; values are compared without
    /// allocating (tables can hold 200 000 rows with large values).
    fn matches(&self, filters: &[(Col, String)]) -> bool {
        filters.iter().all(|(col, needle)| match col {
            Col::Topic => contains_ignore_case(&self.msg.topic, needle),
            Col::Partition => contains_ignore_case(&self.msg.partition.to_string(), needle),
            Col::Offset => contains_ignore_case(&self.msg.offset.to_string(), needle),
            Col::Timestamp => contains_ignore_case(&self.time, needle),
            Col::Key => contains_ignore_case(self.msg.key.as_deref().unwrap_or(""), needle),
            Col::Size => contains_ignore_case(&self.size, needle),
            Col::Value => contains_ignore_case(self.msg.value.as_deref().unwrap_or(""), needle),
        })
    }
}

/// Case insensitive `contains` for a lowercase `needle`; no allocation when the
/// needle is ASCII (the usual case).
fn contains_ignore_case(haystack: &str, needle: &str) -> bool {
    if needle.is_empty() {
        return true;
    }
    if !needle.is_ascii() {
        return haystack.to_lowercase().contains(needle);
    }
    let (hay, pattern) = (haystack.as_bytes(), needle.as_bytes());
    if pattern.len() > hay.len() {
        return false;
    }
    let (first, first_upper) = (pattern[0], pattern[0].to_ascii_uppercase());
    (0..=hay.len() - pattern.len()).any(|start| {
        let byte = hay[start];
        (byte == first || byte == first_upper) && hay[start..start + pattern.len()].eq_ignore_ascii_case(pattern)
    })
}

/// Kind of the selected value, computed once on selection.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DetailKind {
    Json,
    Text,
    Empty,
}

pub struct MessageView {
    shell: WeakEntity<Shell>,
    mode: ViewMode,
    rows: VecDeque<Rc<Row>>,
    filtered: Option<Vec<usize>>,
    truncated: bool,
    columns: Vec<ColState>,
    filter_inputs: HashMap<Col, Entity<InputState>>,
    filters: Vec<(Col, String)>,
    count_input: Entity<InputState>,
    pub loading: bool,
    live: Option<TailHandle>,
    live_generation: u64,
    live_error: Option<String>,
    received: u64,
    selected: Option<Rc<Row>>,
    filter_task: Option<Task<()>>,
    detail_kind: DetailKind,
    detail_editor: Entity<EditorState>,
    scroll: UniformListScrollHandle,
    resizing: Option<(usize, f32, f32)>,
    columns_menu: bool,
    max_rows: usize,
    _subscriptions: Vec<Subscription>,
}

impl MessageView {
    pub fn new(shell: WeakEntity<Shell>, mode: ViewMode, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let state = AppState::global(cx);
        let prefs = state.read(cx).prefs.clone();
        let storage_key = Self::layout_key(&mode);
        let mut columns: Vec<ColState> =
            state.read(cx).storage.get(&storage_key).unwrap_or_else(|| default_columns(&mode));
        // Columns added in newer versions.
        for default in default_columns(&mode) {
            if !columns.iter().any(|c| c.col == default.col) {
                columns.push(default);
            }
        }
        let default_count = match mode {
            ViewMode::Topic(_) => prefs.topic_count,
            _ => prefs.all_count,
        };
        let count_input = cx.new(|cx| InputState::new(window, cx).default_value(default_count.to_string()));
        let detail_editor =
            cx.new(|cx| EditorState::new(window, cx).language("json").line_number(true).soft_wrap(true));
        let mut subscriptions = Vec::new();
        let mut filter_inputs = HashMap::new();
        for col in columns.iter().map(|c| c.col) {
            let input = cx.new(|cx| InputState::new(window, cx).placeholder("Filtrer…"));
            subscriptions.push(cx.subscribe(&input, move |this: &mut Self, _, event: &InputEvent, cx| {
                if matches!(event, InputEvent::Change) {
                    // Filter once typing pauses: each pass scans every row.
                    this.filter_task = Some(cx.spawn(async move |this, cx| {
                        cx.background_executor().timer(Duration::from_millis(150)).await;
                        let _ = this.update(cx, |this, cx| this.update_filters(cx));
                    }));
                }
            }));
            filter_inputs.insert(col, input);
        }
        subscriptions.push(cx.subscribe_in(
            &count_input,
            window,
            |this: &mut Self, _, event: &InputEvent, window, cx| {
                if matches!(event, InputEvent::PressEnter { .. }) {
                    this.load(window, cx);
                }
            },
        ));
        subscriptions.push(cx.observe(&state, |this: &mut Self, state, cx| {
            if this.live.is_some() && !state.read(cx).is_connected() {
                this.stop_live(cx);
            }
            let max_rows = state.read(cx).prefs.max_rows;
            if max_rows != this.max_rows {
                this.max_rows = max_rows;
                this.trim();
                this.refilter();
                cx.notify();
            }
        }));
        cx.on_release(|this: &mut Self, cx| {
            if this.live.take().is_some() {
                AppState::global(cx).update(cx, |state, cx| {
                    state.live_tails = state.live_tails.saturating_sub(1);
                    cx.notify();
                });
            }
        })
        .detach();
        Self {
            shell,
            mode,
            rows: VecDeque::new(),
            filtered: None,
            truncated: false,
            columns,
            filter_inputs,
            filters: Vec::new(),
            count_input,
            loading: false,
            live: None,
            live_generation: 0,
            live_error: None,
            received: 0,
            selected: None,
            detail_kind: DetailKind::Empty,
            filter_task: None,
            detail_editor,
            scroll: UniformListScrollHandle::new(),
            resizing: None,
            columns_menu: false,
            max_rows: prefs.max_rows.max(100),
            _subscriptions: subscriptions,
        }
    }

    fn layout_key(mode: &ViewMode) -> String {
        match mode {
            ViewMode::Topic(_) => "columns:topic".into(),
            ViewMode::All => "columns:all".into(),
            ViewMode::Static => "columns:search".into(),
        }
    }

    fn save_layout(&self, cx: &App) {
        AppState::global(cx).read(cx).storage.set(&Self::layout_key(&self.mode), &self.columns);
    }

    // ------------------------------------------------------------- data

    fn trim(&mut self) {
        while self.rows.len() > self.max_rows {
            self.rows.pop_back();
            self.truncated = true;
        }
    }

    fn update_filters(&mut self, cx: &mut Context<Self>) {
        self.filters = self
            .columns
            .iter()
            .filter(|c| c.visible)
            .filter_map(|c| {
                let value = self.filter_inputs.get(&c.col)?.read(cx).value().trim().to_lowercase();
                (!value.is_empty()).then_some((c.col, value))
            })
            .collect();
        self.refilter();
        cx.notify();
    }

    fn refilter(&mut self) {
        if self.filters.is_empty() {
            self.filtered = None;
            return;
        }
        self.filtered = Some(
            self.rows
                .iter()
                .enumerate()
                .filter(|(_, row)| row.matches(&self.filters))
                .map(|(index, _)| index)
                .collect(),
        );
    }

    fn clear_filters(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        for input in self.filter_inputs.values() {
            input.update(cx, |input, cx| input.set_value("", window, cx));
        }
        self.filters.clear();
        self.refilter();
        cx.notify();
    }

    /// Prepends messages given oldest first (newest ends up on top).
    fn prepend(&mut self, messages: Vec<KafkaMessage>) {
        let added = messages.len();
        for message in messages {
            self.rows.push_front(Rc::new(Row::new(message)));
        }
        self.trim();
        if let Some(filtered) = self.filtered.take() {
            let len = self.rows.len();
            let mut next: Vec<usize> = (0..added.min(len)).filter(|&i| self.rows[i].matches(&self.filters)).collect();
            next.extend(filtered.into_iter().map(|i| i + added).filter(|&i| i < len));
            self.filtered = Some(next);
        }
    }

    /// Replaces (or appends, for paginated search) the rows. Messages newest first.
    pub fn set_rows(&mut self, messages: Vec<KafkaMessage>, append: bool, cx: &mut Context<Self>) {
        if !append {
            self.rows.clear();
            self.truncated = false;
            self.selected = None;
        }
        for message in messages {
            self.rows.push_back(Rc::new(Row::new(message)));
        }
        self.refilter();
        cx.notify();
    }

    pub fn clear(&mut self, cx: &mut Context<Self>) {
        self.rows.clear();
        self.filtered = None;
        self.refilter();
        self.truncated = false;
        self.selected = None;
        self.received = 0;
        cx.notify();
    }

    fn visible_count(&self) -> usize {
        self.filtered.as_ref().map(|f| f.len()).unwrap_or(self.rows.len())
    }

    fn row_at(&self, index: usize) -> Option<Rc<Row>> {
        let real = match &self.filtered {
            Some(filtered) => *filtered.get(index)?,
            None => index,
        };
        self.rows.get(real).cloned()
    }

    fn topics(&self, cx: &App) -> Vec<String> {
        match &self.mode {
            ViewMode::Topic(topic) => vec![topic.clone()],
            ViewMode::All => AppState::global(cx).read(cx).topic_names(),
            ViewMode::Static => Vec::new(),
        }
    }

    pub fn load(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        if self.mode == ViewMode::Static || self.loading {
            return;
        }
        let Some(client) = AppState::global(cx).read(cx).client() else {
            self.toast("Non connecté à un broker.", Tone::Warning, cx);
            return;
        };
        // Per partition; the table keeps `max_rows` at most, reading more is wasted.
        let count = self
            .count_input
            .read(cx)
            .value()
            .trim()
            .parse::<usize>()
            .unwrap_or(50)
            .clamp(1, 100_000)
            .min(self.max_rows.max(1));
        let topics = self.topics(cx);
        let all = self.mode == ViewMode::All;
        self.loading = true;
        cx.notify();
        spawn_blocking(
            cx,
            move || {
                let topics = if all && topics.is_empty() { client.topic_names()? } else { topics };
                client.latest_messages(&topics, count)
            },
            |this, result, cx| {
                this.loading = false;
                match result {
                    Ok((messages, unknown)) => {
                        this.rows.clear();
                        this.truncated = false;
                        this.selected = None;
                        this.prepend(messages);
                        this.refilter();
                        if !unknown.is_empty() && matches!(this.mode, ViewMode::Topic(_)) {
                            this.toast(format!("Topic inconnu : {}", unknown.join(", ")), Tone::Error, cx);
                        }
                    }
                    Err(error) => this.toast(error.to_string(), Tone::Error, cx),
                }
                cx.notify();
            },
        );
    }

    pub fn start_live(&mut self, cx: &mut Context<Self>) {
        if self.live.is_some() {
            return;
        }
        let target = match &self.mode {
            ViewMode::Topic(topic) => TailTarget::Topics(vec![topic.clone()]),
            ViewMode::All => TailTarget::AllTopics,
            ViewMode::Static => return,
        };
        let state = AppState::global(cx);
        let Some(client) = state.read(cx).client() else {
            return;
        };
        // Few batches in flight: the tail waits (back-pressure) rather than
        // piling up megabytes while the UI is busy.
        let (sender, receiver) = async_channel::bounded::<TailEvent>(64);
        self.live = Some(client.tail(target, sender));
        self.live_error = None;
        self.live_generation += 1;
        let generation = self.live_generation;
        state.update(cx, |state, cx| {
            state.live_tails += 1;
            cx.notify();
        });
        cx.spawn(async move |this, cx| {
            loop {
                let Ok(first) = receiver.recv().await else {
                    break;
                };
                let mut events = vec![first];
                while let Ok(event) = receiver.try_recv() {
                    events.push(event);
                }
                let alive = this
                    .update(cx, |this, cx| {
                        if this.live_generation == generation && this.live.is_some() {
                            this.on_tail_events(events, cx);
                        }
                    })
                    .is_ok();
                if !alive {
                    break;
                }
                cx.background_executor().timer(Duration::from_millis(120)).await;
            }
        })
        .detach();
        cx.notify();
    }

    pub fn stop_live(&mut self, cx: &mut Context<Self>) {
        if self.live.take().is_some() {
            AppState::global(cx).update(cx, |state, cx| {
                state.live_tails = state.live_tails.saturating_sub(1);
                cx.notify();
            });
        }
        cx.notify();
    }

    fn on_tail_events(&mut self, events: Vec<TailEvent>, cx: &mut Context<Self>) {
        let mut batch = Vec::new();
        for event in events {
            match event {
                TailEvent::Messages(messages) => batch.extend(messages),
                TailEvent::Error(error) => {
                    if self.live_error.is_none() {
                        self.toast(format!("Live : {error}"), Tone::Error, cx);
                    }
                    self.live_error = Some(error);
                }
                TailEvent::Connected => self.live_error = None,
            }
        }
        if !batch.is_empty() {
            self.received += batch.len() as u64;
            batch.sort_by(|a, b| a.timestamp.cmp(&b.timestamp).then(a.offset.cmp(&b.offset)));
            self.prepend(batch);
        }
        cx.notify();
    }

    fn toast(&self, text: impl Into<SharedString>, tone: Tone, cx: &mut App) {
        let text = text.into();
        AppState::global(cx).update(cx, |state, cx| state.toast(text, tone, cx));
    }

    fn select(&mut self, row: Rc<Row>, window: &mut Window, cx: &mut Context<Self>) {
        /// Text shown in the editor (the full value stays copyable).
        const MAX_DETAIL_TEXT: usize = 256 * 1024;
        let value = row.msg.value.as_deref().unwrap_or_default();
        let pretty = if value.len() <= 2 * 1024 * 1024 { pretty_json(value) } else { None };
        self.detail_kind = if value.trim().is_empty() {
            DetailKind::Empty
        } else if pretty.is_some() || kafkaui_core::format::validate_json(value).is_ok() {
            DetailKind::Json
        } else {
            DetailKind::Text
        };
        let mut text = pretty.unwrap_or_else(|| value.to_string());
        if text.len() > MAX_DETAIL_TEXT {
            let mut cut = MAX_DETAIL_TEXT;
            while !text.is_char_boundary(cut) {
                cut -= 1;
            }
            text.truncate(cut);
            text.push_str(&format!(
                "\n\n… affichage tronqué ({} au total) : « Copier la valeur » copie le message complet.",
                format_bytes(value.len() as u64)
            ));
        }
        self.detail_editor.update(cx, |editor, cx| editor.set_value(text, window, cx));
        self.selected = Some(row);
        cx.notify();
    }

    fn export(&mut self, cx: &mut Context<Self>) {
        let messages: Vec<serde_json::Value> = (0..self.visible_count())
            .filter_map(|i| self.row_at(i))
            .map(|row| {
                let m = &row.msg;
                serde_json::json!({
                    "topic": &*m.topic,
                    "partition": m.partition,
                    "offset": m.offset,
                    "timestamp": kafkaui_core::format::format_iso(m.timestamp),
                    "key": m.key,
                    "headers": m.headers.iter().map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone()))).collect::<serde_json::Map<_, _>>(),
                    "value": m.value,
                })
            })
            .collect();
        if messages.is_empty() {
            self.toast("Aucun message à exporter.", Tone::Info, cx);
            return;
        }
        let directory = std::env::var_os("USERPROFILE")
            .map(|p| std::path::PathBuf::from(p).join("Downloads"))
            .unwrap_or_else(std::env::temp_dir);
        let name = match &self.mode {
            ViewMode::Topic(topic) => format!("{topic}-messages.json"),
            _ => "kafka-messages.json".to_string(),
        };
        let receiver = cx.prompt_for_new_path(&directory, Some(&name));
        cx.spawn(async move |this, cx| {
            let Ok(Ok(Some(path))) = receiver.await else {
                return;
            };
            let result = serde_json::to_string_pretty(&messages)
                .map_err(|e| e.to_string())
                .and_then(|json| std::fs::write(&path, json).map_err(|e| e.to_string()));
            let _ = this.update(cx, |this, cx| match result {
                Ok(()) => this.toast(
                    format!("{} message(s) exporté(s) vers {}", messages.len(), path.display()),
                    Tone::Success,
                    cx,
                ),
                Err(error) => this.toast(format!("Export impossible : {error}"), Tone::Error, cx),
            });
        })
        .detach();
    }

    // ---------------------------------------------------------- rendering

    fn render_toolbar(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let live = self.live.is_some();
        let has_filters = !self.filters.is_empty();
        let shown = self.visible_count();
        let status: SharedString = if self.loading {
            "Chargement…".into()
        } else if self.rows.is_empty() {
            "Aucun message".into()
        } else if has_filters {
            format!("{} / {} messages", format_count(shown as i64), format_count(self.rows.len() as i64)).into()
        } else {
            format!("{} messages", format_count(self.rows.len() as i64)).into()
        };
        let controls = self.mode != ViewMode::Static;
        div()
            .flex()
            .items_center()
            .flex_wrap()
            .gap(px(8.))
            .when(controls, |el| {
                el.child(
                    div()
                        .flex()
                        .items_center()
                        .gap(px(8.))
                        .h(px(40.))
                        .pl(px(12.))
                        .pr(px(4.))
                        .rounded_full()
                        .bg(m.surface_container_high)
                        .child(
                            div().label_large().text_color(m.on_surface_variant).child(if self.mode == ViewMode::All {
                                "Derniers par topic"
                            } else {
                                "Derniers"
                            }),
                        )
                        .child(
                            div()
                                .w(px(72.))
                                .px(px(8.))
                                .flex()
                                .items_center()
                                .rounded_full()
                                .bg(m.surface)
                                .child(Input::new(&self.count_input).appearance(false)),
                        )
                        .child(
                            Btn::tonal("load", "Charger")
                                .dense()
                                .icon(IconName::Download)
                                .loading(self.loading)
                                .on_click(cx.listener(|this, _, window, cx| this.load(window, cx))),
                        ),
                )
                .child(if live {
                    Btn::filled("live", "Live")
                        .dense()
                        .icon(IconName::Pause)
                        .tooltip("Arrêter le suivi en direct")
                        .on_click(cx.listener(|this, _, _, cx| this.stop_live(cx)))
                        .into_any_element()
                } else {
                    Btn::outlined("live", "Live")
                        .dense()
                        .icon(IconName::Radio)
                        .tooltip("Suivre les nouveaux messages en direct")
                        .on_click(cx.listener(|this, _, _, cx| this.start_live(cx)))
                        .into_any_element()
                })
            })
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .pl(px(4.))
                    .when(live, |el| {
                        el.child(live_dot("live-dot", if self.live_error.is_some() { m.warning } else { m.error }))
                    })
                    .child(div().body_medium().text_color(m.on_surface_variant).child(status))
                    .when(live && self.received > 0, |el| {
                        el.child(pill(
                            format!("+{} reçus", format_count(self.received as i64)),
                            m.tertiary_container,
                            m.on_tertiary_container,
                        ))
                    })
                    .when(self.truncated, |el| {
                        el.child(pill(
                            format!("plus anciens masqués (max {})", format_count(self.max_rows as i64)),
                            m.surface_container_highest,
                            m.on_surface_variant,
                        ))
                    }),
            )
            .child(div().flex_1())
            .child(
                div()
                    .relative()
                    .child(
                        IconBtn::new("columns", IconName::Columns3)
                            .selected(self.columns_menu)
                            .tooltip("Colonnes")
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.columns_menu = !this.columns_menu;
                                cx.notify();
                            })),
                    )
                    .when(self.columns_menu, |el| el.child(self.render_columns_menu(m, cx))),
            )
            .child(
                IconBtn::new("clear-filters", IconName::FunnelX)
                    .disabled(!has_filters)
                    .tooltip("Effacer les filtres")
                    .on_click(cx.listener(|this, _, window, cx| this.clear_filters(window, cx))),
            )
            .child(
                IconBtn::new("export", IconName::Save)
                    .disabled(self.rows.is_empty())
                    .tooltip("Exporter en JSON")
                    .on_click(cx.listener(|this, _, _, cx| this.export(cx))),
            )
            .when(controls, |el| {
                el.child(
                    IconBtn::new("clear-rows", IconName::Eraser)
                        .disabled(self.rows.is_empty())
                        .tooltip("Vider la liste")
                        .on_click(cx.listener(|this, _, _, cx| this.clear(cx))),
                )
            })
    }

    fn render_columns_menu(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        deferred(
            anchored().snap_to_window_with_margin(px(8.)).child(
                div()
                    .occlude()
                    .mt(px(4.))
                    .w(px(240.))
                    .py(px(8.))
                    .rounded(px(12.))
                    .bg(m.surface_container)
                    .shadow_lg()
                    .on_mouse_down_out(cx.listener(|this, _, _, cx| {
                        this.columns_menu = false;
                        cx.notify();
                    }))
                    .child(
                        div()
                            .px(px(16.))
                            .py(px(4.))
                            .label_medium()
                            .text_color(m.on_surface_variant)
                            .child("Afficher / masquer les colonnes"),
                    )
                    .children(self.columns.iter().enumerate().map(|(index, column)| {
                        div().px(px(4.)).child(
                            Checkbox::new(("col-toggle", index), column.visible).label(column.col.title()).on_change(
                                cx.listener(move |this, value: &bool, _, cx| {
                                    this.columns[index].visible = *value;
                                    this.save_layout(cx);
                                    this.update_filters(cx);
                                }),
                            ),
                        )
                    }))
                    .child(
                        div()
                            .px(px(16.))
                            .pt(px(4.))
                            .body_small()
                            .text_color(m.on_surface_variant)
                            .child("Astuce : faites glisser le bord d'un en-tête pour redimensionner."),
                    ),
            ),
        )
        .with_priority(3)
    }

    fn render_table(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let visible: Vec<(usize, ColState)> =
            self.columns.iter().cloned().enumerate().filter(|(_, c)| c.visible).collect();
        let has_value = visible.iter().any(|(_, c)| c.col == Col::Value);
        let header = div()
            .flex()
            .flex_none()
            .h(px(40.))
            .bg(m.surface_container)
            .border_b_1()
            .border_color(m.outline_variant)
            .children(visible.iter().map(|(index, column)| {
                let index = *index;
                let flexible = column.col == Col::Value;
                div()
                    .relative()
                    .flex()
                    .items_center()
                    .h_full()
                    .px(px(12.))
                    .when(flexible, |el| el.flex_1().min_w(px(160.)))
                    .when(!flexible, |el| el.w(px(column.width)).flex_none())
                    .label_large()
                    .text_color(m.on_surface_variant)
                    .child(column.col.title())
                    .when(!flexible, |el| {
                        el.child(
                            div()
                                .id(("resize", index))
                                .absolute()
                                .right(px(-3.))
                                .top_0()
                                .bottom_0()
                                .w(px(6.))
                                .cursor_col_resize()
                                .hover(|s| s.bg(m.primary.opacity(0.4)))
                                .on_mouse_down(
                                    MouseButton::Left,
                                    cx.listener(move |this, event: &MouseDownEvent, _, cx| {
                                        let width = this.columns[index].width;
                                        this.resizing = Some((index, f32::from(event.position.x), width));
                                        cx.stop_propagation();
                                        cx.notify();
                                    }),
                                ),
                        )
                    })
            }))
            .when(!has_value, |el| el.child(div().flex_1()));

        let filters = div()
            .flex()
            .flex_none()
            .h(px(40.))
            .items_center()
            .bg(m.surface_container_low)
            .border_b_1()
            .border_color(m.outline_variant)
            .children(visible.iter().map(|(_, column)| {
                let flexible = column.col == Col::Value;
                let input = self.filter_inputs.get(&column.col).cloned();
                div()
                    .px(px(6.))
                    .when(flexible, |el| el.flex_1().min_w(px(160.)))
                    .when(!flexible, |el| el.w(px(column.width)).flex_none())
                    .when_some(input, |el, input| {
                        el.child(
                            div()
                                .h(px(28.))
                                .px(px(8.))
                                .flex()
                                .items_center()
                                .gap(px(4.))
                                .rounded(px(6.))
                                .bg(m.surface_container_highest)
                                .child(icon(IconName::Funnel, 12., m.on_surface_variant))
                                .child(
                                    div()
                                        .flex_1()
                                        .min_w_0()
                                        .text_size(px(12.))
                                        .child(Input::new(&input).appearance(false)),
                                ),
                        )
                    })
            }))
            .when(!has_value, |el| el.child(div().flex_1()));

        let count = self.visible_count();
        let selected = self.selected.clone();
        let entity = cx.entity();
        let rows = if count == 0 {
            let (title, body) = if self.loading {
                ("Chargement…", "Lecture des messages en cours.")
            } else if !self.filters.is_empty() {
                ("Aucun résultat", "Aucun message ne correspond aux filtres.")
            } else if self.live.is_some() {
                ("En attente de messages", "Les nouveaux messages apparaîtront ici en temps réel.")
            } else if self.mode == ViewMode::Static {
                ("Aucun message", "Lancez une recherche pour afficher des résultats.")
            } else {
                ("Aucun message", "Chargez les derniers messages ou passez en mode live.")
            };
            empty_state(m, IconName::Inbox, title, body, None).into_any_element()
        } else {
            let m = *m;
            uniform_list("message-rows", count, move |range, _window, cx| {
                let view = entity.read(cx);
                let visible = visible.clone();
                range
                    .filter_map(|index| view.row_at(index).map(|row| (index, row)))
                    .map(|(index, row)| {
                        let is_selected = selected.as_ref().map(|s| Rc::ptr_eq(s, &row)).unwrap_or(false);
                        let base = if is_selected {
                            m.secondary_container
                        } else if index % 2 == 1 {
                            m.surface_container_lowest.blend(m.surface_container_low.opacity(0.6))
                        } else {
                            m.surface
                        };
                        let fg = if is_selected { m.on_secondary_container } else { m.on_surface };
                        let entity = entity.clone();
                        let click_row = row.clone();
                        div()
                            .id(("row", index))
                            .w_full()
                            .flex()
                            .items_center()
                            .h(px(ROW_HEIGHT))
                            .bg(base)
                            .border_b_1()
                            .border_color(m.outline_variant.opacity(0.35))
                            .text_color(fg)
                            .text_size(px(13.))
                            .cursor_pointer()
                            .hover(move |s| s.bg(state_layer(base, m.on_surface, 0.06)))
                            .children(visible.iter().map(|(_, column)| {
                                let flexible = column.col == Col::Value;
                                let text = row.cell(column.col);
                                let empty = text.is_empty();
                                div()
                                    .px(px(12.))
                                    .when(flexible, |el| el.flex_1().min_w(px(160.)))
                                    .when(!flexible, |el| el.w(px(column.width)).flex_none())
                                    .truncate()
                                    .when(column.col.mono(), |el| el.font_family(MONO).text_size(px(12.5)))
                                    .when(column.col == Col::Topic, |el| {
                                        el.text_color(if is_selected { fg } else { m.primary })
                                    })
                                    .when(empty, |el| el.text_color(m.on_surface_variant.opacity(0.6)))
                                    .child(if empty { SharedString::from("—") } else { text })
                            }))
                            .on_click(move |_, window, cx| {
                                let row = click_row.clone();
                                entity.update(cx, |this, cx| this.select(row, window, cx));
                            })
                    })
                    .collect::<Vec<_>>()
            })
            .track_scroll(&self.scroll)
            .flex_1()
            .into_any_element()
        };

        div()
            .flex()
            .flex_col()
            .size_full()
            .rounded(px(16.))
            .border_1()
            .border_color(m.outline_variant)
            .overflow_hidden()
            .bg(m.surface)
            .child(header)
            .child(filters)
            .child(rows)
            .on_mouse_move(cx.listener(|this, event: &MouseMoveEvent, _, cx| {
                if let Some((index, start_x, start_width)) = this.resizing {
                    let width = (start_width + f32::from(event.position.x) - start_x).clamp(60., 800.);
                    this.columns[index].width = width;
                    cx.notify();
                }
            }))
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    if this.resizing.take().is_some() {
                        this.save_layout(cx);
                    }
                }),
            )
            .on_mouse_up_out(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    if this.resizing.take().is_some() {
                        this.save_layout(cx);
                    }
                }),
            )
    }

    fn render_detail(&self, row: &Rc<Row>, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        // Values can be megabytes: nothing here copies or parses them (the
        // kind is computed once on selection, copies happen on click).
        let msg = &row.msg;
        let kind = self.detail_kind;
        let meta = |label: &'static str, value: SharedString| {
            div()
                .flex()
                .flex_col()
                .min_w(px(110.))
                .child(div().label_small().text_color(m.on_surface_variant).child(label))
                .child(div().body_medium().text_color(m.on_surface).truncate().child(value))
        };
        let copy_value = row.clone();
        let copy_key = row.clone();
        let replay = row.clone();
        let shell = self.shell.clone();
        div()
            .flex()
            .flex_col()
            .size_full()
            .gap(px(12.))
            .p(px(16.))
            .bg(m.surface_container_low)
            .rounded(px(16.))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .child(icon(IconName::Braces, 20., m.primary))
                    .child(div().title_medium().flex_1().child("Détail du message"))
                    .child(
                        IconBtn::new("detail-close", IconName::X)
                            .dense()
                            .tooltip("Fermer")
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.selected = None;
                                cx.notify();
                            })),
                    ),
            )
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .gap_x(px(20.))
                    .gap_y(px(8.))
                    .child(meta("Topic", SharedString::from(msg.topic.to_string())))
                    .child(meta("Partition", msg.partition.to_string().into()))
                    .child(meta("Offset", msg.offset.to_string().into()))
                    .child(meta("Taille", format_bytes(msg.value_size as u64).into()))
                    .child(meta("Horodatage", row.time.clone())),
            )
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(px(4.))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(8.))
                            .child(div().label_large().text_color(m.on_surface_variant).child("Clé"))
                            .child(div().flex_1())
                            .child(IconBtn::new("copy-key", IconName::Copy).dense().tooltip("Copier la clé").on_click(
                                move |_, _, cx| {
                                    let key = copy_key.msg.key.clone().unwrap_or_default();
                                    cx.write_to_clipboard(ClipboardItem::new_string(key));
                                },
                            )),
                    )
                    .child(
                        div()
                            .px(px(12.))
                            .py(px(8.))
                            .rounded(px(8.))
                            .bg(m.surface_container_highest)
                            .font_family(MONO)
                            .text_size(px(12.5))
                            .text_color(if msg.key.is_some() { m.on_surface } else { m.on_surface_variant })
                            .child(msg.key.clone().unwrap_or_else(|| "(aucune clé)".into())),
                    ),
            )
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(px(4.))
                    .child(div().label_large().text_color(m.on_surface_variant).child(format!("En-têtes ({})", msg.headers.len())))
                    .when(msg.headers.is_empty(), |el| {
                        el.child(div().body_small().text_color(m.on_surface_variant).child("Aucun en-tête"))
                    })
                    .child(div().flex().flex_wrap().gap(px(6.)).children(msg.headers.iter().enumerate().map(|(i, (k, v))| {
                        div()
                            .id(("header", i))
                            .flex()
                            .items_center()
                            .gap(px(6.))
                            .px(px(8.))
                            .h(px(26.))
                            .rounded(px(6.))
                            .bg(m.tertiary_container)
                            .text_color(m.on_tertiary_container)
                            .text_size(px(12.))
                            .font_family(MONO)
                            .child(div().font_weight(FontWeight::BOLD).child(k.clone()))
                            .child(truncate_single_line(v, 80))
                    }))),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .child(div().label_large().text_color(m.on_surface_variant).child("Valeur"))
                    .child(match kind {
                        DetailKind::Json => pill("JSON valide", m.success_container, m.on_success_container),
                        DetailKind::Empty => pill("vide", m.surface_container_highest, m.on_surface_variant),
                        DetailKind::Text => pill("texte brut", m.warning_container, m.on_warning_container),
                    })
                    .child(div().flex_1())
                    .child(
                        IconBtn::new("copy-value", IconName::Copy)
                            .dense()
                            .tooltip("Copier la valeur")
                            .on_click(move |_, _, cx| {
                                let value = copy_value.msg.value.clone().unwrap_or_default();
                                cx.write_to_clipboard(ClipboardItem::new_string(value))
                            }),
                    ),
            )
            .child(
                div()
                    .flex_1()
                    .min_h(px(120.))
                    .rounded(px(12.))
                    .overflow_hidden()
                    .border_1()
                    .border_color(m.outline_variant)
                    .child(Editor::new(&self.detail_editor).readonly(true).h_full()),
            )
            .child(
                div()
                    .flex()
                    .gap(px(8.))
                    .child(
                        Btn::tonal("replay", "Renvoyer…")
                            .dense()
                            .icon(IconName::Send)
                            .tooltip("Ouvrir ce message dans le Producer")
                            .on_click(move |_, window, cx| {
                                let message = replay.msg.clone();
                                let _ = shell.update(cx, |shell, cx| {
                                    shell.produce(
                                        Some(message.topic.to_string()),
                                        message.key.clone(),
                                        message.value.clone(),
                                        window,
                                        cx,
                                    )
                                });
                            }),
                    )
                    .child(
                        Btn::text("copy-json", "Copier en JSON")
                            .dense()
                            .icon(IconName::Clipboard)
                            .on_click({
                                let row = row.clone();
                                move |_, _, cx| {
                                    let msg = &row.msg;
                                    let json = serde_json::json!({
                                        "topic": &*msg.topic,
                                        "partition": msg.partition,
                                        "offset": msg.offset,
                                        "timestamp": kafkaui_core::format::format_iso(msg.timestamp),
                                        "key": msg.key,
                                        "headers": msg.headers.iter().map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone()))).collect::<serde_json::Map<_, _>>(),
                                        "value": msg.value,
                                    });
                                    cx.write_to_clipboard(ClipboardItem::new_string(
                                        serde_json::to_string_pretty(&json).unwrap_or_default(),
                                    ));
                                }
                            }),
                    ),
            )
    }
}

impl Render for MessageView {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let selected = self.selected.clone();
        let table = self.render_table(&m, cx).into_any_element();
        let toolbar = self.render_toolbar(&m, cx).into_any_element();
        div()
            .flex()
            .flex_col()
            .size_full()
            .gap(px(12.))
            .child(toolbar)
            .when(self.loading, |el| el.child(linear_progress("msg-loading", None, &m)))
            .when_some(self.live_error.clone(), |el, error| {
                el.child(banner(&m, Tone::Warning, format!("Live interrompu, nouvelle tentative en cours… ({error})")))
            })
            .child(
                div().flex_1().min_h_0().child(match selected {
                    Some(row) => h_resizable("messages-split")
                        .child(resizable_panel().child(div().size_full().pr(px(6.)).child(table)))
                        .child(
                            resizable_panel()
                                .size(px(460.))
                                .child(div().size_full().pl(px(6.)).child(self.render_detail(&row, &m, cx))),
                        )
                        .into_any_element(),
                    None => table,
                }),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::contains_ignore_case;

    #[test]
    fn contains_ignores_case_without_allocating() {
        assert!(contains_ignore_case("Order CREATED", "created"));
        assert!(contains_ignore_case("{\"status\":\"Paid\"}", "paid"));
        assert!(contains_ignore_case("abc", ""));
        assert!(!contains_ignore_case("ab", "abc"));
        assert!(!contains_ignore_case("payment", "paid"));
        // Non ASCII needles fall back to a lowercase copy.
        assert!(contains_ignore_case("Événement Créé", "créé"));
        // Multi-byte haystacks with ASCII needles.
        assert!(contains_ignore_case("données — Total", "total"));
    }
}
