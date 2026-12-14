use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use gpui_kit::assets::IconName;
use gpui_kit::component::RopeExt as _;
use gpui_kit::component::input::{CompletionProvider, Editor, EditorState, InputEvent, InputState, Rope};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::OutgoingMessage;
use kafkaui_core::format::{json_value_context, pretty_json, truncate_single_line, validate_json};
use kafkaui_core::proto::{self, EnumFieldHint, JsonKeyStyle, ProtoCatalog};
use kafkaui_core::storage::ProducedMessage;
use lsp_types::{
    CompletionContext, CompletionItem, CompletionItemKind, CompletionResponse, CompletionTextEdit, TextEdit,
};
use serde::{Deserialize, Serialize};

use super::{header, not_connected};
use crate::shell::{PageKind, Shell};
use crate::state::{AppState, spawn_blocking};
use crate::theme::{M3, M3Ext, state_layer};
use crate::ui::combo::{Combo, ComboEvent, ComboItem};
use crate::ui::m3::{Btn, IconBtn, Segmented, Tone, TypeScale, banner, card, icon, linear_progress, pill, switch_row};
use crate::ui::text_field::{TextField, input_state};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
struct ProducerState {
    topic: String,
    key: String,
    json: String,
    partition: String,
    headers: Vec<(String, String)>,
    repeat: bool,
    delay_ms: u64,
    schema: String,
    validate: bool,
}

/// Enum value completion inside the JSON editor (driven by the .proto schema).
struct EnumCompletion {
    hints: Rc<RefCell<Vec<EnumFieldHint>>>,
}

impl CompletionProvider for EnumCompletion {
    fn completions(
        &self,
        text: &Rope,
        offset: usize,
        trigger: CompletionContext,
        _window: &mut Window,
        _cx: &mut App,
    ) -> Task<anyhow::Result<CompletionResponse>> {
        let empty = || Task::ready(Ok(CompletionResponse::Array(Vec::new())));
        let source = text.to_string();
        log::debug!("enum completion requested at {offset} ({} hint(s))", self.hints.borrow().len());
        let Some(context) = json_value_context(&source, offset) else {
            return empty();
        };
        let hints = self.hints.borrow();
        let Some(hint) = hints.iter().find(|h| h.path_string().eq_ignore_ascii_case(&context.path)) else {
            log::debug!("no enum for path '{}'", context.path);
            return empty();
        };
        let typed_end = offset.clamp(context.content_start, context.content_end);
        // Ctrl+Space lists every value; typing filters by prefix.
        let invoked = trigger.trigger_kind == lsp_types::CompletionTriggerKind::INVOKED;
        let typed = if invoked { String::new() } else { source[context.content_start..typed_end].to_lowercase() };
        let start = text.offset_to_position(context.content_start);
        let end = text.offset_to_position(context.content_end);
        let items = hint
            .values
            .iter()
            .filter(|value| typed.is_empty() || value.to_lowercase().starts_with(&typed))
            .take(200)
            .map(|value| CompletionItem {
                label: value.clone(),
                kind: Some(CompletionItemKind::ENUM_MEMBER),
                detail: Some(hint.short_enum_name().to_string()),
                text_edit: Some(CompletionTextEdit::Edit(TextEdit {
                    range: lsp_types::Range { start, end },
                    new_text: value.clone(),
                })),
                ..Default::default()
            })
            .collect();
        Task::ready(Ok(CompletionResponse::Array(items)))
    }

    fn is_completion_trigger(&self, _offset: usize, new_text: &str, _cx: &mut App) -> bool {
        !self.hints.borrow().is_empty() && new_text.chars().any(|c| c.is_alphanumeric() || c == '"' || c == '_')
    }
}

pub struct ProducerPage {
    shell: WeakEntity<Shell>,
    topic: Entity<Combo>,
    key: Entity<InputState>,
    partition: Entity<InputState>,
    headers: Vec<(Entity<InputState>, Entity<InputState>)>,
    editor: Entity<EditorState>,
    json_status: Result<(), String>,
    validate: bool,
    repeat: bool,
    delay: Entity<InputState>,
    looping: bool,
    loop_generation: u64,
    sending: bool,
    sent: u64,
    last_result: Option<String>,
    // .proto schemas
    proto_path: Entity<InputState>,
    catalog: Option<Arc<ProtoCatalog>>,
    schema: Entity<Combo>,
    key_style: JsonKeyStyle,
    schema_busy: bool,
    schema_error: Option<String>,
    hints: Rc<RefCell<Vec<EnumFieldHint>>>,
    pending_template: Option<String>,
    history: Vec<ProducedMessage>,
    save_generation: u64,
    restoring: bool,
    _subscriptions: Vec<Subscription>,
}

impl ProducerPage {
    pub fn new(shell: WeakEntity<Shell>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let app = AppState::global(cx);
        let storage = app.read(cx).storage.clone();
        let saved: ProducerState =
            storage.get("producer").unwrap_or(ProducerState { delay_ms: 1000, validate: true, ..Default::default() });
        let key_style: JsonKeyStyle = storage.get("json_key_style").unwrap_or_default();
        let proto_folder: String = storage.get("proto_path").unwrap_or_default();
        let bg = cx.m3().surface_container_low;

        let topic = cx.new(|cx| {
            Combo::new("Topic", "nom-du-topic", saved.topic.clone(), window, cx)
                .leading(IconName::Hash)
                .offer_custom(true)
                .label_bg(cx.m3().surface)
        });
        let schema = cx.new(|cx| {
            Combo::new("Message à précharger", "Rechercher un message…", saved.schema.clone(), window, cx)
                .leading(IconName::Braces)
                .label_bg(bg)
        });
        let hints = Rc::new(RefCell::new(Vec::new()));
        let editor = cx.new(|cx| {
            let mut state = EditorState::new(window, cx)
                .language("json")
                .line_number(true)
                .soft_wrap(false)
                .placeholder("Collez ou écrivez votre message JSON ici")
                .default_value(saved.json.clone());
            state.lsp_mut().completion_provider = Some(Rc::new(EnumCompletion { hints: hints.clone() }));
            state
        });
        let key = input_state("(facultative)", saved.key.clone(), window, cx);
        let partition = input_state("auto", saved.partition.clone(), window, cx);
        let delay = input_state("1000", saved.delay_ms.max(100).to_string(), window, cx);
        let proto_path = input_state(r"C:\chemin\vers\les\proto", proto_folder.clone(), window, cx);
        let headers = saved
            .headers
            .iter()
            .map(|(k, v)| (input_state("nom", k.clone(), window, cx), input_state("valeur", v.clone(), window, cx)))
            .collect();

        let mut subscriptions = vec![
            cx.subscribe(&editor, |this: &mut Self, _, event: &InputEvent, cx| {
                if matches!(event, InputEvent::Change) {
                    this.revalidate(cx);
                    this.schedule_save(cx);
                }
            }),
            cx.subscribe(&topic, |this: &mut Self, _, _: &ComboEvent, cx| this.schedule_save(cx)),
            cx.subscribe_in(&schema, window, |this: &mut Self, _, event: &ComboEvent, window, cx| {
                if let ComboEvent::Selected(name) = event {
                    this.apply_schema(name.to_string(), window, cx);
                }
            }),
            cx.observe(&app, |this: &mut Self, app, cx| {
                let items = app.read(cx).topic_names().into_iter().map(ComboItem::new).collect();
                this.topic.update(cx, |combo, cx| combo.set_items(items, cx));
                cx.notify();
            }),
        ];
        for input in [&key, &partition, &delay] {
            subscriptions.push(cx.subscribe(input, |this: &mut Self, _, event: &InputEvent, cx| {
                if matches!(event, InputEvent::Change) {
                    this.schedule_save(cx);
                }
            }));
        }
        let items = app.read(cx).topic_names().into_iter().map(ComboItem::new).collect();
        topic.update(cx, |combo, cx| combo.set_items(items, cx));

        let mut page = Self {
            shell,
            topic,
            key,
            partition,
            headers,
            editor,
            json_status: Ok(()),
            validate: saved.validate,
            repeat: saved.repeat,
            delay,
            looping: false,
            loop_generation: 0,
            sending: false,
            sent: 0,
            last_result: None,
            proto_path,
            catalog: None,
            schema,
            key_style,
            schema_busy: false,
            schema_error: None,
            hints,
            pending_template: None,
            history: storage.history(),
            save_generation: 0,
            restoring: true,
            _subscriptions: subscriptions,
        };
        page.revalidate(cx);
        if !proto_folder.trim().is_empty() {
            page.load_schemas(
                false,
                Some(saved.schema.clone()).filter(|s| !s.is_empty() && saved.json.trim().is_empty()),
                cx,
            );
        }
        page.restoring = false;
        page
    }

    fn json(&self, cx: &App) -> String {
        self.editor.read(cx).value().to_string()
    }

    fn revalidate(&mut self, cx: &mut Context<Self>) {
        let json = self.json(cx);
        self.json_status = if json.trim().is_empty() { Err(String::new()) } else { validate_json(&json) };
        cx.notify();
    }

    fn schedule_save(&mut self, cx: &mut Context<Self>) {
        if self.restoring {
            return;
        }
        self.save_generation += 1;
        let generation = self.save_generation;
        cx.spawn(async move |this, cx| {
            cx.background_executor().timer(Duration::from_millis(500)).await;
            let _ = this.update(cx, |this, cx| {
                if this.save_generation == generation {
                    this.save_now(cx);
                }
            });
        })
        .detach();
    }

    fn save_now(&self, cx: &App) {
        let state = ProducerState {
            topic: self.topic.read(cx).value(cx).to_string(),
            key: self.key.read(cx).value().to_string(),
            json: self.json(cx),
            partition: self.partition.read(cx).value().to_string(),
            headers: self
                .headers
                .iter()
                .map(|(k, v)| (k.read(cx).value().to_string(), v.read(cx).value().to_string()))
                .collect(),
            repeat: self.repeat,
            delay_ms: self.delay_ms(cx),
            schema: self.schema.read(cx).value(cx).to_string(),
            validate: self.validate,
        };
        AppState::global(cx).read(cx).storage.set("producer", &state);
    }

    fn delay_ms(&self, cx: &App) -> u64 {
        self.delay.read(cx).value().trim().parse::<u64>().unwrap_or(1000).clamp(100, 600_000)
    }

    /// Fills the form (from "Renvoyer…" or a topic shortcut).
    pub fn prefill(
        &mut self,
        topic: Option<String>,
        key: Option<String>,
        value: Option<String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if let Some(topic) = topic {
            self.topic.update(cx, |combo, cx| combo.set_value(topic, window, cx));
        }
        if let Some(key) = key {
            self.key.update(cx, |input, cx| input.set_value(key, window, cx));
        }
        if let Some(value) = value {
            let text = pretty_json(&value).unwrap_or(value);
            self.editor.update(cx, |editor, cx| editor.set_value(text, window, cx));
        }
        self.revalidate(cx);
        self.schedule_save(cx);
    }

    fn build_message(&self, cx: &App) -> Result<OutgoingMessage, String> {
        let topic = self.topic.read(cx).value(cx).trim().to_string();
        if topic.is_empty() {
            return Err("Choisissez un topic.".into());
        }
        let value = self.json(cx);
        if value.trim().is_empty() {
            return Err("Le message est vide.".into());
        }
        if self.validate
            && let Err(error) = &self.json_status
        {
            return Err(format!("JSON invalide : {error}"));
        }
        let partition = self.partition.read(cx).value().trim().to_string();
        let partition = if partition.is_empty() || partition.eq_ignore_ascii_case("auto") {
            None
        } else {
            Some(partition.parse::<i32>().map_err(|_| "Partition invalide.".to_string())?)
        };
        let key = self.key.read(cx).value().to_string();
        Ok(OutgoingMessage {
            topic,
            key: (!key.is_empty()).then_some(key),
            value,
            headers: self
                .headers
                .iter()
                .map(|(k, v)| (k.read(cx).value().to_string(), v.read(cx).value().to_string()))
                .filter(|(k, _)| !k.trim().is_empty())
                .collect(),
            partition,
        })
    }

    fn record_success(&mut self, message: &OutgoingMessage, partition: i32, offset: i64, cx: &mut Context<Self>) {
        self.sent += 1;
        self.last_result = Some(format!("Envoyé sur {}[{partition}] @ {offset}", message.topic));
        let storage = AppState::global(cx).read(cx).storage.clone();
        storage.add_history(&message.topic, message.key.as_deref().unwrap_or(""), &message.value);
        self.history = storage.history();
    }

    fn send_once(&mut self, cx: &mut Context<Self>) {
        if self.sending {
            return;
        }
        let message = match self.build_message(cx) {
            Ok(message) => message,
            Err(error) => {
                AppState::global(cx).update(cx, |state, cx| state.toast(error, Tone::Warning, cx));
                return;
            }
        };
        let Some(client) = AppState::global(cx).read(cx).client() else {
            return;
        };
        self.sending = true;
        cx.notify();
        let outgoing = message.clone();
        spawn_blocking(
            cx,
            move || client.produce(&outgoing),
            move |this, result, cx| {
                this.sending = false;
                match result {
                    Ok(result) => {
                        this.record_success(&message, result.partition, result.offset, cx);
                        let text = format!(
                            "Message envoyé sur {} (partition {}, offset {})",
                            message.topic, result.partition, result.offset
                        );
                        AppState::global(cx).update(cx, |state, cx| {
                            state.toast(text, Tone::Success, cx);
                            state.refresh_topics(cx);
                        });
                    }
                    Err(error) => {
                        AppState::global(cx).update(cx, |state, cx| state.toast(error.to_string(), Tone::Error, cx))
                    }
                }
                cx.notify();
            },
        );
    }

    fn toggle_loop(&mut self, cx: &mut Context<Self>) {
        if self.looping {
            self.looping = false;
            self.loop_generation += 1;
            cx.notify();
            return;
        }
        if let Err(error) = self.build_message(cx) {
            AppState::global(cx).update(cx, |state, cx| state.toast(error, Tone::Warning, cx));
            return;
        }
        self.looping = true;
        self.loop_generation += 1;
        self.sent = 0;
        let generation = self.loop_generation;
        cx.notify();
        cx.spawn(async move |this, cx| {
            loop {
                let prepared = this.update(cx, |this, cx| {
                    if !this.looping || this.loop_generation != generation {
                        return None;
                    }
                    let client = AppState::global(cx).read(cx).client()?;
                    let message = this.build_message(cx).ok()?;
                    Some((client, message, this.delay_ms(cx)))
                });
                let Ok(Some((client, message, delay))) = prepared else {
                    break;
                };
                let outgoing = message.clone();
                let result = cx.background_spawn(async move { client.produce(&outgoing) }).await;
                let keep_going = this
                    .update(cx, |this, cx| {
                        match result {
                            Ok(result) => this.record_success(&message, result.partition, result.offset, cx),
                            Err(error) => {
                                this.looping = false;
                                AppState::global(cx)
                                    .update(cx, |state, cx| state.toast(error.to_string(), Tone::Error, cx));
                            }
                        }
                        cx.notify();
                        this.looping && this.loop_generation == generation
                    })
                    .unwrap_or(false);
                if !keep_going {
                    break;
                }
                cx.background_executor().timer(Duration::from_millis(delay)).await;
            }
        })
        .detach();
    }

    fn format_json(&mut self, minify: bool, window: &mut Window, cx: &mut Context<Self>) {
        let json = self.json(cx);
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&json) else {
            return;
        };
        let text = if minify {
            serde_json::to_string(&value).unwrap_or(json)
        } else {
            serde_json::to_string_pretty(&value).unwrap_or(json)
        };
        self.editor.update(cx, |editor, cx| editor.set_value(text, window, cx));
        self.revalidate(cx);
    }

    // -------------------------------------------------------------- schemas

    fn load_schemas(&mut self, force: bool, then_apply: Option<String>, cx: &mut Context<Self>) {
        let path = self.proto_path.read(cx).value().trim().to_string();
        if path.is_empty() {
            self.schema_error = Some("Saisissez d'abord le chemin du dossier contenant les fichiers .proto.".into());
            cx.notify();
            return;
        }
        self.schema_busy = true;
        self.schema_error = None;
        cx.notify();
        let folder = path.clone();
        spawn_blocking(
            cx,
            move || proto::load_folder(&folder, force),
            move |this, result, cx| {
                this.schema_busy = false;
                match result {
                    Ok(catalog) => {
                        AppState::global(cx).read(cx).storage.set("proto_path", &path);
                        let items: Vec<ComboItem> = catalog
                            .message_names()
                            .into_iter()
                            .map(|name| {
                                let source = catalog.sources.get(&name).cloned().unwrap_or_default();
                                ComboItem::new(name).detail(source)
                            })
                            .collect();
                        let count = items.len();
                        this.schema.update(cx, |combo, cx| combo.set_items(items, cx));
                        this.catalog = Some(catalog);
                        if count == 0 {
                            this.schema_error = Some("Aucun message trouvé dans les fichiers .proto chargés.".into());
                        } else if then_apply.is_none() {
                            AppState::global(cx).update(cx, |state, cx| {
                                state.toast(format!("{count} schéma(s) chargé(s)"), Tone::Success, cx)
                            });
                        }
                        if let Some(name) = then_apply {
                            this.refresh_hints(&name);
                            let template =
                                this.catalog.as_ref().and_then(|c| c.json_template(&name, this.key_style).ok());
                            if let Some(template) = template {
                                this.pending_template = Some(template);
                            }
                        } else {
                            let current = this.schema.read(cx).value(cx).to_string();
                            this.refresh_hints(&current);
                        }
                    }
                    Err(error) => this.schema_error = Some(error.to_string()),
                }
                cx.notify();
            },
        );
    }

    fn refresh_hints(&mut self, name: &str) {
        let hints = self
            .catalog
            .as_ref()
            .and_then(|catalog| catalog.enum_fields(name, self.key_style).ok())
            .unwrap_or_default();
        *self.hints.borrow_mut() = hints;
    }

    fn apply_schema(&mut self, name: String, window: &mut Window, cx: &mut Context<Self>) {
        let Some(catalog) = self.catalog.clone() else {
            return;
        };
        match catalog.json_template(&name, self.key_style) {
            Ok(template) => {
                self.refresh_hints(&name);
                self.editor.update(cx, |editor, cx| editor.set_value(template, window, cx));
                self.revalidate(cx);
                self.schedule_save(cx);
                let enums = self.hints.borrow().len();
                AppState::global(cx).update(cx, |state, cx| {
                    state.toast(
                        format!(
                            "Schéma {name} préchargé{}",
                            if enums > 0 { format!(" · {enums} champ(s) enum (Ctrl+Espace)") } else { String::new() }
                        ),
                        Tone::Success,
                        cx,
                    )
                });
            }
            Err(error) => self.schema_error = Some(error.to_string()),
        }
        cx.notify();
    }

    fn set_key_style(&mut self, style: JsonKeyStyle, window: &mut Window, cx: &mut Context<Self>) {
        self.key_style = style;
        AppState::global(cx).read(cx).storage.set("json_key_style", &style);
        let current = self.schema.read(cx).value(cx).to_string();
        if self.catalog.as_ref().map(|c| c.messages.contains_key(&current)).unwrap_or(false) {
            self.apply_schema(current, window, cx);
        }
        cx.notify();
    }

    fn browse(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let receiver = cx.prompt_for_paths(PathPromptOptions {
            files: false,
            directories: true,
            multiple: false,
            prompt: Some("Choisir ce dossier".into()),
        });
        cx.spawn_in(window, async move |this, cx| {
            if let Ok(Ok(Some(paths))) = receiver.await
                && let Some(path) = paths.into_iter().next()
            {
                let _ = this.update_in(cx, |this, window, cx| {
                    this.proto_path.update(cx, |input, cx| input.set_value(path.display().to_string(), window, cx));
                    this.load_schemas(true, None, cx);
                });
            }
        })
        .detach();
    }

    fn load_history(&mut self, entry: ProducedMessage, window: &mut Window, cx: &mut Context<Self>) {
        self.prefill(Some(entry.topic), Some(entry.key), Some(entry.value), window, cx);
    }

    // ------------------------------------------------------------- render

    fn render_schema_card(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let bg = m.surface_container_low;
        let style_index = JsonKeyStyle::ALL.iter().position(|s| *s == self.key_style).unwrap_or(0);
        let summary = self
            .catalog
            .as_ref()
            .map(|c| format!("{} message(s) · {} fichier(s) .proto", c.messages.len(), c.files.len()));
        card(m)
            .gap(px(14.))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .child(icon(IconName::Braces, 20., m.primary))
                    .child(div().title_medium().child("Schéma (.proto)")),
            )
            .child(
                TextField::new(&self.proto_path).label("Dossier des fichiers .proto").label_bg(bg).dense().trailing(
                    IconBtn::new("browse", IconName::FolderOpen)
                        .dense()
                        .tooltip("Parcourir…")
                        .on_click(cx.listener(|this, _, window, cx| this.browse(window, cx))),
                ),
            )
            .child(
                div()
                    .flex()
                    .gap(px(8.))
                    .child(
                        Btn::tonal("load-proto", "Charger")
                            .dense()
                            .icon(IconName::Download)
                            .loading(self.schema_busy)
                            .on_click(cx.listener(|this, _, _, cx| this.load_schemas(false, None, cx))),
                    )
                    .child(
                        Btn::text("reload-proto", "Recharger")
                            .dense()
                            .icon(IconName::RotateCcw)
                            .disabled(self.schema_busy)
                            .on_click(cx.listener(|this, _, _, cx| this.load_schemas(true, None, cx))),
                    ),
            )
            .when(self.schema_busy, |el| el.child(linear_progress("schema-busy", None, m)))
            .when_some(self.schema_error.clone(), |el, error| el.child(banner(m, Tone::Error, error)))
            .when(self.catalog.is_some(), |el| {
                el.child(self.schema.clone()).child(
                    div()
                        .flex()
                        .flex_col()
                        .gap(px(6.))
                        .child(div().label_medium().text_color(m.on_surface_variant).child("Format des clés JSON"))
                        .child(
                            Segmented::new("key-style", style_index)
                                .dense()
                                .item("camelCase", None)
                                .item("PascalCase", None)
                                .item(".proto", None)
                                .on_select(cx.listener(|this, index: &usize, window, cx| {
                                    this.set_key_style(JsonKeyStyle::ALL[*index], window, cx)
                                })),
                        ),
                )
            })
            .when_some(summary, |el, text| el.child(div().body_small().text_color(m.on_surface_variant).child(text)))
    }

    fn render_history(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        card(m)
            .gap(px(8.))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .child(icon(IconName::Clock, 20., m.primary))
                    .child(div().title_medium().flex_1().child("Historique d'envoi"))
                    .child(
                        IconBtn::new("clear-history", IconName::Trash)
                            .dense()
                            .disabled(self.history.is_empty())
                            .tooltip("Effacer l'historique")
                            .on_click(cx.listener(|this, _, _, cx| {
                                AppState::global(cx).read(cx).storage.clear_history();
                                this.history.clear();
                                cx.notify();
                            })),
                    ),
            )
            .when(self.history.is_empty(), |el| {
                el.child(
                    div().body_small().text_color(m.on_surface_variant).child("Les messages envoyés apparaîtront ici."),
                )
            })
            .children(self.history.iter().take(25).enumerate().map(|(index, entry)| {
                let load = entry.clone();
                let base = m.surface_container_low;
                div()
                    .id(("history", index))
                    .flex()
                    .flex_col()
                    .gap(px(2.))
                    .px(px(10.))
                    .py(px(8.))
                    .rounded(px(10.))
                    .cursor_pointer()
                    .hover(|s| s.bg(state_layer(base, m.on_surface, 0.08)))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(6.))
                            .child(div().label_large().text_color(m.primary).truncate().child(entry.topic.clone()))
                            .child(div().flex_1())
                            .child(
                                div()
                                    .label_small()
                                    .text_color(m.on_surface_variant)
                                    .child(kafkaui_core::format::format_time(entry.timestamp)),
                            ),
                    )
                    .child(
                        div()
                            .body_small()
                            .font_family("Consolas")
                            .text_color(m.on_surface_variant)
                            .truncate()
                            .child(truncate_single_line(&entry.value, 90)),
                    )
                    .on_click(cx.listener(move |this, _, window, cx| this.load_history(load.clone(), window, cx)))
            }))
    }
}

// Template generated asynchronously while restoring: applied on next render.
impl ProducerPage {
    fn take_pending_template(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(template) = self.pending_template.take() {
            self.editor.update(cx, |editor, cx| editor.set_value(template, window, cx));
            self.revalidate(cx);
        }
    }
}

impl Render for ProducerPage {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        if !AppState::global(cx).read(cx).is_connected() {
            return not_connected(&m, self.shell.clone()).into_any_element();
        }
        self.take_pending_template(window, cx);
        let json_ok = self.json_status.is_ok();
        let json_empty = matches!(&self.json_status, Err(e) if e.is_empty());
        let can_send = !self.topic.read(cx).value(cx).trim().is_empty() && !json_empty && (json_ok || !self.validate);
        let status: SharedString = if self.looping {
            format!("Envoi en cours… {} message(s) envoyé(s)", self.sent).into()
        } else if let Some(result) = &self.last_result {
            format!("{} · {} envoyé(s) depuis l'ouverture", result, self.sent).into()
        } else {
            SharedString::default()
        };
        let editor_border = if json_ok || json_empty || !self.validate { m.outline_variant } else { m.error };
        div()
            .size_full()
            .flex()
            .gap(px(20.))
            .px(px(28.))
            .py(px(20.))
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(px(16.))
                    .flex_1()
                    .min_w_0()
                    .child(header(
                        &m,
                        "Producer",
                        Some("Publier un message (création automatique du topic si le broker l'autorise)".into()),
                        vec![],
                        Some(PageKind::Producer),
                    ))
                    .child(
                        div()
                            .flex()
                            .gap(px(12.))
                            .pt(px(6.))
                            .child(div().flex_1().child(self.topic.clone()))
                            .child(
                                div()
                                    .w(px(240.))
                                    .child(TextField::new(&self.key).label("Clé").leading(IconName::KeyRound)),
                            )
                            .child(div().w(px(130.)).child(TextField::new(&self.partition).label("Partition"))),
                    )
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap(px(8.))
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .gap(px(8.))
                                    .child(
                                        div()
                                            .label_large()
                                            .text_color(m.on_surface_variant)
                                            .child(format!("En-têtes ({})", self.headers.len())),
                                    )
                                    .child(Btn::text("add-header", "Ajouter").dense().icon(IconName::Plus).on_click(
                                        cx.listener(|this, _, window, cx| {
                                            let k = input_state("nom", "", window, cx);
                                            let v = input_state("valeur", "", window, cx);
                                            this.headers.push((k, v));
                                            this.schedule_save(cx);
                                            cx.notify();
                                        }),
                                    )),
                            )
                            .children(self.headers.iter().enumerate().map(|(index, (k, v))| {
                                div()
                                    .flex()
                                    .items_center()
                                    .gap(px(8.))
                                    .child(div().w(px(220.)).child(TextField::new(k).dense()))
                                    .child(div().flex_1().child(TextField::new(v).dense()))
                                    .child(IconBtn::new(("remove-header", index), IconName::X).dense().on_click(
                                        cx.listener(move |this, _, _, cx| {
                                            if index < this.headers.len() {
                                                this.headers.remove(index);
                                                this.schedule_save(cx);
                                                cx.notify();
                                            }
                                        }),
                                    ))
                            })),
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(8.))
                            .child(div().label_large().text_color(m.on_surface_variant).child("Message"))
                            .child(if json_empty {
                                pill("vide", m.surface_container_highest, m.on_surface_variant)
                            } else if json_ok {
                                pill("JSON valide", m.success_container, m.on_success_container)
                            } else {
                                pill("JSON invalide", m.error_container, m.on_error_container)
                            })
                            .child(div().flex_1())
                            .child(
                                Btn::text("format", "Formater")
                                    .dense()
                                    .icon(IconName::Braces)
                                    .disabled(!json_ok)
                                    .on_click(cx.listener(|this, _, window, cx| this.format_json(false, window, cx))),
                            )
                            .child(
                                Btn::text("minify", "Minifier")
                                    .dense()
                                    .disabled(!json_ok)
                                    .on_click(cx.listener(|this, _, window, cx| this.format_json(true, window, cx))),
                            ),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_h(px(220.))
                            .rounded(px(12.))
                            .overflow_hidden()
                            .border_1()
                            .border_color(editor_border)
                            .child(Editor::new(&self.editor).h_full()),
                    )
                    .when_some(
                        self.json_status.clone().err().filter(|e| !e.is_empty() && self.validate),
                        |el, error| {
                            el.child(div().body_small().text_color(m.error).child(format!("JSON invalide : {error}")))
                        },
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(16.))
                            .child(div().w(px(240.)).child(switch_row(
                                "validate",
                                "Valider le JSON",
                                None,
                                self.validate,
                                self.looping,
                                cx,
                                {
                                    let page = cx.entity().downgrade();
                                    move |value: &bool, _, cx| {
                                        let value = *value;
                                        let _ = page.update(cx, |this, cx| {
                                            this.validate = value;
                                            this.schedule_save(cx);
                                            cx.notify();
                                        });
                                    }
                                },
                            )))
                            .child(div().w(px(180.)).child(switch_row(
                                "repeat",
                                "Répéter",
                                None,
                                self.repeat,
                                self.looping,
                                cx,
                                {
                                    let page = cx.entity().downgrade();
                                    move |value: &bool, _, cx| {
                                        let value = *value;
                                        let _ = page.update(cx, |this, cx| {
                                            this.repeat = value;
                                            this.schedule_save(cx);
                                            cx.notify();
                                        });
                                    }
                                },
                            )))
                            .when(self.repeat, |el| {
                                el.child(div().w(px(150.)).child(
                                    TextField::new(&self.delay).label("Délai (ms)").dense().disabled(self.looping),
                                ))
                            })
                            .child(div().flex_1())
                            .child(div().body_medium().text_color(m.on_surface_variant).truncate().child(status))
                            .child(if self.repeat {
                                if self.looping {
                                    Btn::danger("loop", "Arrêter")
                                        .icon(IconName::Square)
                                        .on_click(cx.listener(|this, _, _, cx| this.toggle_loop(cx)))
                                        .into_any_element()
                                } else {
                                    Btn::filled("loop", "Démarrer la répétition")
                                        .icon(IconName::Play)
                                        .disabled(!can_send)
                                        .on_click(cx.listener(|this, _, _, cx| this.toggle_loop(cx)))
                                        .into_any_element()
                                }
                            } else {
                                Btn::filled("send", "Envoyer")
                                    .icon(IconName::Send)
                                    .loading(self.sending)
                                    .disabled(!can_send)
                                    .tooltip("Ctrl+Entrée")
                                    .on_click(cx.listener(|this, _, _, cx| this.send_once(cx)))
                                    .into_any_element()
                            }),
                    ),
            )
            .child(
                div()
                    .id("producer-side")
                    .w(px(380.))
                    .flex_none()
                    .flex()
                    .flex_col()
                    .gap(px(16.))
                    .overflow_y_scroll()
                    .child(self.render_schema_card(&m, cx))
                    .child(self.render_history(&m, cx)),
            )
            .on_key_down(cx.listener(|this, event: &KeyDownEvent, _, cx| {
                if event.keystroke.key == "enter" && event.keystroke.modifiers.control && !this.repeat {
                    this.send_once(cx);
                    cx.stop_propagation();
                }
            }))
            .into_any_element()
    }
}
