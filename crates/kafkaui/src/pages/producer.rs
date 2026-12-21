use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use gpui_kit::assets::IconName;
use gpui_kit::component::input::{Editor, EditorState, InputEvent, InputState};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::OutgoingMessage;
use kafkaui_core::format::{pretty_json, truncate_single_line, validate_json};
use kafkaui_core::proto::EnumFieldHint;
use kafkaui_core::storage::ProducedMessage;
use serde::{Deserialize, Serialize};

use super::{header, not_connected};
use crate::schemas::{SchemaPicker, SchemaStore, enum_completion, schema_chip};
use crate::shell::{PageKind, Shell};
use crate::state::{AppState, spawn_blocking};
use crate::theme::{M3, M3Ext, state_layer};
use crate::ui::combo::{Combo, ComboEvent, ComboItem};
use crate::ui::m3::{Btn, IconBtn, Tone, TypeScale, card, icon, pill, switch_row};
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
    /// Full name of the `.proto` message preloaded in the editor.
    schema: String,
    validate: bool,
}

pub struct ProducerPage {
    shell: WeakEntity<Shell>,
    topics_seen: Option<(u64, bool)>,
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
    /// `.proto` message preloaded in the editor (enum completion).
    schema: Option<String>,
    /// The saved schema still has to fill the (empty) editor once loaded.
    preload_pending: bool,
    hints: Rc<RefCell<Vec<EnumFieldHint>>>,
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
        let schemas = SchemaStore::global(cx);

        let topic = cx.new(|cx| {
            Combo::new("Topic", "nom-du-topic", saved.topic.clone(), window, cx)
                .leading(IconName::Hash)
                .offer_custom(true)
                .label_bg(cx.m3().surface)
        });
        let mut hints = Rc::default();
        let editor = cx.new(|cx| {
            let mut state = EditorState::new(window, cx)
                .language("json")
                .line_number(true)
                .soft_wrap(false)
                .placeholder("Collez ou écrivez votre message JSON ici")
                .default_value(saved.json.clone());
            hints = enum_completion(&mut state);
            state
        });
        let key = input_state("(facultative)", saved.key.clone(), window, cx);
        let partition = input_state("auto", saved.partition.clone(), window, cx);
        let delay = input_state("1000", saved.delay_ms.max(100).to_string(), window, cx);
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
            cx.observe_in(&schemas, window, |this: &mut Self, _, window, cx| this.schemas_changed(window, cx)),
            cx.observe(&app, |this: &mut Self, app, cx| {
                // Rebuilding the suggestions also resets the combo highlight:
                // only when the topic list changed.
                let key = (app.read(cx).topics_rev, app.read(cx).prefs.show_internal_topics);
                if this.topics_seen != Some(key) {
                    this.topics_seen = Some(key);
                    let items = app.read(cx).topic_names().into_iter().map(ComboItem::new).collect();
                    this.topic.update(cx, |combo, cx| combo.set_items(items, cx));
                }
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
            topics_seen: None,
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
            schema: Some(saved.schema.clone()).filter(|s| !s.is_empty()),
            preload_pending: !saved.schema.is_empty() && saved.json.trim().is_empty(),
            hints,
            history: storage.history(),
            save_generation: 0,
            restoring: true,
            _subscriptions: subscriptions,
        };
        page.revalidate(cx);
        page.schemas_changed(window, cx);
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
            schema: self.schema.clone().unwrap_or_default(),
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
                            // Only this topic's count changed.
                            state.refresh_topic_stats(vec![message.topic.clone()], cx);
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
                    let Some(client) = AppState::global(cx).read(cx).client() else {
                        return Some(Err("Envoi répété arrêté : connexion perdue.".to_string()));
                    };
                    Some(match this.build_message(cx) {
                        Ok(message) => Ok((client, message, this.delay_ms(cx))),
                        Err(error) => Err(format!("Envoi répété arrêté : {error}")),
                    })
                });
                let (client, message, delay) = match prepared {
                    Ok(Some(Ok(prepared))) => prepared,
                    Ok(Some(Err(reason))) => {
                        let _ = this.update(cx, |this, cx| {
                            this.looping = false;
                            AppState::global(cx).update(cx, |state, cx| state.toast(reason, Tone::Warning, cx));
                            cx.notify();
                        });
                        break;
                    }
                    _ => break,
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

    /// The shared schemas changed (loaded, reloaded, other key style).
    fn schemas_changed(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let store = SchemaStore::global(cx).read(cx);
        let hints = self.schema.as_deref().map(|name| store.enum_hints(name)).unwrap_or_default();
        *self.hints.borrow_mut() = hints;
        if self.preload_pending && !store.loading && store.catalog.is_some() {
            self.preload_pending = false;
            let template = self.schema.as_deref().and_then(|name| store.template(name));
            if let Some(template) = template.filter(|_| self.json(cx).trim().is_empty()) {
                self.editor.update(cx, |editor, cx| editor.set_value(template, window, cx));
                self.revalidate(cx);
            }
        }
        cx.notify();
    }

    /// Preloads the JSON example of a `.proto` message in the editor.
    pub fn apply_schema(&mut self, name: String, window: &mut Window, cx: &mut Context<Self>) {
        let store = SchemaStore::global(cx).read(cx);
        let Some(template) = store.template(&name) else {
            AppState::global(cx).update(cx, |state, cx| {
                state.toast(format!("Message introuvable dans les schémas chargés : {name}"), Tone::Warning, cx)
            });
            return;
        };
        let hints = store.enum_hints(&name);
        let enums = hints.len();
        *self.hints.borrow_mut() = hints;
        self.schema = Some(name.clone());
        self.preload_pending = false;
        self.editor.update(cx, |editor, cx| editor.set_value(template, window, cx));
        self.revalidate(cx);
        self.schedule_save(cx);
        AppState::global(cx).update(cx, |state, cx| {
            state.toast(
                format!(
                    "{} préchargé{}",
                    kafkaui_core::proto::short_name(&name),
                    if enums > 0 { format!(" · {enums} champ(s) enum (Ctrl+Espace)") } else { String::new() }
                ),
                Tone::Success,
                cx,
            )
        });
        cx.notify();
    }

    fn clear_schema(&mut self, cx: &mut Context<Self>) {
        self.schema = None;
        self.preload_pending = false;
        self.hints.borrow_mut().clear();
        self.schedule_save(cx);
        cx.notify();
    }

    fn pick_schema(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let page = cx.entity().downgrade();
        SchemaPicker::open(
            self.shell.clone(),
            "Message à précharger",
            "Précharger",
            self.schema.clone(),
            move |name, window, cx| {
                let _ = page.update(cx, |page, cx| page.apply_schema(name, window, cx));
            },
            window,
            cx,
        );
    }

    fn load_history(&mut self, entry: ProducedMessage, window: &mut Window, cx: &mut Context<Self>) {
        self.prefill(Some(entry.topic), Some(entry.key), Some(entry.value), window, cx);
    }

    // ------------------------------------------------------------- render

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

impl Render for ProducerPage {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        if !AppState::global(cx).read(cx).is_connected() {
            return not_connected(&m, self.shell.clone()).into_any_element();
        }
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
                            .child(schema_chip(
                                "producer-schema",
                                self.schema.as_deref(),
                                cx.listener(|this, _, window, cx| this.pick_schema(window, cx)),
                                cx.listener(|this, _, _, cx| this.clear_schema(cx)),
                            ))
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
