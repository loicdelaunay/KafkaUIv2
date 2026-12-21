use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Duration;

use gpui_kit::assets::IconName;
use gpui_kit::component::input::{Editor, EditorState, InputEvent, InputState};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::OutgoingMessage;
use kafkaui_core::format::{format_number, format_time, truncate_single_line, validate_json};
use kafkaui_core::jsonpath;
use kafkaui_core::proto::{EnumFieldHint, short_name};
use kafkaui_core::storage::{ShortcutTemplate, TopicWatch, new_id};
use serde::{Deserialize, Serialize};

use super::{header, not_connected};
use crate::schemas::{SchemaPicker, SchemaStore, enum_completion, schema_chip};
use crate::shell::{PageKind, Shell};
use crate::state::{AppState, spawn_blocking};
use crate::theme::{M3, M3Ext};
use crate::ui::combo::{Combo, ComboItem};
use crate::ui::dialog::{ConfirmDialog, dialog_frame};
use crate::ui::m3::{Btn, Fab, IconBtn, Tone, TypeScale, banner, card, empty_state, icon, pill, switch_row};
use crate::ui::sparkline::sparkline;
use crate::ui::text_field::{TextField, input_state};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tab {
    Shortcuts,
    Watches,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
struct RefreshSettings {
    seconds: u64,
    auto: bool,
}

impl Default for RefreshSettings {
    fn default() -> Self {
        Self { seconds: 3, auto: true }
    }
}

#[derive(Default, Clone)]
struct WatchRuntime {
    value: Option<String>,
    error: Option<String>,
    updated: Option<i64>,
    min: Option<f64>,
    max: Option<f64>,
    avg: Option<f64>,
    series: Vec<f64>,
}

pub struct TemplatesPage {
    shell: WeakEntity<Shell>,
    tab: Tab,
    templates: Vec<ShortcutTemplate>,
    watches: Vec<TopicWatch>,
    runtime: HashMap<String, WatchRuntime>,
    refresh: RefreshSettings,
    refresh_input: Entity<InputState>,
    refreshing: bool,
    sending: Option<String>,
    timer_generation: u64,
    _subscriptions: Vec<Subscription>,
}

impl TemplatesPage {
    pub fn new(shell: WeakEntity<Shell>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let state = AppState::global(cx);
        let storage = state.read(cx).storage.clone();
        let refresh: RefreshSettings = storage.get("templates_refresh").unwrap_or_default();
        let refresh_input = input_state("3", refresh.seconds.to_string(), window, cx);
        let subscriptions = vec![
            cx.observe(&state, |_, _, cx| cx.notify()),
            cx.subscribe(&refresh_input, |this: &mut Self, input, event: &InputEvent, cx| {
                if matches!(event, InputEvent::Change)
                    && let Ok(seconds) = input.read(cx).value().trim().parse::<u64>()
                {
                    this.refresh.seconds = seconds.clamp(1, 3600);
                    this.save_refresh(cx);
                    this.restart_timer(cx);
                }
            }),
        ];
        let mut page = Self {
            shell,
            tab: Tab::Shortcuts,
            templates: storage.templates(),
            watches: storage.watches(),
            runtime: HashMap::new(),
            refresh,
            refresh_input,
            refreshing: false,
            sending: None,
            timer_generation: 0,
            _subscriptions: subscriptions,
        };
        page.restart_timer(cx);
        page.refresh_watches(cx);
        page
    }

    fn storage(cx: &App) -> kafkaui_core::storage::Storage {
        AppState::global(cx).read(cx).storage.clone()
    }

    fn save_refresh(&self, cx: &App) {
        Self::storage(cx).set("templates_refresh", &self.refresh);
    }

    fn save_templates(&self, cx: &App) {
        let _ = Self::storage(cx).save_templates(&self.templates);
    }

    fn save_watches(&self, cx: &App) {
        let _ = Self::storage(cx).save_watches(&self.watches);
    }

    fn restart_timer(&mut self, cx: &mut Context<Self>) {
        self.timer_generation += 1;
        if !self.refresh.auto {
            return;
        }
        let generation = self.timer_generation;
        let seconds = self.refresh.seconds.max(1);
        cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(Duration::from_secs(seconds)).await;
                let keep = this
                    .update(cx, |this, cx| {
                        if this.timer_generation != generation {
                            return false;
                        }
                        // Poll Kafka only while the watches are on screen.
                        if this.watches_visible(cx) {
                            this.refresh_watches(cx);
                        }
                        true
                    })
                    .unwrap_or(false);
                if !keep {
                    break;
                }
            }
        })
        .detach();
    }

    fn watches_visible(&self, cx: &App) -> bool {
        self.tab == Tab::Watches
            && self.shell.upgrade().is_some_and(|shell| shell.read(cx).current_page() == PageKind::Templates)
    }

    /// Reads the latest messages of every watched topic in one pass.
    fn refresh_watches(&mut self, cx: &mut Context<Self>) {
        if self.refreshing || self.watches.is_empty() {
            return;
        }
        let Some(client) = AppState::global(cx).read(cx).client() else {
            return;
        };
        let mut topics: Vec<String> = self.watches.iter().map(|w| w.topic.clone()).filter(|t| !t.is_empty()).collect();
        topics.sort();
        topics.dedup();
        let max_count = self.watches.iter().map(|w| w.count.clamp(1, 500)).max().unwrap_or(10) as usize;
        self.refreshing = true;
        cx.notify();
        spawn_blocking(
            cx,
            move || client.latest_messages(&topics, max_count),
            |this, result, cx| {
                this.refreshing = false;
                let now = chrono::Utc::now().timestamp_millis();
                match result {
                    Ok((messages, _)) => {
                        for watch in &this.watches {
                            let mut window: Vec<_> = messages.iter().filter(|m| *m.topic == watch.topic).collect();
                            window.sort_by(|a, b| b.timestamp.cmp(&a.timestamp).then(b.offset.cmp(&a.offset)));
                            window.truncate(watch.count.clamp(1, 500) as usize);
                            let runtime = this.runtime.entry(watch.id.clone()).or_default();
                            runtime.error = None;
                            runtime.updated = Some(now);
                            let mut latest = None;
                            let mut numbers = Vec::new();
                            for message in &window {
                                let raw = if watch.json_path.trim().is_empty() {
                                    message.value.clone()
                                } else {
                                    jsonpath::read(message.value.as_deref(), &watch.json_path)
                                };
                                if latest.is_none() {
                                    latest = raw.clone();
                                }
                                if let Some(number) = raw.as_deref().and_then(|r| r.trim().parse::<f64>().ok()) {
                                    numbers.push(number);
                                }
                            }
                            runtime.value = latest.map(|v| truncate_single_line(&v, 40));
                            if numbers.is_empty() {
                                runtime.min = None;
                                runtime.max = None;
                                runtime.avg = None;
                                runtime.series.clear();
                            } else {
                                runtime.min = numbers.iter().cloned().reduce(f64::min);
                                runtime.max = numbers.iter().cloned().reduce(f64::max);
                                runtime.avg = Some(numbers.iter().sum::<f64>() / numbers.len() as f64);
                                numbers.reverse();
                                runtime.series = numbers;
                            }
                        }
                    }
                    Err(error) => {
                        for watch in &this.watches {
                            this.runtime.entry(watch.id.clone()).or_default().error = Some(error.to_string());
                        }
                    }
                }
                cx.notify();
            },
        );
    }

    fn send(&mut self, template: ShortcutTemplate, cx: &mut Context<Self>) {
        let Some(client) = AppState::global(cx).read(cx).client() else {
            return;
        };
        self.sending = Some(template.id.clone());
        cx.notify();
        let message = OutgoingMessage {
            topic: template.topic.clone(),
            key: (!template.key.is_empty()).then(|| template.key.clone()),
            value: template.payload.clone(),
            ..Default::default()
        };
        spawn_blocking(
            cx,
            move || client.produce(&message),
            move |this, result, cx| {
                this.sending = None;
                match result {
                    Ok(_) => {
                        if let Some(t) = this.templates.iter_mut().find(|t| t.id == template.id) {
                            t.last_sent = Some(chrono::Utc::now().timestamp_millis());
                        }
                        this.save_templates(cx);
                        AppState::global(cx).update(cx, |state, cx| {
                            state.toast(
                                format!("« {} » envoyé sur {}", template.name, template.topic),
                                Tone::Success,
                                cx,
                            )
                        });
                        this.refresh_watches(cx);
                    }
                    Err(error) => {
                        AppState::global(cx).update(cx, |state, cx| state.toast(error.to_string(), Tone::Error, cx))
                    }
                }
                cx.notify();
            },
        );
    }

    fn edit_template(&mut self, template: Option<ShortcutTemplate>, window: &mut Window, cx: &mut Context<Self>) {
        let shell = self.shell.clone();
        let page = cx.entity().downgrade();
        let dialog = cx.new(|cx| TemplateDialog::new(shell.clone(), page, template, window, cx));
        let _ = shell.update(cx, |shell, cx| shell.open_dialog(dialog, cx));
    }

    fn edit_watch(&mut self, watch: Option<TopicWatch>, window: &mut Window, cx: &mut Context<Self>) {
        let shell = self.shell.clone();
        let page = cx.entity().downgrade();
        let dialog = cx.new(|cx| WatchDialog::new(shell.clone(), page, watch, window, cx));
        let _ = shell.update(cx, |shell, cx| shell.open_dialog(dialog, cx));
    }

    fn upsert_template(&mut self, template: ShortcutTemplate, cx: &mut Context<Self>) {
        match self.templates.iter_mut().find(|t| t.id == template.id) {
            Some(existing) => *existing = template,
            None => self.templates.push(template),
        }
        self.save_templates(cx);
        cx.notify();
    }

    fn upsert_watch(&mut self, watch: TopicWatch, cx: &mut Context<Self>) {
        self.runtime.remove(&watch.id);
        match self.watches.iter_mut().find(|w| w.id == watch.id) {
            Some(existing) => *existing = watch,
            None => self.watches.push(watch),
        }
        self.save_watches(cx);
        self.refresh_watches(cx);
        cx.notify();
    }

    fn confirm_delete(&mut self, id: String, name: String, is_watch: bool, cx: &mut Context<Self>) {
        let shell = self.shell.clone();
        let page = cx.entity().downgrade();
        let dialog = cx.new(|cx| {
            ConfirmDialog::new(
                shell.clone(),
                if is_watch { "Supprimer la surveillance ?" } else { "Supprimer le raccourci ?" },
                format!("Supprimer « {name} » ?"),
                "Supprimer",
                true,
                IconName::Trash,
                move |_, cx| {
                    let id = id.clone();
                    let _ = page.update(cx, |this, cx| {
                        if is_watch {
                            this.watches.retain(|w| w.id != id);
                            this.runtime.remove(&id);
                            this.save_watches(cx);
                        } else {
                            this.templates.retain(|t| t.id != id);
                            this.save_templates(cx);
                        }
                        cx.notify();
                    });
                },
                cx,
            )
        });
        let _ = self.shell.update(cx, |shell, cx| shell.open_dialog(dialog, cx));
    }

    fn render_tabs(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let tab = |id: &'static str, label: String, icon_name: IconName, value: Tab, cx: &mut Context<Self>| {
            let selected = self.tab == value;
            div()
                .id(id)
                .flex()
                .flex_col()
                .items_center()
                .px(px(16.))
                .cursor_pointer()
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap(px(8.))
                        .h(px(46.))
                        .label_large()
                        .text_color(if selected { m.primary } else { m.on_surface_variant })
                        .child(icon(icon_name, 18., if selected { m.primary } else { m.on_surface_variant }))
                        .child(label),
                )
                .child(div().h(px(3.)).w_full().rounded_t(px(3.)).bg(if selected {
                    m.primary
                } else {
                    transparent_black()
                }))
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.tab = value;
                    if value == Tab::Watches {
                        // The timer skips hidden watches: catch up when shown.
                        this.refresh_watches(cx);
                    }
                    cx.notify();
                }))
        };
        div()
            .flex()
            .border_b_1()
            .border_color(m.outline_variant)
            .child(tab(
                "tab-shortcuts",
                format!("Raccourcis ({})", self.templates.len()),
                IconName::Zap,
                Tab::Shortcuts,
                cx,
            ))
            .child(tab(
                "tab-watches",
                format!("Surveillance ({})", self.watches.len()),
                IconName::Gauge,
                Tab::Watches,
                cx,
            ))
    }

    fn render_shortcuts(&self, m: &M3, cx: &mut Context<Self>) -> AnyElement {
        if self.templates.is_empty() {
            return div()
                .h(px(420.))
                .child(empty_state(
                    m,
                    IconName::Zap,
                    "Aucun raccourci",
                    "Créez un raccourci pour envoyer un message prédéfini en un clic.",
                    Some(
                        Btn::filled("first-template", "Nouveau raccourci")
                            .icon(IconName::Plus)
                            .on_click(cx.listener(|this, _, window, cx| this.edit_template(None, window, cx)))
                            .into_any_element(),
                    ),
                ))
                .into_any_element();
        }
        div()
            .flex()
            .flex_wrap()
            .gap(px(16.))
            .children(self.templates.iter().enumerate().map(|(index, template)| {
                let send = template.clone();
                let edit = template.clone();
                let (delete_id, delete_name) = (template.id.clone(), template.name.clone());
                let sending = self.sending.as_deref() == Some(template.id.as_str());
                let valid = validate_json(&template.payload).is_ok();
                card(m)
                    .w(px(340.))
                    .gap(px(10.))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(10.))
                            .child(
                                div()
                                    .size(px(36.))
                                    .rounded(px(10.))
                                    .bg(m.tertiary_container)
                                    .flex()
                                    .items_center()
                                    .justify_center()
                                    .child(icon(IconName::Zap, 18., m.on_tertiary_container)),
                            )
                            .child(
                                div()
                                    .flex()
                                    .flex_col()
                                    .flex_1()
                                    .min_w_0()
                                    .child(div().title_medium().truncate().child(template.name.clone()))
                                    .child(div().body_small().text_color(m.on_surface_variant).truncate().child(
                                        if template.key.is_empty() {
                                            template.topic.clone()
                                        } else {
                                            format!("{} · clé : {}", template.topic, template.key)
                                        },
                                    )),
                            )
                            .child(
                                IconBtn::new(("edit-t", index), IconName::Pencil).dense().tooltip("Modifier").on_click(
                                    cx.listener(move |this, _, window, cx| {
                                        this.edit_template(Some(edit.clone()), window, cx)
                                    }),
                                ),
                            )
                            .child(
                                IconBtn::new(("delete-t", index), IconName::Trash)
                                    .dense()
                                    .color(m.error)
                                    .tooltip("Supprimer")
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        this.confirm_delete(delete_id.clone(), delete_name.clone(), false, cx)
                                    })),
                            ),
                    )
                    .child(
                        div()
                            .h(px(96.))
                            .overflow_hidden()
                            .px(px(10.))
                            .py(px(8.))
                            .rounded(px(10.))
                            .bg(m.surface_container_highest)
                            .font_family("Consolas")
                            .text_size(px(12.))
                            .text_color(m.on_surface_variant)
                            .child(template.payload.clone()),
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(8.))
                            .child(
                                Btn::filled(("send-t", index), "Envoyer")
                                    .dense()
                                    .icon(IconName::Send)
                                    .loading(sending)
                                    .on_click(cx.listener(move |this, _, _, cx| this.send(send.clone(), cx))),
                            )
                            .when(!valid, |el| el.child(pill("texte", m.warning_container, m.on_warning_container)))
                            .when(!template.schema.is_empty(), |el| {
                                el.child(pill(
                                    short_name(&template.schema).to_string(),
                                    m.secondary_container,
                                    m.on_secondary_container,
                                ))
                            })
                            .child(div().flex_1())
                            .when_some(template.last_sent, |el, at| {
                                el.child(
                                    div()
                                        .label_small()
                                        .text_color(m.on_surface_variant)
                                        .child(format!("Envoyé à {}", format_time(at))),
                                )
                            }),
                    )
            }))
            .into_any_element()
    }

    fn render_watches(&self, m: &M3, cx: &mut Context<Self>) -> AnyElement {
        let toolbar = div()
            .flex()
            .items_center()
            .gap(px(16.))
            .child(div().w(px(160.)).child(TextField::new(&self.refresh_input).label("Rafraîchissement (s)").dense()))
            .child(div().w(px(200.)).child(switch_row(
                "auto-refresh",
                "Automatique",
                None,
                self.refresh.auto,
                false,
                cx,
                {
                    let page = cx.entity().downgrade();
                    move |value: &bool, _, cx| {
                        let value = *value;
                        let _ = page.update(cx, |this, cx| {
                            this.refresh.auto = value;
                            this.save_refresh(cx);
                            this.restart_timer(cx);
                            cx.notify();
                        });
                    }
                },
            )))
            .child(div().flex_1())
            .child(
                Btn::tonal("refresh-watches", "Rafraîchir")
                    .icon(IconName::RefreshCw)
                    .loading(self.refreshing)
                    .on_click(cx.listener(|this, _, _, cx| this.refresh_watches(cx))),
            );
        if self.watches.is_empty() {
            return div()
                .flex()
                .flex_col()
                .gap(px(16.))
                .size_full()
                .child(toolbar)
                .child(
                    div().h(px(420.)).child(empty_state(
                        m,
                        IconName::Gauge,
                        "Aucune surveillance",
                        "Ajoutez une carte pour suivre en direct une propriété JSON des derniers messages d'un topic.",
                        Some(
                            Btn::filled("first-watch", "Nouvelle surveillance")
                                .icon(IconName::Plus)
                                .on_click(cx.listener(|this, _, window, cx| this.edit_watch(None, window, cx)))
                                .into_any_element(),
                        ),
                    )),
                )
                .into_any_element();
        }
        div()
            .flex()
            .flex_col()
            .gap(px(16.))
            .child(toolbar)
            .child(div().flex().flex_wrap().gap(px(16.)).children(self.watches.iter().enumerate().map(
                |(index, watch)| {
                    let runtime = self.runtime.get(&watch.id).cloned().unwrap_or_default();
                    let edit = watch.clone();
                    let (delete_id, delete_name) = (watch.id.clone(), watch.title.clone());
                    let subtitle = if watch.json_path.is_empty() {
                        format!("{} · {} dernier(s)", watch.topic, watch.count)
                    } else {
                        format!("{} · {} dernier(s) · {}", watch.topic, watch.count, watch.json_path)
                    };
                    card(m)
                        .w(px(320.))
                        .gap(px(8.))
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap(px(8.))
                                .child(
                                    div()
                                        .flex()
                                        .flex_col()
                                        .flex_1()
                                        .min_w_0()
                                        .child(div().title_medium().truncate().child(watch.title.clone()))
                                        .child(
                                            div()
                                                .body_small()
                                                .text_color(m.on_surface_variant)
                                                .truncate()
                                                .child(subtitle),
                                        ),
                                )
                                .child(
                                    IconBtn::new(("edit-w", index), IconName::Pencil)
                                        .dense()
                                        .tooltip("Modifier")
                                        .on_click(cx.listener(move |this, _, window, cx| {
                                            this.edit_watch(Some(edit.clone()), window, cx)
                                        })),
                                )
                                .child(
                                    IconBtn::new(("delete-w", index), IconName::Trash)
                                        .dense()
                                        .color(m.error)
                                        .tooltip("Supprimer")
                                        .on_click(cx.listener(move |this, _, _, cx| {
                                            this.confirm_delete(delete_id.clone(), delete_name.clone(), true, cx)
                                        })),
                                ),
                        )
                        .map(|el| match (&runtime.error, &runtime.value) {
                            (Some(error), _) => el.child(banner(m, Tone::Error, error.clone())),
                            (None, None) => el.child(
                                div()
                                    .h(px(48.))
                                    .flex()
                                    .items_center()
                                    .body_medium()
                                    .text_color(m.on_surface_variant)
                                    .child(if self.refreshing {
                                        "Lecture…"
                                    } else {
                                        "Aucune valeur pour l'instant."
                                    }),
                            ),
                            (None, Some(value)) => el.child(
                                div()
                                    .flex()
                                    .items_baseline()
                                    .gap(px(6.))
                                    .child(
                                        div()
                                            .text_size(px(36.))
                                            .line_height(px(48.))
                                            .text_color(m.primary)
                                            .child(value.clone()),
                                    )
                                    .child(
                                        div().title_medium().text_color(m.on_surface_variant).child(watch.unit.clone()),
                                    ),
                            ),
                        })
                        .when(runtime.series.len() >= 2, |el| el.child(sparkline(runtime.series.clone(), m.primary)))
                        .when_some(runtime.min.zip(runtime.max).zip(runtime.avg), |el, ((min, max), avg)| {
                            el.child(
                                div()
                                    .flex()
                                    .gap(px(6.))
                                    .child(pill(
                                        format!("min {}", format_number(min)),
                                        m.surface_container_highest,
                                        m.on_surface_variant,
                                    ))
                                    .child(pill(
                                        format!("max {}", format_number(max)),
                                        m.surface_container_highest,
                                        m.on_surface_variant,
                                    ))
                                    .child(pill(
                                        format!("moy {}", format_number(avg)),
                                        m.secondary_container,
                                        m.on_secondary_container,
                                    )),
                            )
                        })
                        .child(div().label_small().text_color(m.on_surface_variant).child(match runtime.updated {
                            Some(at) => format!("Actualisé à {}", format_time(at)),
                            None => "Jamais actualisé".into(),
                        }))
                },
            )))
            .into_any_element()
    }
}

impl Render for TemplatesPage {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        if !AppState::global(cx).read(cx).is_connected() {
            return not_connected(&m, self.shell.clone()).into_any_element();
        }
        let content = match self.tab {
            Tab::Shortcuts => self.render_shortcuts(&m, cx),
            Tab::Watches => self.render_watches(&m, cx),
        };
        let fab = match self.tab {
            Tab::Shortcuts => Fab::new("fab", IconName::Plus)
                .label("Nouveau raccourci")
                .on_click(cx.listener(|this, _, window, cx| this.edit_template(None, window, cx))),
            Tab::Watches => Fab::new("fab", IconName::Plus)
                .label("Nouvelle surveillance")
                .on_click(cx.listener(|this, _, window, cx| this.edit_watch(None, window, cx))),
        };
        div()
            .relative()
            .size_full()
            .child(
                div()
                    .id("templates-page")
                    .size_full()
                    .flex()
                    .flex_col()
                    .gap(px(16.))
                    .px(px(28.))
                    .py(px(20.))
                    .pb(px(100.))
                    .overflow_y_scroll()
                    .child(header(
                        &m,
                        "Templates",
                        Some("Raccourcis d'envoi et tableau de bord de surveillance".into()),
                        vec![],
                        Some(PageKind::Templates),
                    ))
                    .child(self.render_tabs(&m, cx))
                    .child(content),
            )
            .child(div().absolute().bottom(px(24.)).right(px(24.)).child(fab))
            .into_any_element()
    }
}

// ------------------------------------------------------------------ dialogs

struct TemplateDialog {
    shell: WeakEntity<Shell>,
    page: WeakEntity<TemplatesPage>,
    id: Option<String>,
    last_sent: Option<i64>,
    name: Entity<InputState>,
    topic: Entity<Combo>,
    key: Entity<InputState>,
    payload: Entity<EditorState>,
    /// `.proto` message of the payload (enum completion).
    schema: Option<String>,
    hints: Rc<RefCell<Vec<EnumFieldHint>>>,
    error: Option<String>,
    _subscriptions: Vec<Subscription>,
}

impl TemplateDialog {
    fn new(
        shell: WeakEntity<Shell>,
        page: WeakEntity<TemplatesPage>,
        template: Option<ShortcutTemplate>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let t = template.clone().unwrap_or_default();
        let bg = cx.m3().surface_container_high;
        let topic = cx.new(|cx| {
            Combo::new("Topic", "nom-du-topic", t.topic.clone(), window, cx)
                .leading(IconName::Hash)
                .offer_custom(true)
                .label_bg(bg)
        });
        let items = AppState::global(cx).read(cx).topic_names().into_iter().map(ComboItem::new).collect();
        topic.update(cx, |combo, cx| combo.set_items(items, cx));
        let mut hints = Rc::default();
        let payload = cx.new(|cx| {
            let mut state = EditorState::new(window, cx)
                .language("json")
                .line_number(true)
                .placeholder("{ \"device\": \"sensor-1\", \"state\": \"on\" }")
                .default_value(t.payload.clone());
            hints = enum_completion(&mut state);
            state
        });
        let store = SchemaStore::global(cx);
        let subscriptions = vec![
            cx.subscribe(&payload, |_, _, event: &InputEvent, cx| {
                if matches!(event, InputEvent::Change) {
                    cx.notify();
                }
            }),
            cx.observe(&store, |this: &mut Self, _, cx| this.refresh_hints(cx)),
        ];
        let name = input_state("ex : Température haute", t.name.clone(), window, cx);
        name.update(cx, |input, cx| input.focus(window, cx));
        let mut dialog = Self {
            shell,
            page,
            id: template.as_ref().map(|t| t.id.clone()),
            last_sent: t.last_sent,
            name,
            topic,
            key: input_state("(facultative)", t.key.clone(), window, cx),
            payload,
            schema: Some(t.schema.clone()).filter(|s| !s.is_empty()),
            hints,
            error: None,
            _subscriptions: subscriptions,
        };
        dialog.refresh_hints(cx);
        dialog
    }

    fn refresh_hints(&mut self, cx: &mut Context<Self>) {
        let store = SchemaStore::global(cx).read(cx);
        *self.hints.borrow_mut() = self.schema.as_deref().map(|name| store.enum_hints(name)).unwrap_or_default();
        cx.notify();
    }

    fn pick_schema(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let dialog = cx.entity().downgrade();
        SchemaPicker::open(
            self.shell.clone(),
            "Message du raccourci",
            "Précharger",
            self.schema.clone(),
            move |name, window, cx| {
                let _ = dialog.update(cx, |dialog, cx| dialog.apply_schema(name, window, cx));
            },
            window,
            cx,
        );
    }

    /// Replaces the payload with the JSON example of the message.
    fn apply_schema(&mut self, name: String, window: &mut Window, cx: &mut Context<Self>) {
        let Some(template) = SchemaStore::global(cx).read(cx).template(&name) else {
            return;
        };
        self.schema = Some(name);
        self.payload.update(cx, |editor, cx| editor.set_value(template, window, cx));
        self.refresh_hints(cx);
    }

    fn save(&mut self, cx: &mut Context<Self>) {
        let topic = self.topic.read(cx).value(cx).trim().to_string();
        if topic.is_empty() {
            self.error = Some("Le topic est obligatoire.".into());
            cx.notify();
            return;
        }
        let name = self.name.read(cx).value().trim().to_string();
        let template = ShortcutTemplate {
            id: self.id.clone().unwrap_or_else(new_id),
            name: if name.is_empty() { topic.clone() } else { name },
            topic,
            key: self.key.read(cx).value().trim().to_string(),
            payload: self.payload.read(cx).value().to_string(),
            last_sent: self.last_sent,
            schema: self.schema.clone().unwrap_or_default(),
        };
        let _ = self.page.update(cx, |page, cx| page.upsert_template(template, cx));
        let _ = self.shell.update(cx, |shell, cx| shell.close_dialog(cx));
    }
}

impl Render for TemplateDialog {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let bg = m.surface_container_high;
        let shell = self.shell.clone();
        let payload = self.payload.read(cx).value().to_string();
        let json_state = if payload.trim().is_empty() { None } else { Some(validate_json(&payload)) };
        dialog_frame(
            &m,
            Some(IconName::Zap),
            if self.id.is_some() { "Modifier le raccourci" } else { "Nouveau raccourci" },
            640.,
            div()
                .flex()
                .flex_col()
                .gap(px(20.))
                .pt(px(8.))
                .child(TextField::new(&self.name).label("Nom du bouton").label_bg(bg))
                .child(
                    div()
                        .flex()
                        .gap(px(12.))
                        .child(div().flex_1().child(self.topic.clone()))
                        .child(div().w(px(200.)).child(TextField::new(&self.key).label("Clé").label_bg(bg))),
                )
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap(px(8.))
                        .child(div().label_large().text_color(m.on_surface_variant).child("Message"))
                        .child(schema_chip(
                            "template-schema",
                            self.schema.as_deref(),
                            cx.listener(|this, _, window, cx| this.pick_schema(window, cx)),
                            cx.listener(|this, _, _, cx| {
                                this.schema = None;
                                this.refresh_hints(cx);
                            }),
                        )),
                )
                .child(
                    div()
                        .h(px(240.))
                        .rounded(px(12.))
                        .overflow_hidden()
                        .border_1()
                        .border_color(m.outline_variant)
                        .child(Editor::new(&self.payload).h_full()),
                )
                .map(|el| match json_state {
                    Some(Ok(())) => el.child(div().body_small().text_color(m.success).child("JSON valide")),
                    Some(Err(error)) => el.child(
                        div()
                            .body_small()
                            .text_color(m.warning)
                            .child(format!("JSON invalide : {error} — le texte sera envoyé tel quel.")),
                    ),
                    None => el,
                })
                .when_some(self.error.clone(), |el, error| el.child(banner(&m, Tone::Error, error))),
            vec![
                Btn::text("cancel", "Annuler")
                    .on_click(move |_, _, cx| {
                        let _ = shell.update(cx, |shell, cx| shell.close_dialog(cx));
                    })
                    .into_any_element(),
                Btn::filled("save", "Enregistrer")
                    .icon(IconName::Save)
                    .on_click(cx.listener(|this, _, _, cx| this.save(cx)))
                    .into_any_element(),
            ],
        )
    }
}

struct WatchDialog {
    shell: WeakEntity<Shell>,
    page: WeakEntity<TemplatesPage>,
    id: Option<String>,
    title: Entity<InputState>,
    topic: Entity<Combo>,
    count: Entity<InputState>,
    path: Entity<Combo>,
    unit: Entity<InputState>,
    /// `.proto` message of the topic: suggests the JSON properties.
    schema: Option<String>,
    preview: Option<(Tone, String)>,
    previewing: bool,
    error: Option<String>,
    _subscriptions: Vec<Subscription>,
}

impl WatchDialog {
    fn new(
        shell: WeakEntity<Shell>,
        page: WeakEntity<TemplatesPage>,
        watch: Option<TopicWatch>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let w = watch.clone().unwrap_or_default();
        let bg = cx.m3().surface_container_high;
        let topic = cx.new(|cx| {
            Combo::new("Topic à surveiller", "nom-du-topic", w.topic.clone(), window, cx)
                .leading(IconName::Hash)
                .label_bg(bg)
        });
        let items = AppState::global(cx).read(cx).topic_names().into_iter().map(ComboItem::new).collect();
        topic.update(cx, |combo, cx| combo.set_items(items, cx));
        let title = input_state("ex : Température capteur 1", w.title.clone(), window, cx);
        title.update(cx, |input, cx| input.focus(window, cx));
        let path = cx.new(|cx| {
            Combo::new("Propriété JSON", "data.temperature", w.json_path.clone(), window, cx)
                .leading(IconName::ListTree)
                .label_bg(bg)
        });
        let store = SchemaStore::global(cx);
        let mut dialog = Self {
            shell,
            page,
            id: watch.as_ref().map(|w| w.id.clone()),
            title,
            topic,
            count: input_state("10", w.count.to_string(), window, cx),
            path,
            unit: input_state("°C", w.unit.clone(), window, cx),
            schema: Some(w.schema.clone()).filter(|s| !s.is_empty()),
            preview: None,
            previewing: false,
            error: None,
            _subscriptions: vec![cx.observe(&store, |this: &mut Self, _, cx| this.refresh_paths(cx))],
        };
        dialog.refresh_paths(cx);
        dialog
    }

    /// Suggestions of the JSON property: every leaf of the message.
    fn refresh_paths(&mut self, cx: &mut Context<Self>) {
        let store = SchemaStore::global(cx).read(cx);
        let items: Vec<ComboItem> = self
            .schema
            .as_deref()
            .map(|name| store.field_paths(name))
            .unwrap_or_default()
            .into_iter()
            .map(|field| ComboItem::new(field.path).detail(field.type_label))
            .collect();
        self.path.update(cx, |combo, cx| combo.set_items(items, cx));
        cx.notify();
    }

    fn pick_schema(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let dialog = cx.entity().downgrade();
        SchemaPicker::open(
            self.shell.clone(),
            "Message du topic surveillé",
            "Choisir",
            self.schema.clone(),
            move |name, window, cx| {
                let _ = dialog.update(cx, |dialog, cx| {
                    dialog.schema = Some(name);
                    dialog.refresh_paths(cx);
                    // Opens the property suggestions.
                    dialog.path.update(cx, |combo, cx| combo.open_all(window, cx));
                });
            },
            window,
            cx,
        );
    }

    fn preview(&mut self, cx: &mut Context<Self>) {
        let topic = self.topic.read(cx).value(cx).trim().to_string();
        let Some(client) = AppState::global(cx).read(cx).client() else {
            return;
        };
        if topic.is_empty() {
            return;
        }
        let path = self.path.read(cx).value(cx).trim().to_string();
        let unit = self.unit.read(cx).value().trim().to_string();
        self.previewing = true;
        self.preview = None;
        cx.notify();
        let read_topic = topic.clone();
        spawn_blocking(
            cx,
            move || client.latest_messages(&[read_topic], 1),
            move |this, result, cx| {
                this.previewing = false;
                this.preview = Some(match result {
                    Ok((messages, _)) => match messages.last() {
                        None => (Tone::Warning, format!("Aucun message lisible dans le topic « {topic} ».")),
                        Some(message) => {
                            let value = if path.is_empty() {
                                message.value.clone()
                            } else {
                                jsonpath::read(message.value.as_deref(), &path)
                            };
                            match value {
                                Some(value) => (
                                    Tone::Success,
                                    format!("Dernière valeur : {}{unit}", truncate_single_line(&value, 80)),
                                ),
                                None => {
                                    (Tone::Info, format!("La propriété « {path} » est absente du dernier message."))
                                }
                            }
                        }
                    },
                    Err(error) => (Tone::Error, error.to_string()),
                });
                cx.notify();
            },
        );
    }

    fn save(&mut self, cx: &mut Context<Self>) {
        let topic = self.topic.read(cx).value(cx).trim().to_string();
        if topic.is_empty() {
            self.error = Some("Le topic est obligatoire.".into());
            cx.notify();
            return;
        }
        let title = self.title.read(cx).value().trim().to_string();
        let watch = TopicWatch {
            id: self.id.clone().unwrap_or_else(new_id),
            title: if title.is_empty() { topic.clone() } else { title },
            topic,
            count: self.count.read(cx).value().trim().parse::<i64>().unwrap_or(10).clamp(1, 500),
            json_path: self.path.read(cx).value(cx).trim().to_string(),
            unit: self.unit.read(cx).value().trim().to_string(),
            schema: self.schema.clone().unwrap_or_default(),
        };
        let _ = self.page.update(cx, |page, cx| page.upsert_watch(watch, cx));
        let _ = self.shell.update(cx, |shell, cx| shell.close_dialog(cx));
    }
}

impl Render for WatchDialog {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let bg = m.surface_container_high;
        let shell = self.shell.clone();
        let path_count = self.path.read(cx).items_len();
        dialog_frame(
            &m,
            Some(IconName::Gauge),
            if self.id.is_some() { "Modifier la surveillance" } else { "Nouvelle surveillance" },
            560.,
            div()
                .flex()
                .flex_col()
                .gap(px(20.))
                .pt(px(8.))
                .child(TextField::new(&self.title).label("Titre de la carte").label_bg(bg))
                .child(div().flex().gap(px(12.)).child(div().flex_1().child(self.topic.clone())).child(
                    div().w(px(150.)).child(TextField::new(&self.count).label("Derniers messages").label_bg(bg)),
                ))
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap(px(8.))
                        .child(div().label_large().text_color(m.on_surface_variant).child("Message du topic"))
                        .child(schema_chip(
                            "watch-schema",
                            self.schema.as_deref(),
                            cx.listener(|this, _, window, cx| this.pick_schema(window, cx)),
                            cx.listener(|this, _, _, cx| {
                                this.schema = None;
                                this.refresh_paths(cx);
                            }),
                        )),
                )
                .child(
                    div()
                        .flex()
                        .gap(px(12.))
                        .child(div().flex_1().min_w_0().flex().flex_col().gap(px(4.)).child(self.path.clone()).child(
                            div().px(px(16.)).body_small().text_color(m.on_surface_variant).child(if path_count > 0 {
                                format!("{path_count} propriété(s) du schéma · index possibles (items[0].price)")
                            } else {
                                "Chemin à points, index possibles (items[0].price) · vide : valeur brute".to_string()
                            }),
                        ))
                        .child(div().w(px(120.)).child(TextField::new(&self.unit).label("Unité").label_bg(bg))),
                )
                .when_some(self.preview.clone(), |el, (tone, text)| el.child(banner(&m, tone, text)))
                .when_some(self.error.clone(), |el, error| el.child(banner(&m, Tone::Error, error))),
            vec![
                Btn::outlined("preview", "Aperçu")
                    .icon(IconName::Eye)
                    .loading(self.previewing)
                    .on_click(cx.listener(|this, _, _, cx| this.preview(cx)))
                    .into_any_element(),
                div().flex_1().into_any_element(),
                Btn::text("cancel", "Annuler")
                    .on_click(move |_, _, cx| {
                        let _ = shell.update(cx, |shell, cx| shell.close_dialog(cx));
                    })
                    .into_any_element(),
                Btn::filled("save", "Enregistrer")
                    .icon(IconName::Save)
                    .on_click(cx.listener(|this, _, _, cx| this.save(cx)))
                    .into_any_element(),
            ],
        )
    }
}
