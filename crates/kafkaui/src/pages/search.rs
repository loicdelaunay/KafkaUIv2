use gpui_kit::assets::IconName;
use gpui_kit::component::input::{InputEvent, InputState};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::SearchRequest;
use kafkaui_core::format::{format_count, parse_timestamp};

use super::{header, not_connected, page_fixed};
use crate::shell::{PageKind, Shell};
use crate::state::{AppState, spawn_blocking};
use crate::theme::M3Ext;
use crate::ui::combo::{Combo, ComboEvent, ComboItem};
use crate::ui::m3::{Btn, Chip, Tone, TypeScale, banner, card, linear_progress, pill};
use crate::ui::messages::{MessageView, ViewMode};
use crate::ui::text_field::{TextField, input_state};

/// Full text / regex search across topics, newest first, paginated.
pub struct SearchPage {
    shell: WeakEntity<Shell>,
    topics_seen: Option<(u64, bool)>,
    topic_picker: Entity<Combo>,
    topics: Vec<String>,
    text: Entity<InputState>,
    partition: Entity<InputState>,
    from: Entity<InputState>,
    to: Entity<InputState>,
    max_results: Entity<InputState>,
    regex: bool,
    case_sensitive: bool,
    in_key: bool,
    in_value: bool,
    in_headers: bool,
    results: Entity<MessageView>,
    busy: bool,
    cursor: Option<String>,
    last_request: Option<SearchRequest>,
    scanned: usize,
    found: usize,
    notice: Option<String>,
    error: Option<String>,
    _subscriptions: Vec<Subscription>,
}

impl SearchPage {
    pub fn new(shell: WeakEntity<Shell>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let state = AppState::global(cx);
        let topic_picker = cx.new(|cx| {
            Combo::new("Ajouter un topic", "Tous les topics si aucun", "", window, cx)
                .leading(IconName::Hash)
                .label_bg(cx.m3().surface_container_low)
        });
        let text = input_state("Texte ou expression régulière…", "", window, cx);
        let results = cx.new(|cx| MessageView::new(shell.clone(), ViewMode::Static, window, cx));
        let mut subscriptions = vec![
            cx.observe(&state, |this: &mut Self, state, cx| {
                let key = (state.read(cx).topics_rev, state.read(cx).prefs.show_internal_topics);
                if this.topics_seen != Some(key) {
                    this.topics_seen = Some(key);
                    let items = state.read(cx).topic_names().into_iter().map(ComboItem::new).collect();
                    this.topic_picker.update(cx, |combo, cx| combo.set_items(items, cx));
                }
                cx.notify();
            }),
            cx.subscribe_in(&topic_picker, window, |this: &mut Self, combo, event: &ComboEvent, window, cx| {
                if let ComboEvent::Selected(value) = event {
                    let value = value.trim().to_string();
                    if !value.is_empty() && !this.topics.contains(&value) {
                        this.topics.push(value);
                    }
                    combo.update(cx, |combo, cx| combo.set_value("", window, cx));
                    cx.notify();
                }
            }),
            cx.subscribe_in(&text, window, |this: &mut Self, _, event: &InputEvent, _, cx| {
                if matches!(event, InputEvent::PressEnter { .. }) {
                    this.search(false, cx);
                }
            }),
        ];
        subscriptions.push(cx.observe(&results, |_, _, cx| cx.notify()));
        let items = state.read(cx).topic_names().into_iter().map(ComboItem::new).collect();
        topic_picker.update(cx, |combo, cx| combo.set_items(items, cx));
        Self {
            shell,
            topics_seen: None,
            topic_picker,
            topics: Vec::new(),
            text,
            partition: input_state("toutes", "", window, cx),
            from: input_state("AAAA-MM-JJ HH:MM", "", window, cx),
            to: input_state("AAAA-MM-JJ HH:MM", "", window, cx),
            max_results: input_state("50", "50", window, cx),
            regex: false,
            case_sensitive: false,
            in_key: false,
            in_value: true,
            in_headers: false,
            results,
            busy: false,
            cursor: None,
            last_request: None,
            scanned: 0,
            found: 0,
            notice: None,
            error: None,
            _subscriptions: subscriptions,
        }
    }

    fn build_request(&self, cx: &App) -> Result<SearchRequest, String> {
        let partition = self.partition.read(cx).value().trim().to_string();
        let partition = if partition.is_empty() {
            None
        } else {
            Some(partition.parse::<i32>().map_err(|_| "Partition invalide.".to_string())?)
        };
        let parse_time = |input: &Entity<InputState>, label: &str| -> Result<Option<i64>, String> {
            let value = input.read(cx).value().trim().to_string();
            if value.is_empty() {
                Ok(None)
            } else {
                parse_timestamp(&value)
                    .map(Some)
                    .ok_or_else(|| format!("Date « {label} » invalide (ex : 2024-05-31 14:30)."))
            }
        };
        let text = self.text.read(cx).value().to_string();
        Ok(SearchRequest {
            topics: self.topics.clone(),
            text: (!text.is_empty()).then_some(text),
            search_in_key: self.in_key,
            search_in_value: self.in_value,
            search_in_headers: self.in_headers,
            case_sensitive: self.case_sensitive,
            regex: self.regex,
            partition,
            from: parse_time(&self.from, "depuis")?,
            to: parse_time(&self.to, "jusqu'à")?,
            max_scanned: kafkaui_core::SEARCH_DEFAULT_MAX_SCANNED,
            max_results: self.max_results.read(cx).value().trim().parse::<usize>().unwrap_or(50).clamp(1, 1000),
        })
    }

    fn search(&mut self, more: bool, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        let Some(client) = AppState::global(cx).read(cx).client() else {
            return;
        };
        let request = if more {
            match self.last_request.clone() {
                Some(request) => request,
                None => return,
            }
        } else {
            match self.build_request(cx) {
                Ok(request) => request,
                Err(error) => {
                    self.error = Some(error);
                    cx.notify();
                    return;
                }
            }
        };
        let cursor = if more { self.cursor.clone() } else { None };
        self.busy = true;
        self.error = None;
        if !more {
            self.scanned = 0;
            self.found = 0;
        }
        cx.notify();
        let sent = request.clone();
        spawn_blocking(
            cx,
            move || client.search(&sent, cursor.as_deref()),
            move |this, result, cx| {
                this.busy = false;
                match result {
                    Ok(result) => {
                        this.scanned += result.scanned;
                        this.found += result.messages.len();
                        this.cursor = result.next_cursor.clone();
                        this.notice = result.notice.clone();
                        this.last_request = Some(request);
                        this.results.update(cx, |view, cx| view.set_rows(result.messages, more, cx));
                    }
                    Err(error) => this.error = Some(error.to_string()),
                }
                cx.notify();
            },
        );
    }
}

impl Render for SearchPage {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        if !AppState::global(cx).read(cx).is_connected() {
            return not_connected(&m, self.shell.clone()).into_any_element();
        }
        let bg = m.surface_container_low;
        let toggle =
            |id: &'static str, label: &'static str, value: bool, cx: &mut Context<Self>, set: fn(&mut Self)| {
                Chip::filter(id, label, value).on_click(cx.listener(move |this, _, _, cx| {
                    set(this);
                    cx.notify();
                }))
            };
        page_fixed()
            .child(header(
                &m,
                "Recherche",
                Some("Texte ou regex dans les clés, valeurs et en-têtes, du plus récent au plus ancien".into()),
                vec![],
                Some(PageKind::Search),
            ))
            .child(
                card(&m)
                    .gap(px(16.))
                    .child(
                        div()
                            .flex()
                            .gap(px(12.))
                            .items_start()
                            .child(div().flex_1().child(
                                TextField::new(&self.text).label("Rechercher").leading(IconName::Search).label_bg(bg),
                            ))
                            .child(div().w(px(300.)).child(self.topic_picker.clone()))
                            .child(
                                Btn::filled("search", "Rechercher")
                                    .icon(IconName::Search)
                                    .loading(self.busy)
                                    .on_click(cx.listener(|this, _, _, cx| this.search(false, cx))),
                            ),
                    )
                    .when(!self.topics.is_empty(), |el| {
                        el.child(div().flex().flex_wrap().gap(px(8.)).children(
                            self.topics.clone().into_iter().enumerate().map(|(index, topic)| {
                                Chip::assist(("topic-chip", index), topic.clone()).icon(IconName::Hash).on_close(
                                    cx.listener(move |this, _, _, cx| {
                                        this.topics.retain(|t| *t != topic);
                                        cx.notify();
                                    }),
                                )
                            }),
                        ))
                    })
                    .child(
                        div()
                            .flex()
                            .flex_wrap()
                            .items_center()
                            .gap(px(8.))
                            .child(toggle("t-regex", "Regex", self.regex, cx, |this| this.regex = !this.regex))
                            .child(toggle("t-case", "Sensible à la casse", self.case_sensitive, cx, |this| {
                                this.case_sensitive = !this.case_sensitive
                            }))
                            .child(toggle("t-value", "Valeur", self.in_value, cx, |this| {
                                this.in_value = !this.in_value
                            }))
                            .child(toggle("t-key", "Clé", self.in_key, cx, |this| this.in_key = !this.in_key))
                            .child(toggle("t-headers", "En-têtes", self.in_headers, cx, |this| {
                                this.in_headers = !this.in_headers
                            }))
                            .child(div().flex_1())
                            .child(
                                div()
                                    .w(px(110.))
                                    .child(TextField::new(&self.partition).label("Partition").dense().label_bg(bg)),
                            )
                            .child(
                                div()
                                    .w(px(190.))
                                    .child(TextField::new(&self.from).label("Depuis").dense().label_bg(bg)),
                            )
                            .child(
                                div().w(px(190.)).child(TextField::new(&self.to).label("Jusqu'à").dense().label_bg(bg)),
                            )
                            .child(
                                div()
                                    .w(px(100.))
                                    .child(TextField::new(&self.max_results).label("Résultats").dense().label_bg(bg)),
                            ),
                    ),
            )
            .when(self.busy, |el| el.child(linear_progress("search-busy", None, &m)))
            .when_some(self.error.clone(), |el, error| el.child(banner(&m, Tone::Error, error)))
            .when(self.last_request.is_some(), |el| {
                el.child(
                    div()
                        .flex()
                        .items_center()
                        .gap(px(8.))
                        .child(pill(
                            format!("{} résultat(s)", format_count(self.found as i64)),
                            m.primary_container,
                            m.on_primary_container,
                        ))
                        .child(pill(
                            format!("{} message(s) analysé(s)", format_count(self.scanned as i64)),
                            m.surface_container_highest,
                            m.on_surface_variant,
                        ))
                        .when_some(self.notice.clone(), |el, notice| {
                            el.child(div().body_small().text_color(m.on_surface_variant).truncate().child(notice))
                        })
                        .child(div().flex_1())
                        .when(self.cursor.is_some(), |el| {
                            el.child(
                                Btn::tonal("more", "Messages plus anciens")
                                    .dense()
                                    .icon(IconName::ArrowDown)
                                    .loading(self.busy)
                                    .on_click(cx.listener(|this, _, _, cx| this.search(true, cx))),
                            )
                        }),
                )
            })
            .child(div().flex_1().min_h_0().child(self.results.clone()))
            .into_any_element()
    }
}
