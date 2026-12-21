use std::rc::Rc;

use gpui_kit::assets::IconName;
use gpui_kit::component::input::{InputEvent, InputState};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::TopicInfo;
use kafkaui_core::format::format_count;

use super::{header, not_connected, page_fixed};
use crate::shell::{PageKind, Shell};
use crate::state::{AppState, spawn_blocking};
use crate::theme::{M3, M3Ext, state_layer};
use crate::ui::dialog::{ConfirmDialog, dialog_frame};
use crate::ui::m3::{Btn, Chip, IconBtn, Tone, TypeScale, empty_state, icon, linear_progress, stat_tile};
use crate::ui::text_field::{TextField, input_state};

#[derive(Clone, Copy, PartialEq, Eq)]
enum SortBy {
    Name,
    Partitions,
    Replication,
    Messages,
}

/// Inputs of the filtered and sorted list (recomputed only when they change).
#[derive(Clone, PartialEq, Eq)]
struct ListKey {
    topics_rev: u64,
    show_internal: bool,
    query: String,
    partitions: String,
    replication: String,
    sort: SortBy,
    descending: bool,
}

struct ListCache {
    key: ListKey,
    rows: Rc<Vec<(TopicInfo, i64)>>,
    /// Visible topics, their partitions and messages (before filters).
    totals: (usize, i64, i64),
}

pub struct TopicsPage {
    shell: WeakEntity<Shell>,
    cache: Option<ListCache>,
    search: Entity<InputState>,
    partitions_filter: Entity<InputState>,
    replication_filter: Entity<InputState>,
    sort: SortBy,
    descending: bool,
    _subscriptions: Vec<Subscription>,
}

impl TopicsPage {
    pub fn new(shell: WeakEntity<Shell>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let state = AppState::global(cx);
        let search = input_state("Rechercher un topic…", "", window, cx);
        let partitions_filter = input_state("Partitions", "", window, cx);
        let replication_filter = input_state("Réplication", "", window, cx);
        let mut subscriptions = vec![cx.observe(&state, |_, _, cx| cx.notify())];
        for input in [&search, &partitions_filter, &replication_filter] {
            subscriptions.push(cx.subscribe(input, |_, _, event: &InputEvent, cx| {
                if matches!(event, InputEvent::Change) {
                    cx.notify();
                }
            }));
        }
        if state.read(cx).is_connected() && state.read(cx).topics.is_empty() && !state.read(cx).topics_loading {
            state.update(cx, |state, cx| state.refresh_topics(cx));
        }
        Self {
            shell,
            cache: None,
            search,
            partitions_filter,
            replication_filter,
            sort: SortBy::Name,
            descending: false,
            _subscriptions: subscriptions,
        }
    }

    /// The filtered and sorted topics with the totals, from the cache when
    /// nothing changed (renders happen on every hover, live update…).
    fn list(&mut self, cx: &App) -> (Rc<Vec<(TopicInfo, i64)>>, (usize, i64, i64)) {
        let state = AppState::global(cx).read(cx);
        let key = ListKey {
            topics_rev: state.topics_rev,
            show_internal: state.prefs.show_internal_topics,
            query: self.search.read(cx).value().trim().to_lowercase(),
            partitions: self.partitions_filter.read(cx).value().trim().to_string(),
            replication: self.replication_filter.read(cx).value().trim().to_string(),
            sort: self.sort,
            descending: self.descending,
        };
        if let Some(cache) = self.cache.as_ref().filter(|c| c.key == key) {
            return (cache.rows.clone(), cache.totals);
        }
        let visible: Vec<&TopicInfo> = state.topics.iter().filter(|t| key.show_internal || !t.internal).collect();
        let totals = (
            visible.len(),
            visible.iter().map(|t| t.partitions as i64).sum(),
            visible.iter().filter_map(|t| state.stats.get(&t.name)).map(|s| s.messages).sum(),
        );
        let mut topics: Vec<(TopicInfo, i64)> = visible
            .into_iter()
            .filter(|t| key.query.is_empty() || t.name.to_lowercase().contains(&key.query))
            .filter(|t| key.partitions.is_empty() || t.partitions.to_string().contains(&key.partitions))
            .filter(|t| key.replication.is_empty() || t.replication_factor.to_string().contains(&key.replication))
            .map(|t| (t.clone(), state.stats.get(&t.name).map(|s| s.messages).unwrap_or(-1)))
            .collect();
        match key.sort {
            SortBy::Name => topics.sort_by_cached_key(|t| t.0.name.to_lowercase()),
            SortBy::Partitions => topics.sort_by_key(|t| t.0.partitions),
            SortBy::Replication => topics.sort_by_key(|t| t.0.replication_factor),
            SortBy::Messages => topics.sort_by_key(|t| t.1),
        }
        if key.descending {
            topics.reverse();
        }
        let rows = Rc::new(topics);
        self.cache = Some(ListCache { key, rows: rows.clone(), totals });
        (rows, totals)
    }

    fn set_sort(&mut self, sort: SortBy, cx: &mut Context<Self>) {
        if self.sort == sort {
            self.descending = !self.descending;
        } else {
            self.sort = sort;
            self.descending = matches!(sort, SortBy::Messages);
        }
        cx.notify();
    }

    fn clear_filters(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        for input in [&self.search, &self.partitions_filter, &self.replication_filter] {
            input.update(cx, |input, cx| input.set_value("", window, cx));
        }
        cx.notify();
    }

    fn confirm_clear(&mut self, topic: String, cx: &mut Context<Self>) {
        let shell = self.shell.clone();
        let target = topic.clone();
        let dialog = cx.new(|cx| {
            ConfirmDialog::new(
                shell.clone(),
                "Vider le topic ?",
                format!(
                    "Tous les messages de « {topic} » seront supprimés définitivement (DeleteRecords). Les offsets sont conservés. Cette action est irréversible."
                ),
                "Vider",
                true,
                IconName::Eraser,
                move |_, cx| clear_topic(target.clone(), cx),
                cx,
            )
        });
        let _ = shell.update(cx, |shell, cx| shell.open_dialog(dialog, cx));
    }

    fn confirm_delete(&mut self, topic: String, cx: &mut Context<Self>) {
        let shell = self.shell.clone();
        let target = topic.clone();
        let dialog = cx.new(|cx| {
            ConfirmDialog::new(
                shell.clone(),
                "Supprimer le topic ?",
                format!("Le topic « {topic} » et tous ses messages seront supprimés du cluster. Cette action est irréversible."),
                "Supprimer",
                true,
                IconName::Trash,
                {
                    let shell = shell.clone();
                    move |_, cx| delete_topic(target.clone(), shell.clone(), cx)
                },
                cx,
            )
        });
        let _ = shell.update(cx, |shell, cx| shell.open_dialog(dialog, cx));
    }

    fn create(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let shell = self.shell.clone();
        let dialog = cx.new(|cx| CreateTopicDialog::new(shell.clone(), window, cx));
        let _ = shell.update(cx, |shell, cx| shell.open_dialog(dialog, cx));
    }

    fn render_header_cell(
        &self,
        label: &'static str,
        sort: SortBy,
        width: Option<f32>,
        m: &M3,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let active = self.sort == sort;
        let arrow = if self.descending { IconName::ArrowDown } else { IconName::ArrowUp };
        div()
            .id(label)
            .flex()
            .items_center()
            .gap(px(4.))
            .h_full()
            .px(px(16.))
            .when_some(width, |el, w| el.w(px(w)).flex_none().justify_end())
            .when(width.is_none(), |el| el.flex_1())
            .label_large()
            .text_color(if active { m.on_surface } else { m.on_surface_variant })
            .cursor_pointer()
            .hover(|s| s.text_color(m.on_surface))
            .child(label)
            .when(active, |el| el.child(icon(arrow, 14., m.primary)))
            .on_click(cx.listener(move |this, _, _, cx| this.set_sort(sort, cx)))
    }
}

fn clear_topic(topic: String, cx: &mut App) {
    let state = AppState::global(cx);
    let Some(client) = state.read(cx).client() else {
        return;
    };
    state.update(cx, |_, cx| {
        let name = topic.clone();
        spawn_blocking(
            cx,
            move || client.clear_topic(&name),
            move |state, result, cx| {
                match result {
                    Ok(()) => state.toast(format!("Topic « {topic} » vidé"), Tone::Success, cx),
                    Err(error) => state.toast(error.to_string(), Tone::Error, cx),
                }
                state.refresh_topic_stats(vec![topic], cx);
            },
        );
    });
}

fn delete_topic(topic: String, shell: WeakEntity<Shell>, cx: &mut App) {
    let state = AppState::global(cx);
    let Some(client) = state.read(cx).client() else {
        return;
    };
    state.update(cx, |_, cx| {
        let name = topic.clone();
        spawn_blocking(
            cx,
            move || client.delete_topic(&name),
            move |state, result, cx| {
                match result {
                    Ok(()) => {
                        state.toast(format!("Topic « {topic} » supprimé"), Tone::Success, cx);
                        // Stop the live tail of its detail page, if open (deferred:
                        // the shell's pages read AppState, which is being updated).
                        cx.defer(move |cx| {
                            let _ = shell.update(cx, |shell, cx| shell.forget_topic(&topic, cx));
                        });
                    }
                    Err(error) => state.toast(error.to_string(), Tone::Error, cx),
                }
                state.refresh_topics(cx);
            },
        );
    });
}

impl Render for TopicsPage {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let state = AppState::global(cx).read(cx);
        if !state.is_connected() {
            return not_connected(&m, self.shell.clone()).into_any_element();
        }
        let loading = state.topics_loading;
        let show_internal = state.prefs.show_internal_topics;
        let brokers = state.cluster.as_ref().map(|c| c.brokers.len()).unwrap_or(0);
        let (topics, (topic_count, partition_count, message_count)) = self.list(cx);
        let has_filters = [&self.search, &self.partitions_filter, &self.replication_filter]
            .iter()
            .any(|i| !i.read(cx).value().trim().is_empty());
        let shell = self.shell.clone();
        let entity = cx.entity();

        let list = if topics.is_empty() {
            empty_state(
                &m,
                IconName::Layers,
                if has_filters { "Aucun topic ne correspond" } else { "Aucun topic" },
                if has_filters {
                    "Modifiez ou effacez les filtres."
                } else {
                    "Le broker ne contient encore aucun topic. Créez-en un ou produisez un message."
                },
                None,
            )
            .into_any_element()
        } else {
            let topics = topics.clone();
            uniform_list("topics-list", topics.len(), move |range, _window, _cx| {
                range
                    .map(|index| {
                        let (topic, messages) = topics[index].clone();
                        let name = topic.name.clone();
                        let base = if index % 2 == 0 { m.surface } else { m.surface_container_lowest };
                        let open_shell = shell.clone();
                        let produce_shell = shell.clone();
                        let open_name = name.clone();
                        let produce_name = name.clone();
                        let clear_entity = entity.clone();
                        let delete_entity = entity.clone();
                        let clear_name = name.clone();
                        let delete_name = name.clone();
                        div()
                            .id(("topic-row", index))
                            .w_full()
                            .group("topic-row")
                            .flex()
                            .items_center()
                            .h(px(52.))
                            .bg(base)
                            .border_b_1()
                            .border_color(m.outline_variant.opacity(0.35))
                            .cursor_pointer()
                            .hover(move |s| s.bg(state_layer(base, m.on_surface, 0.06)))
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .gap(px(12.))
                                    .flex_1()
                                    .min_w_0()
                                    .px(px(16.))
                                    .child(
                                        div()
                                            .size(px(32.))
                                            .flex_none()
                                            .rounded(px(10.))
                                            .bg(if topic.internal {
                                                m.surface_container_highest
                                            } else {
                                                m.primary_container
                                            })
                                            .flex()
                                            .items_center()
                                            .justify_center()
                                            .child(icon(
                                                IconName::Hash,
                                                16.,
                                                if topic.internal {
                                                    m.on_surface_variant
                                                } else {
                                                    m.on_primary_container
                                                },
                                            )),
                                    )
                                    .child(div().body_large().truncate().child(name.clone()))
                                    .when(topic.internal, |el| {
                                        el.child(crate::ui::m3::pill(
                                            "interne",
                                            m.surface_container_highest,
                                            m.on_surface_variant,
                                        ))
                                    }),
                            )
                            .child(
                                div()
                                    .w(px(120.))
                                    .px(px(16.))
                                    .flex()
                                    .justify_end()
                                    .body_medium()
                                    .child(topic.partitions.to_string()),
                            )
                            .child(
                                div()
                                    .w(px(120.))
                                    .px(px(16.))
                                    .flex()
                                    .justify_end()
                                    .body_medium()
                                    .child(topic.replication_factor.to_string()),
                            )
                            .child(
                                div()
                                    .w(px(140.))
                                    .px(px(16.))
                                    .flex()
                                    .justify_end()
                                    .body_medium()
                                    .text_color(m.on_surface_variant)
                                    .child(if messages >= 0 { format_count(messages) } else { "—".into() }),
                            )
                            .child(
                                div()
                                    .w(px(176.))
                                    .flex()
                                    .justify_end()
                                    .gap(px(2.))
                                    .pr(px(8.))
                                    .opacity(0.)
                                    .group_hover("topic-row", |s| s.opacity(1.))
                                    .child(
                                        IconBtn::new(("produce", index), IconName::Send)
                                            .dense()
                                            .tooltip("Produire un message")
                                            .on_click(move |_, window, cx| {
                                                cx.stop_propagation();
                                                let topic = produce_name.clone();
                                                let _ = produce_shell.update(cx, |shell, cx| {
                                                    shell.produce(Some(topic), None, None, window, cx)
                                                });
                                            }),
                                    )
                                    .child(
                                        IconBtn::new(("clear", index), IconName::Eraser)
                                            .dense()
                                            .tooltip("Vider le topic")
                                            .on_click(move |_, _, cx| {
                                                cx.stop_propagation();
                                                let name = clear_name.clone();
                                                clear_entity.update(cx, |this, cx| this.confirm_clear(name, cx));
                                            }),
                                    )
                                    .child(
                                        IconBtn::new(("delete", index), IconName::Trash)
                                            .dense()
                                            .color(m.error)
                                            .tooltip("Supprimer le topic")
                                            .on_click(move |_, _, cx| {
                                                cx.stop_propagation();
                                                let name = delete_name.clone();
                                                delete_entity.update(cx, |this, cx| this.confirm_delete(name, cx));
                                            }),
                                    )
                                    .child(icon(IconName::ChevronRight, 18., m.on_surface_variant)),
                            )
                            .on_click(move |_, window, cx| {
                                let topic = open_name.clone();
                                let _ = open_shell.update(cx, |shell, cx| shell.open_topic(topic, window, cx));
                            })
                    })
                    .collect::<Vec<_>>()
            })
            .flex_1()
            .into_any_element()
        };

        page_fixed()
            .child(header(
                &m,
                "Topics",
                Some(format!("{topic_count} topic(s) affiché(s) sur le cluster").into()),
                vec![
                    Btn::filled("create-topic", "Créer un topic")
                        .icon(IconName::Plus)
                        .on_click(cx.listener(|this, _, window, cx| this.create(window, cx)))
                        .into_any_element(),
                    IconBtn::new("refresh", IconName::RefreshCw)
                        .tooltip("Rafraîchir")
                        .on_click(|_, _, cx| AppState::global(cx).update(cx, |state, cx| state.refresh_topics(cx)))
                        .into_any_element(),
                ],
                Some(PageKind::Topics),
            ))
            .child(
                div()
                    .flex()
                    .gap(px(12.))
                    .child(stat_tile(&m, IconName::Server, "Brokers", brokers.to_string()))
                    .child(stat_tile(&m, IconName::Layers, "Topics", format_count(topic_count as i64)))
                    .child(stat_tile(&m, IconName::LayoutGrid, "Partitions", format_count(partition_count)))
                    .child(stat_tile(&m, IconName::MessagesSquare, "Messages", format_count(message_count))),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(12.))
                    .child(
                        div().w(px(360.)).child(
                            TextField::new(&self.search).leading(IconName::Search).dense().trailing(
                                IconBtn::new("clear-search", IconName::X)
                                    .dense()
                                    .disabled(!has_filters)
                                    .on_click(cx.listener(|this, _, window, cx| this.clear_filters(window, cx))),
                            ),
                        ),
                    )
                    .child(
                        div()
                            .w(px(140.))
                            .child(TextField::new(&self.partitions_filter).dense().leading(IconName::Funnel)),
                    )
                    .child(
                        div()
                            .w(px(140.))
                            .child(TextField::new(&self.replication_filter).dense().leading(IconName::Funnel)),
                    )
                    .child(Chip::filter("internal", "Topics internes", show_internal).on_click(|_, _, cx| {
                        AppState::global(cx).update(cx, |state, cx| {
                            state.prefs.show_internal_topics = !state.prefs.show_internal_topics;
                            state.save_prefs();
                            cx.notify();
                        })
                    })),
            )
            .when(loading, |el| el.child(linear_progress("topics-loading", None, &m)))
            .child(
                div()
                    .flex()
                    .flex_col()
                    .flex_1()
                    .min_h_0()
                    .rounded(px(16.))
                    .border_1()
                    .border_color(m.outline_variant)
                    .overflow_hidden()
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .h(px(44.))
                            .bg(m.surface_container)
                            .border_b_1()
                            .border_color(m.outline_variant)
                            .child(self.render_header_cell("Nom", SortBy::Name, None, &m, cx))
                            .child(self.render_header_cell("Partitions", SortBy::Partitions, Some(120.), &m, cx))
                            .child(self.render_header_cell("Réplication", SortBy::Replication, Some(120.), &m, cx))
                            .child(self.render_header_cell("Messages", SortBy::Messages, Some(140.), &m, cx))
                            .child(div().w(px(176.))),
                    )
                    .child(list),
            )
            .into_any_element()
    }
}

struct CreateTopicDialog {
    shell: WeakEntity<Shell>,
    name: Entity<InputState>,
    partitions: Entity<InputState>,
    replication: Entity<InputState>,
    error: Option<String>,
    busy: bool,
}

impl CreateTopicDialog {
    fn new(shell: WeakEntity<Shell>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let name = input_state("mon-topic", "", window, cx);
        name.update(cx, |input, cx| input.focus(window, cx));
        Self {
            shell,
            name,
            partitions: input_state("1", "1", window, cx),
            replication: input_state("1", "1", window, cx),
            error: None,
            busy: false,
        }
    }

    fn create(&mut self, cx: &mut Context<Self>) {
        let name = self.name.read(cx).value().trim().to_string();
        let partitions = self.partitions.read(cx).value().trim().parse::<i32>();
        let replication = self.replication.read(cx).value().trim().parse::<i16>();
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')) {
            self.error = Some("Nom invalide : lettres, chiffres, « . », « _ » et « - » uniquement.".into());
            cx.notify();
            return;
        }
        let (Ok(partitions), Ok(replication)) = (partitions, replication) else {
            self.error = Some("Partitions et réplication doivent être des nombres.".into());
            cx.notify();
            return;
        };
        if partitions < 1 || replication < 1 {
            self.error = Some("Partitions et réplication doivent être ≥ 1.".into());
            cx.notify();
            return;
        }
        let Some(client) = AppState::global(cx).read(cx).client() else {
            return;
        };
        self.busy = true;
        self.error = None;
        cx.notify();
        let topic = name.clone();
        spawn_blocking(
            cx,
            move || client.create_topic(&topic, partitions, replication, &[]),
            move |this, result, cx| {
                this.busy = false;
                match result {
                    Ok(()) => {
                        let _ = this.shell.update(cx, |shell, cx| shell.close_dialog(cx));
                        AppState::global(cx).update(cx, |state, cx| {
                            state.toast(format!("Topic « {name} » créé"), Tone::Success, cx);
                            state.refresh_topics(cx);
                        });
                    }
                    Err(error) => this.error = Some(error.to_string()),
                }
                cx.notify();
            },
        );
    }
}

impl Render for CreateTopicDialog {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let shell = self.shell.clone();
        let bg = m.surface_container_high;
        dialog_frame(
            &m,
            Some(IconName::Plus),
            "Nouveau topic",
            480.,
            div()
                .flex()
                .flex_col()
                .gap(px(20.))
                .pt(px(8.))
                .child(TextField::new(&self.name).label("Nom du topic").label_bg(bg))
                .child(
                    div()
                        .flex()
                        .gap(px(12.))
                        .child(TextField::new(&self.partitions).label("Partitions").label_bg(bg))
                        .child(TextField::new(&self.replication).label("Facteur de réplication").label_bg(bg)),
                )
                .when_some(self.error.clone(), |el, error| el.child(crate::ui::m3::banner(&m, Tone::Error, error))),
            vec![
                Btn::text("cancel", "Annuler")
                    .on_click(move |_, _, cx| {
                        let _ = shell.update(cx, |shell, cx| shell.close_dialog(cx));
                    })
                    .into_any_element(),
                Btn::filled("create", "Créer")
                    .loading(self.busy)
                    .on_click(cx.listener(|this, _, _, cx| this.create(cx)))
                    .into_any_element(),
            ],
        )
    }
}
