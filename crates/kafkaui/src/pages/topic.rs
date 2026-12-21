use gpui_kit::assets::IconName;
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::TopicOverview;
use kafkaui_core::format::{format_count, format_timestamp};

use super::{not_connected, page_fixed};
use crate::shell::{PageKind, Shell};
use crate::state::{AppState, spawn_blocking};
use crate::theme::{M3, M3Ext};
use crate::ui::dialog::ConfirmDialog;
use crate::ui::m3::{Btn, IconBtn, Tone, TypeScale, banner, icon, linear_progress, pill};
use crate::ui::messages::{MessageView, ViewMode};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tab {
    Messages,
    Partitions,
}

pub struct TopicPage {
    shell: WeakEntity<Shell>,
    topic: String,
    tab: Tab,
    messages: Entity<MessageView>,
    overview: Option<TopicOverview>,
    overview_loading: bool,
    overview_error: Option<String>,
    _subscriptions: Vec<Subscription>,
}

impl TopicPage {
    pub fn new(shell: WeakEntity<Shell>, topic: String, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let messages = cx.new(|cx| MessageView::new(shell.clone(), ViewMode::Topic(topic.clone()), window, cx));
        let state = AppState::global(cx);
        let auto_live = state.read(cx).prefs.auto_live;
        // Default behaviour (as the original app): load the last N, then go live.
        messages.update(cx, |view, cx| {
            view.load(window, cx);
            if auto_live {
                view.start_live(cx);
            }
        });
        let subscriptions =
            vec![cx.observe(&state, |_, _, cx| cx.notify()), cx.observe(&messages, |_, _, cx| cx.notify())];
        Self {
            shell,
            topic,
            tab: Tab::Messages,
            messages,
            overview: None,
            overview_loading: false,
            overview_error: None,
            _subscriptions: subscriptions,
        }
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    fn load_overview(&mut self, cx: &mut Context<Self>) {
        let Some(client) = AppState::global(cx).read(cx).client() else {
            return;
        };
        self.overview_loading = true;
        cx.notify();
        let topic = self.topic.clone();
        spawn_blocking(
            cx,
            move || client.topic_overview(&topic),
            |this, result, cx| {
                this.overview_loading = false;
                match result {
                    Ok(overview) => {
                        // Keep the topic header / topics list counters in sync.
                        let total = overview.total_messages();
                        let name = overview.topic.clone();
                        AppState::global(cx).update(cx, |state, cx| {
                            if let Some(stats) = state.stats.get_mut(&name) {
                                stats.messages = total;
                                cx.notify();
                            }
                        });
                        this.overview = Some(overview);
                        this.overview_error = None;
                    }
                    Err(error) => this.overview_error = Some(error.to_string()),
                }
                cx.notify();
            },
        );
    }

    fn set_tab(&mut self, tab: Tab, cx: &mut Context<Self>) {
        self.tab = tab;
        if tab == Tab::Partitions && self.overview.is_none() && !self.overview_loading {
            self.load_overview(cx);
        }
        cx.notify();
    }

    fn confirm(&mut self, delete: bool, cx: &mut Context<Self>) {
        let shell = self.shell.clone();
        let topic = self.topic.clone();
        let page = cx.entity().downgrade();
        let dialog = cx.new(|cx| {
            let (title, message, label, icon_name) = if delete {
                (
                    "Supprimer le topic ?",
                    format!("Le topic « {topic} » et tous ses messages seront supprimés. Action irréversible."),
                    "Supprimer",
                    IconName::Trash,
                )
            } else {
                (
                    "Vider le topic ?",
                    format!("Tous les messages de « {topic} » seront supprimés définitivement. Action irréversible."),
                    "Vider",
                    IconName::Eraser,
                )
            };
            let topic = topic.clone();
            let shell_after = shell.clone();
            ConfirmDialog::new(
                shell.clone(),
                title,
                message,
                label,
                true,
                icon_name,
                move |window, cx| {
                    let state = AppState::global(cx);
                    let Some(client) = state.read(cx).client() else {
                        return;
                    };
                    let name = topic.clone();
                    let name_after = topic.clone();
                    let name_stats = topic.clone();
                    let page = page.clone();
                    let shell_after = shell_after.clone();
                    let window_handle = window.window_handle();
                    state.update(cx, |_, cx| {
                        spawn_blocking(
                            cx,
                            move || if delete { client.delete_topic(&name) } else { client.clear_topic(&name) },
                            move |state, result, cx| {
                                match result {
                                    Ok(()) => {
                                        state.toast(
                                            if delete { "Topic supprimé" } else { "Topic vidé" },
                                            Tone::Success,
                                            cx,
                                        );
                                        // The pages read AppState: update them once this
                                        // AppState update is over (reading it now panics).
                                        cx.defer(move |cx| {
                                            if delete {
                                                let _ = window_handle.update(cx, |_, window, cx| {
                                                    let _ = shell_after.update(cx, |shell, cx| {
                                                        shell.forget_topic(&name_after, cx);
                                                        shell.navigate(PageKind::Topics, window, cx)
                                                    });
                                                });
                                            } else {
                                                let _ = page.update(cx, |page, cx| {
                                                    page.messages.update(cx, |view, cx| view.clear(cx));
                                                    page.overview = None;
                                                    if page.tab == Tab::Partitions {
                                                        page.load_overview(cx);
                                                    }
                                                });
                                            }
                                        });
                                    }
                                    Err(error) => state.toast(error.to_string(), Tone::Error, cx),
                                }
                                if delete {
                                    state.refresh_topics(cx);
                                } else {
                                    state.refresh_topic_stats(vec![name_stats], cx);
                                }
                            },
                        );
                    });
                },
                cx,
            )
        });
        let _ = self.shell.update(cx, |shell, cx| shell.open_dialog(dialog, cx));
    }

    fn render_tabs(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let tab = |id: &'static str, label: &'static str, icon_name: IconName, value: Tab, cx: &mut Context<Self>| {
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
                .on_click(cx.listener(move |this, _, _, cx| this.set_tab(value, cx)))
        };
        div()
            .flex()
            .border_b_1()
            .border_color(m.outline_variant)
            .child(tab("tab-messages", "Messages", IconName::MessagesSquare, Tab::Messages, cx))
            .child(tab("tab-partitions", "Partitions", IconName::LayoutGrid, Tab::Partitions, cx))
    }

    fn render_partitions(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let header_cell = |label: &'static str, width: f32| {
            div().w(px(width)).flex_none().px(px(12.)).label_large().text_color(m.on_surface_variant).child(label)
        };
        let cell = |value: String, width: f32| {
            div().w(px(width)).flex_none().px(px(12.)).truncate().body_medium().child(value)
        };
        div()
            .flex()
            .flex_col()
            .gap(px(12.))
            .flex_1()
            .min_h_0()
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .when_some(self.overview.as_ref(), |el, overview| {
                        el.child(pill(
                            format!("{} messages au total", format_count(overview.total_messages())),
                            m.primary_container,
                            m.on_primary_container,
                        ))
                    })
                    .child(div().flex_1())
                    .child(
                        Btn::tonal("reload-overview", "Actualiser")
                            .dense()
                            .icon(IconName::RefreshCw)
                            .loading(self.overview_loading)
                            .on_click(cx.listener(|this, _, _, cx| this.load_overview(cx))),
                    ),
            )
            .when(self.overview_loading, |el| el.child(linear_progress("overview-loading", None, m)))
            .when_some(self.overview_error.clone(), |el, error| el.child(banner(m, Tone::Error, error)))
            .child(
                div()
                    .id("partitions-table")
                    .flex()
                    .flex_col()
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
                            .child(header_cell("Partition", 100.))
                            .child(header_cell("Leader", 90.))
                            .child(header_cell("Réplicas", 120.))
                            .child(header_cell("ISR", 120.))
                            .child(header_cell("Offset bas", 120.))
                            .child(header_cell("Offset haut", 120.))
                            .child(header_cell("Messages", 120.))
                            .child(header_cell("Premier message", 230.))
                            .child(header_cell("Dernier message", 230.)),
                    )
                    .children(self.overview.iter().flat_map(|o| o.partitions.iter()).enumerate().map(|(index, p)| {
                        let under_replicated = p.isr.len() < p.replicas.len();
                        div()
                            .flex()
                            .items_center()
                            .h(px(44.))
                            .bg(if index % 2 == 0 { m.surface } else { m.surface_container_lowest })
                            .border_t_1()
                            .border_color(m.outline_variant.opacity(0.35))
                            .child(cell(p.partition.to_string(), 100.))
                            .child(cell(p.leader.to_string(), 90.))
                            .child(cell(format!("{:?}", p.replicas), 120.))
                            .child(
                                cell(format!("{:?}", p.isr), 120.).when(under_replicated, |el| el.text_color(m.error)),
                            )
                            .child(cell(format_count(p.low), 120.))
                            .child(cell(format_count(p.high), 120.))
                            .child(cell(format_count((p.high - p.low).max(0)), 120.))
                            .child(cell(p.first_timestamp.map(format_timestamp).unwrap_or_else(|| "—".into()), 230.))
                            .child(cell(p.last_timestamp.map(format_timestamp).unwrap_or_else(|| "—".into()), 230.))
                    })),
            )
    }
}

impl Render for TopicPage {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let state = AppState::global(cx).read(cx);
        if !state.is_connected() {
            return not_connected(&m, self.shell.clone()).into_any_element();
        }
        let info = state.topics.iter().find(|t| t.name == self.topic).cloned();
        let messages = state.stats.get(&self.topic).map(|s| s.messages);
        let shell = self.shell.clone();
        let produce_shell = self.shell.clone();
        let topic = self.topic.clone();
        page_fixed()
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(12.))
                    .child(IconBtn::new("back", IconName::ArrowLeft).tooltip("Retour aux topics").on_click(
                        move |_, window, cx| {
                            let _ = shell.update(cx, |shell, cx| shell.navigate(PageKind::Topics, window, cx));
                        },
                    ))
                    .child(
                        div()
                            .size(px(40.))
                            .rounded(px(12.))
                            .bg(m.primary_container)
                            .flex()
                            .items_center()
                            .justify_center()
                            .child(icon(IconName::Hash, 20., m.on_primary_container)),
                    )
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .flex_1()
                            .min_w_0()
                            .child(div().headline_small().truncate().child(self.topic.clone()))
                            .child(
                                div()
                                    .flex()
                                    .gap(px(6.))
                                    .when_some(info.clone(), |el, info| {
                                        el.child(pill(
                                            format!("{} partition(s)", info.partitions),
                                            m.secondary_container,
                                            m.on_secondary_container,
                                        ))
                                        .child(pill(
                                            format!("RF {}", info.replication_factor),
                                            m.secondary_container,
                                            m.on_secondary_container,
                                        ))
                                    })
                                    .when_some(messages, |el, count| {
                                        el.child(pill(
                                            format!("{} messages", format_count(count)),
                                            m.tertiary_container,
                                            m.on_tertiary_container,
                                        ))
                                    }),
                            ),
                    )
                    .child(Btn::tonal("produce", "Produire").icon(IconName::Send).on_click(move |_, window, cx| {
                        let topic = topic.clone();
                        let _ =
                            produce_shell.update(cx, |shell, cx| shell.produce(Some(topic), None, None, window, cx));
                    }))
                    .child(
                        IconBtn::new("clear-topic", IconName::Eraser)
                            .tooltip("Vider le topic")
                            .on_click(cx.listener(|this, _, _, cx| this.confirm(false, cx))),
                    )
                    .child(
                        IconBtn::new("delete-topic", IconName::Trash)
                            .color(m.error)
                            .tooltip("Supprimer le topic")
                            .on_click(cx.listener(|this, _, _, cx| this.confirm(true, cx))),
                    ),
            )
            .child(self.render_tabs(&m, cx))
            .child(div().flex_1().min_h_0().flex().flex_col().child(match self.tab {
                Tab::Messages => self.messages.clone().into_any_element(),
                Tab::Partitions => self.render_partitions(&m, cx).into_any_element(),
            }))
            .into_any_element()
    }
}
