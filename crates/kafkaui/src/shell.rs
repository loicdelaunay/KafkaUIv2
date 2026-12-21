//! Window root: title bar, navigation rail, current page, dialog layer,
//! snackbars and the update / "what's new" cards (top right, Discord style).

use std::time::Duration;

use gpui_kit::assets::IconName;
use gpui_kit::component::TitleBar;
use gpui_kit::component::text::TextView;
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::updater::ReleaseInfo;

use crate::assets::LOGO_PATH;
use crate::pages::{
    all_messages::AllMessagesPage, connect::ConnectPage, producer::ProducerPage, schemas::SchemasPage,
    search::SearchPage, settings::SettingsPage, templates::TemplatesPage, topic::TopicPage, topics::TopicsPage,
};
use crate::state::{AppState, ConnStatus, UpdateState};
use crate::theme::{M3, M3Ext, ThemePreference, state_layer};
use crate::ui::dialog::CloseDialog;
use crate::ui::m3::{Btn, IconBtn, Tone, TypeScale, icon, linear_progress, live_dot};

actions!(
    kafkaui,
    [GoConnect, GoTopics, GoMessages, GoSearch, GoProducer, GoTemplates, GoSchemas, GoSettings, ToggleTheme]
);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PageKind {
    Connect,
    Topics,
    Topic,
    Messages,
    Search,
    Producer,
    Templates,
    Schemas,
    Settings,
}

impl PageKind {
    pub fn title(self) -> &'static str {
        match self {
            Self::Connect => "Connexion",
            Self::Topics | Self::Topic => "Topics",
            Self::Messages => "Messages",
            Self::Search => "Recherche",
            Self::Producer => "Producer",
            Self::Templates => "Templates",
            Self::Schemas => "Schémas",
            Self::Settings => "Réglages",
        }
    }

    fn icon(self) -> IconName {
        match self {
            Self::Connect => IconName::Cable,
            Self::Topics | Self::Topic => IconName::Layers,
            Self::Messages => IconName::MessagesSquare,
            Self::Search => IconName::TextSearch,
            Self::Producer => IconName::Send,
            Self::Templates => IconName::Zap,
            Self::Schemas => IconName::FileCode,
            Self::Settings => IconName::Settings,
        }
    }
}

const RAIL: [PageKind; 7] = [
    PageKind::Connect,
    PageKind::Topics,
    PageKind::Messages,
    PageKind::Search,
    PageKind::Producer,
    PageKind::Templates,
    PageKind::Schemas,
];

pub struct Shell {
    pub page: PageKind,
    pub is_main: bool,
    connect: Option<Entity<ConnectPage>>,
    topics: Option<Entity<TopicsPage>>,
    topic: Option<Entity<TopicPage>>,
    messages: Option<Entity<AllMessagesPage>>,
    search: Option<Entity<SearchPage>>,
    producer: Option<Entity<ProducerPage>>,
    templates: Option<Entity<TemplatesPage>>,
    schemas: Option<Entity<SchemasPage>>,
    settings: Option<Entity<SettingsPage>>,
    /// Open dialogs, the last one on top (a dialog can open another one).
    dialogs: Vec<AnyView>,
    focus: FocusHandle,
    _subscriptions: Vec<Subscription>,
}

impl Shell {
    pub fn new(page: PageKind, is_main: bool, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let state = AppState::global(cx);
        let mut subscriptions = vec![cx.observe(&state, |_, _, cx| cx.notify())];
        subscriptions.push(cx.observe_window_appearance(window, |_, window, cx| {
            let state = AppState::global(cx);
            if state.read(cx).prefs.theme == ThemePreference::System {
                let appearance = window.appearance();
                state.update(cx, |state, cx| state.apply_theme(appearance, cx));
            }
        }));
        let mut shell = Self {
            page,
            is_main,
            connect: None,
            topics: None,
            topic: None,
            messages: None,
            search: None,
            producer: None,
            templates: None,
            schemas: None,
            settings: None,
            dialogs: Vec::new(),
            focus: cx.focus_handle(),
            _subscriptions: subscriptions,
        };
        shell.ensure_page(page, window, cx);
        shell
    }

    fn weak(cx: &Context<Self>) -> WeakEntity<Self> {
        cx.entity().downgrade()
    }

    fn ensure_page(&mut self, page: PageKind, window: &mut Window, cx: &mut Context<Self>) {
        let shell = Self::weak(cx);
        match page {
            PageKind::Connect if self.connect.is_none() => {
                self.connect = Some(cx.new(|cx| ConnectPage::new(shell, window, cx)));
            }
            PageKind::Topics if self.topics.is_none() => {
                self.topics = Some(cx.new(|cx| TopicsPage::new(shell, window, cx)));
            }
            PageKind::Messages if self.messages.is_none() => {
                self.messages = Some(cx.new(|cx| AllMessagesPage::new(shell, window, cx)));
            }
            PageKind::Search if self.search.is_none() => {
                self.search = Some(cx.new(|cx| SearchPage::new(shell, window, cx)));
            }
            PageKind::Producer if self.producer.is_none() => {
                self.producer = Some(cx.new(|cx| ProducerPage::new(shell, window, cx)));
            }
            PageKind::Templates if self.templates.is_none() => {
                self.templates = Some(cx.new(|cx| TemplatesPage::new(shell, window, cx)));
            }
            PageKind::Schemas if self.schemas.is_none() => {
                self.schemas = Some(cx.new(|cx| SchemasPage::new(shell, window, cx)));
            }
            PageKind::Settings if self.settings.is_none() => {
                self.settings = Some(cx.new(|cx| SettingsPage::new(shell, window, cx)));
            }
            PageKind::Topic if self.topic.is_none() => {
                self.page = PageKind::Topics;
                self.ensure_page(PageKind::Topics, window, cx);
            }
            _ => {}
        }
    }

    pub fn navigate(&mut self, page: PageKind, window: &mut Window, cx: &mut Context<Self>) {
        self.ensure_page(page, window, cx);
        if page != PageKind::Topic || self.topic.is_some() {
            self.page = page;
        }
        cx.notify();
    }

    /// The page shown in this window.
    pub fn current_page(&self) -> PageKind {
        self.page
    }

    /// Drops the detail page of a deleted topic (stopping its live tail).
    pub fn forget_topic(&mut self, topic: &str, cx: &mut Context<Self>) {
        if self.topic.as_ref().is_some_and(|page| page.read(cx).topic() == topic) {
            self.topic = None;
            if self.page == PageKind::Topic && self.topics.is_some() {
                self.page = PageKind::Topics;
            }
            cx.notify();
        }
    }

    /// Opens the detail page of a topic.
    pub fn open_topic(&mut self, topic: String, window: &mut Window, cx: &mut Context<Self>) {
        let reuse = self.topic.as_ref().map(|page| page.read(cx).topic() == topic).unwrap_or(false);
        if !reuse {
            let shell = Self::weak(cx);
            self.topic = Some(cx.new(|cx| TopicPage::new(shell, topic, window, cx)));
        }
        self.page = PageKind::Topic;
        cx.notify();
    }

    /// Opens the producer pre-filled with a message.
    pub fn produce(
        &mut self,
        topic: Option<String>,
        key: Option<String>,
        value: Option<String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.ensure_page(PageKind::Producer, window, cx);
        if let Some(producer) = self.producer.clone() {
            producer.update(cx, |page, cx| page.prefill(topic, key, value, window, cx));
        }
        self.page = PageKind::Producer;
        cx.notify();
    }

    /// Opens the producer with the example of a `.proto` message.
    pub fn produce_schema(&mut self, schema: String, window: &mut Window, cx: &mut Context<Self>) {
        self.ensure_page(PageKind::Producer, window, cx);
        if let Some(producer) = self.producer.clone() {
            producer.update(cx, |page, cx| page.apply_schema(schema, window, cx));
        }
        self.page = PageKind::Producer;
        cx.notify();
    }

    /// Opens a dialog on top of the open ones.
    pub fn open_dialog(&mut self, view: impl Into<AnyView>, cx: &mut Context<Self>) {
        self.dialogs.push(view.into());
        cx.notify();
    }

    /// Closes the top dialog.
    pub fn close_dialog(&mut self, cx: &mut Context<Self>) {
        self.dialogs.pop();
        cx.notify();
    }

    pub fn close_all_dialogs(&mut self, cx: &mut Context<Self>) {
        self.dialogs.clear();
        cx.notify();
    }

    /// Number of open dialogs.
    pub fn dialog_depth(&self) -> usize {
        self.dialogs.len()
    }

    pub fn open_window(page: PageKind, cx: &mut App) {
        crate::open_window(page, false, cx);
    }

    // ---------------------------------------------------------------- render

    fn render_title_bar(&self, m: &M3, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let state = AppState::global(cx).read(cx);
        let (dot, label) = match &state.status {
            ConnStatus::Connected(bootstrap) => (m.success, bootstrap.clone()),
            ConnStatus::Connecting(bootstrap) => (m.warning, format!("Connexion à {bootstrap}…")),
            ConnStatus::Failed(_) => (m.error, "Connexion échouée".to_string()),
            ConnStatus::Disconnected => (m.outline, "Non connecté".to_string()),
        };
        let update_ready = matches!(state.update, UpdateState::Available(_)) && !state.update_card_open;
        let dark = state.dark;
        let _ = window;
        TitleBar::new().child(
            div()
                .flex()
                .items_center()
                .gap(px(12.))
                .w_full()
                .pr(px(8.))
                .child(img(LOGO_PATH).size(px(20.)).rounded(px(5.)))
                .child(div().title_small().text_color(m.on_surface).child("KafkaUI"))
                .child(
                    div()
                        .id("conn-chip")
                        .flex()
                        .items_center()
                        .gap(px(8.))
                        .h(px(26.))
                        .px(px(10.))
                        .rounded_full()
                        .bg(m.surface_container_highest)
                        .label_medium()
                        .text_color(m.on_surface_variant)
                        .child(div().size(px(8.)).rounded_full().bg(dot))
                        .child(label)
                        .cursor_pointer()
                        .on_click(cx.listener(|this, _, window, cx| this.navigate(PageKind::Connect, window, cx))),
                )
                .child(div().flex_1())
                .when(update_ready, |el| {
                    el.child(
                        IconBtn::new("tb-update", IconName::CircleArrowUp)
                            .dense()
                            .color(m.success)
                            .tooltip("Mise à jour disponible")
                            .on_click(|_, _, cx| {
                                AppState::global(cx).update(cx, |state, cx| {
                                    state.update_card_open = true;
                                    cx.notify();
                                });
                            }),
                    )
                })
                .child(
                    IconBtn::new("tb-theme", if dark { IconName::Sun } else { IconName::Moon })
                        .dense()
                        .tooltip(if dark { "Thème clair" } else { "Thème sombre" })
                        .on_click(|_, window, cx| toggle_theme(window, cx)),
                ),
        )
    }

    fn render_rail(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let state = AppState::global(cx).read(cx);
        let live = state.live_tails > 0;
        let current = self.page;
        let item = |kind: PageKind, cx: &mut Context<Self>| {
            let selected = current == kind || (kind == PageKind::Topics && current == PageKind::Topic);
            let (pill_bg, fg) = if selected {
                (m.secondary_container, m.on_secondary_container)
            } else {
                (transparent_black(), m.on_surface_variant)
            };
            let hover_bg = state_layer(pill_bg, m.on_surface, 0.08);
            let badge = kind == PageKind::Messages && live;
            div()
                .id(SharedString::from(format!("rail-{kind:?}")))
                .group("rail-item")
                .flex()
                .flex_col()
                .items_center()
                .gap(px(4.))
                .w(px(80.))
                .py(px(6.))
                .cursor_pointer()
                .child(
                    div()
                        .relative()
                        .w(px(56.))
                        .h(px(32.))
                        .rounded_full()
                        .bg(pill_bg)
                        .group_hover("rail-item", move |s| s.bg(hover_bg))
                        .flex()
                        .items_center()
                        .justify_center()
                        .child(icon(kind.icon(), 22., fg))
                        .when(badge, |el| {
                            el.child(div().absolute().top(px(4.)).right(px(14.)).child(live_dot("rail-live", m.error)))
                        }),
                )
                .child(
                    div()
                        .label_medium()
                        .text_color(if selected { m.on_surface } else { m.on_surface_variant })
                        .when(selected, |el| el.font_weight(FontWeight::BOLD))
                        .child(kind.title()),
                )
                .on_click(cx.listener(move |this, _, window, cx| this.navigate(kind, window, cx)))
        };
        let items: Vec<_> = RAIL.iter().map(|kind| item(*kind, cx)).collect();
        let settings = item(PageKind::Settings, cx);
        div()
            .flex()
            .flex_col()
            .items_center()
            .w(px(88.))
            .h_full()
            .flex_none()
            .pt(px(12.))
            .pb(px(16.))
            .gap(px(4.))
            .bg(m.surface_container)
            .children(items)
            .child(div().flex_1())
            .child(settings)
    }

    /// The current page as a cached view: it is rendered again only when it
    /// (or something inside it) notifies, not on every frame of the shell
    /// (rail animations, snackbars, dialogs).
    fn render_page(&self) -> AnyElement {
        fn cached<V: Render>(page: &Option<Entity<V>>) -> Option<AnyElement> {
            page.clone().map(|p| p.cached(StyleRefinement::default().size_full()).into_any_element())
        }
        match self.page {
            PageKind::Connect => cached(&self.connect),
            PageKind::Topics => cached(&self.topics),
            PageKind::Topic => cached(&self.topic),
            PageKind::Messages => cached(&self.messages),
            PageKind::Search => cached(&self.search),
            PageKind::Producer => cached(&self.producer),
            PageKind::Templates => cached(&self.templates),
            PageKind::Schemas => cached(&self.schemas),
            PageKind::Settings => cached(&self.settings),
        }
        .unwrap_or_else(|| div().into_any_element())
    }

    fn render_snackbars(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let snacks = AppState::global(cx).read(cx).snacks.clone();
        div().absolute().bottom(px(24.)).left_0().right_0().flex().flex_col().items_center().gap(px(8.)).children(
            snacks.into_iter().map(|snack| {
                let id = snack.id;
                let tone_color = match snack.tone {
                    Tone::Error => m.error_container,
                    Tone::Warning => m.warning_container,
                    Tone::Success => m.success_container,
                    Tone::Info => m.inverse_primary,
                };
                let tone_icon = match snack.tone {
                    Tone::Error => IconName::CircleAlert,
                    Tone::Warning => IconName::TriangleAlert,
                    Tone::Success => IconName::CircleCheck,
                    Tone::Info => IconName::Info,
                };
                div()
                    .id(("snack", id as usize))
                    .occlude()
                    .flex()
                    .items_center()
                    .gap(px(12.))
                    .min_w(px(320.))
                    .max_w(px(640.))
                    .min_h(px(48.))
                    .pl(px(16.))
                    .pr(px(8.))
                    .py(px(6.))
                    .rounded(px(8.))
                    .bg(m.inverse_surface)
                    .shadow_lg()
                    .child(icon(tone_icon, 20., tone_color))
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .body_medium()
                            .text_color(m.inverse_on_surface)
                            .child(snack.text.clone()),
                    )
                    .when_some(snack.action.clone(), |el, (label, action)| {
                        el.child(
                            div()
                                .id(("snack-action", id as usize))
                                .px(px(12.))
                                .h(px(36.))
                                .flex()
                                .items_center()
                                .rounded_full()
                                .label_large()
                                .text_color(m.inverse_primary)
                                .cursor_pointer()
                                .hover(|s| s.bg(m.inverse_primary.opacity(0.08)))
                                .child(label)
                                .on_click(move |_, window, cx| action(window, cx)),
                        )
                    })
                    .child(
                        div()
                            .id(("snack-close", id as usize))
                            .size(px(32.))
                            .flex()
                            .items_center()
                            .justify_center()
                            .rounded_full()
                            .cursor_pointer()
                            .hover(|s| s.bg(m.inverse_on_surface.opacity(0.08)))
                            .child(icon(IconName::X, 18., m.inverse_on_surface))
                            .on_click(move |_, _, cx| {
                                AppState::global(cx).update(cx, |state, cx| state.dismiss_snack(id, cx));
                            }),
                    )
                    .with_animation(
                        ("snack-in", id as usize),
                        Animation::new(Duration::from_millis(220)).with_easing(ease_out_quint()),
                        |el, delta| el.opacity(delta).mt(px(12. * (1. - delta))),
                    )
            }),
        )
    }

    fn release_card(
        &self,
        m: &M3,
        id: &'static str,
        release: &ReleaseInfo,
        title: SharedString,
        subtitle: SharedString,
        footer: AnyElement,
        on_close: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
        progress: Option<Option<f32>>,
    ) -> impl IntoElement {
        let notes =
            if release.notes.trim().is_empty() { "Aucune note de version.".to_string() } else { release.notes.clone() };
        div()
            .absolute()
            .top(px(52.))
            .right(px(16.))
            .w(px(400.))
            .occlude()
            .flex()
            .flex_col()
            .rounded(px(16.))
            .bg(m.surface_container_high)
            .border_1()
            .border_color(m.outline_variant.opacity(0.6))
            .shadow_2xl()
            .overflow_hidden()
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(12.))
                    .p(px(16.))
                    .bg(m.primary_container)
                    .child(img(LOGO_PATH).size(px(44.)).rounded(px(12.)))
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .flex_1()
                            .min_w_0()
                            .child(div().title_medium().text_color(m.on_primary_container).child(title))
                            .child(div().body_small().text_color(m.on_primary_container.opacity(0.8)).child(subtitle)),
                    )
                    .child(
                        IconBtn::new(ElementId::Name(format!("{id}-close").into()), IconName::X)
                            .dense()
                            .color(m.on_primary_container)
                            .on_click(on_close),
                    ),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .px(px(16.))
                    .pt(px(12.))
                    .child(icon(IconName::Sparkles, 16., m.tertiary))
                    .child(div().label_large().text_color(m.on_surface).child("Nouveautés")),
            )
            .child(
                div()
                    .id(ElementId::Name(format!("{id}-notes").into()))
                    .max_h(px(280.))
                    .overflow_y_scroll()
                    .px(px(16.))
                    .py(px(8.))
                    .text_color(m.on_surface_variant)
                    .body_medium()
                    .child(TextView::markdown(ElementId::Name(format!("{id}-md").into()), notes)),
            )
            .when_some(progress, |el, value| {
                el.child(div().px(px(16.)).pb(px(8.)).child(linear_progress(
                    ElementId::Name(format!("{id}-progress").into()),
                    value,
                    m,
                )))
            })
            .child(div().flex().justify_end().gap(px(8.)).p(px(12.)).child(footer))
            .with_animation(
                ElementId::Name(format!("{id}-slide").into()),
                Animation::new(Duration::from_millis(320)).with_easing(ease_out_quint()),
                |el, delta| el.right(px(16. - 420. * (1. - delta))).opacity(delta),
            )
    }

    fn render_update_cards(&self, m: &M3, cx: &mut Context<Self>) -> Option<AnyElement> {
        if !self.is_main {
            return None;
        }
        let state = AppState::global(cx).read(cx);
        if let Some(release) = state.whats_new.clone() {
            return Some(
                self.release_card(
                    m,
                    "whats-new",
                    &release,
                    format!("Quoi de neuf dans la v{} ?", release.version).into(),
                    "KafkaUI a été mis à jour".into(),
                    Btn::filled("whats-new-ok", "Super !")
                        .icon(IconName::PartyPopper)
                        .on_click(|_, _, cx| {
                            AppState::global(cx).update(cx, |state, cx| {
                                state.whats_new = None;
                                cx.notify();
                            })
                        })
                        .into_any_element(),
                    |_, _, cx| {
                        AppState::global(cx).update(cx, |state, cx| {
                            state.whats_new = None;
                            cx.notify();
                        })
                    },
                    None,
                )
                .into_any_element(),
            );
        }
        if !state.update_card_open {
            return None;
        }
        let close = |_: &ClickEvent, _: &mut Window, cx: &mut App| {
            AppState::global(cx).update(cx, |state, cx| {
                state.update_card_open = false;
                cx.notify();
            })
        };
        match state.update.clone() {
            UpdateState::Available(release) => {
                let published = release
                    .published_at
                    .as_deref()
                    .and_then(|d| chrono::DateTime::parse_from_rfc3339(d).ok())
                    .map(|d| format!(" · publiée le {}", d.with_timezone(&chrono::Local).format("%d/%m/%Y")))
                    .unwrap_or_default();
                Some(
                    self.release_card(
                        m,
                        "update",
                        &release,
                        "Mise à jour disponible".into(),
                        format!("v{} → v{}{published}", kafkaui_core::APP_VERSION, release.version).into(),
                        div()
                            .flex()
                            .gap(px(8.))
                            .child(Btn::text("update-later", "Plus tard").on_click(close))
                            .child(
                                Btn::filled("update-now", "Mettre à jour et redémarrer")
                                    .icon(IconName::Download)
                                    .on_click(|_, _, cx| {
                                        AppState::global(cx).update(cx, |state, cx| state.install_update(cx))
                                    }),
                            )
                            .into_any_element(),
                        close,
                        None,
                    )
                    .into_any_element(),
                )
            }
            UpdateState::Downloading(release, fraction) => Some(
                self.release_card(
                    m,
                    "update",
                    &release,
                    "Téléchargement de la mise à jour".into(),
                    format!("v{} · {:.0} %", release.version, fraction * 100.).into(),
                    Btn::filled("update-now", "Téléchargement…").loading(true).into_any_element(),
                    close,
                    Some(Some(fraction)),
                )
                .into_any_element(),
            ),
            UpdateState::Installing(release) => Some(
                self.release_card(
                    m,
                    "update",
                    &release,
                    "Installation…".into(),
                    "KafkaUI va redémarrer".into(),
                    Btn::filled("update-now", "Redémarrage…").loading(true).into_any_element(),
                    close,
                    Some(None),
                )
                .into_any_element(),
            ),
            _ => None,
        }
    }
}

pub fn toggle_theme(window: &mut Window, cx: &mut App) {
    let state = AppState::global(cx);
    let dark = state.read(cx).dark;
    let seed = state.read(cx).prefs.seed;
    let preference = if dark { ThemePreference::Light } else { ThemePreference::Dark };
    state.update(cx, |state, cx| state.set_theme(preference, seed, window, cx));
}

impl Render for Shell {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let dialogs = self.dialogs.clone();
        let show_snacks = self.is_main || window.is_window_active();
        div()
            .id("shell")
            .track_focus(&self.focus)
            .key_context("Shell")
            .on_action(cx.listener(|this, _: &GoConnect, w, cx| this.navigate(PageKind::Connect, w, cx)))
            .on_action(cx.listener(|this, _: &GoTopics, w, cx| this.navigate(PageKind::Topics, w, cx)))
            .on_action(cx.listener(|this, _: &GoMessages, w, cx| this.navigate(PageKind::Messages, w, cx)))
            .on_action(cx.listener(|this, _: &GoSearch, w, cx| this.navigate(PageKind::Search, w, cx)))
            .on_action(cx.listener(|this, _: &GoProducer, w, cx| this.navigate(PageKind::Producer, w, cx)))
            .on_action(cx.listener(|this, _: &GoTemplates, w, cx| this.navigate(PageKind::Templates, w, cx)))
            .on_action(cx.listener(|this, _: &GoSchemas, w, cx| this.navigate(PageKind::Schemas, w, cx)))
            .on_action(cx.listener(|this, _: &GoSettings, w, cx| this.navigate(PageKind::Settings, w, cx)))
            .on_action(|_: &ToggleTheme, window, cx| toggle_theme(window, cx))
            .on_action(cx.listener(|this, _: &CloseDialog, _, cx| this.close_dialog(cx)))
            .relative()
            .size_full()
            .flex()
            .flex_col()
            .bg(m.surface_container)
            .text_color(m.on_surface)
            .font_family("Segoe UI")
            .child(self.render_title_bar(&m, window, cx))
            .child(
                div().flex().flex_1().min_h_0().child(self.render_rail(&m, cx)).child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .h_full()
                        .bg(m.surface)
                        .rounded_tl(px(24.))
                        .overflow_hidden()
                        .child(self.render_page()),
                ),
            )
            .children(dialogs.into_iter().enumerate().map(|(index, dialog)| {
                div()
                    .id(("dialog-scrim", index))
                    .absolute()
                    .inset_0()
                    .occlude()
                    .bg(m.scrim.opacity(if index == 0 { 0.4 } else { 0.25 }))
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(dialog)
                    .with_animation(
                        ("dialog-in", index),
                        Animation::new(Duration::from_millis(160)).with_easing(ease_out_quint()),
                        |el, delta| el.opacity(delta),
                    )
            }))
            .children(self.render_update_cards(&m, cx))
            .when(show_snacks, |el| el.child(self.render_snackbars(&m, cx)))
    }
}
