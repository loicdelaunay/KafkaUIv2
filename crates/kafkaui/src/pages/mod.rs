pub mod all_messages;
pub mod connect;
pub mod producer;
pub mod schemas;
pub mod search;
pub mod settings;
pub mod templates;
pub mod topic;
pub mod topics;

use gpui_kit::assets::IconName;
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;

use crate::shell::{PageKind, Shell};
use crate::theme::M3;
use crate::ui::m3::{Btn, IconBtn, TypeScale, empty_state};

/// Scrollable page body with standard paddings.
pub fn page(id: &'static str) -> Stateful<Div> {
    div().id(id).size_full().flex().flex_col().gap(px(16.)).px(px(28.)).py(px(20.)).overflow_y_scroll()
}

/// Non scrolling page body (pages with their own virtual lists).
pub fn page_fixed() -> Div {
    div().size_full().flex().flex_col().gap(px(16.)).px(px(28.)).py(px(20.))
}

/// Header row: title, subtitle, trailing actions and "open in a new window".
pub fn header(
    m: &M3,
    title: impl Into<SharedString>,
    subtitle: Option<SharedString>,
    actions: Vec<AnyElement>,
    window_page: Option<PageKind>,
) -> Div {
    div()
        .flex()
        .items_center()
        .gap(px(8.))
        .min_h(px(48.))
        .child(
            div()
                .flex()
                .flex_col()
                .flex_1()
                .min_w_0()
                .child(div().headline_small().text_color(m.on_surface).truncate().child(title.into()))
                .when_some(subtitle, |el, text| {
                    el.child(div().body_medium().text_color(m.on_surface_variant).truncate().child(text))
                }),
        )
        .children(actions)
        .when_some(window_page, |el, page| {
            el.child(
                IconBtn::new("open-window", IconName::ExternalLink)
                    .tooltip("Ouvrir dans une nouvelle fenêtre")
                    .on_click(move |_, _, cx| Shell::open_window(page, cx)),
            )
        })
}

/// Placeholder shown by pages that need a connection.
pub fn not_connected(m: &M3, shell: WeakEntity<Shell>) -> Div {
    empty_state(
        m,
        IconName::Unplug,
        "Non connecté",
        "Connectez-vous à un broker Kafka pour accéder à cette page.",
        Some(
            Btn::filled("go-connect", "Se connecter")
                .icon(IconName::Cable)
                .on_click(move |_, window, cx| {
                    let _ = shell.update(cx, |shell, cx| shell.navigate(PageKind::Connect, window, cx));
                })
                .into_any_element(),
        ),
    )
}
