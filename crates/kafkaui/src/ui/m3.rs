#![allow(dead_code)]
//! Material Design 3 components built on GPUI: buttons, icon buttons, FAB,
//! chips, switch, checkbox, segmented buttons, progress indicators, cards,
//! badges and the type scale.

use std::rc::Rc;
use std::time::Duration;

use gpui_kit::assets::IconName;
use gpui_kit::component::spinner::Spinner;
use gpui_kit::component::tooltip::Tooltip;
use gpui_kit::component::{Icon, Sizable as _};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;

use crate::theme::{M3, M3Ext, state_layer};

pub type ClickHandler = Rc<dyn Fn(&ClickEvent, &mut Window, &mut App)>;

/// Child element id derived from a parent id.
pub fn sub_id(base: &ElementId, suffix: impl std::fmt::Display) -> ElementId {
    ElementId::Name(format!("{base:?}-{suffix}").into())
}
pub type ToggleHandler = Rc<dyn Fn(&bool, &mut Window, &mut App)>;
pub type IndexHandler = Rc<dyn Fn(&usize, &mut Window, &mut App)>;

// ------------------------------------------------------------------ type scale

pub trait TypeScale: Styled + Sized {
    fn headline_medium(self) -> Self {
        self.text_size(px(28.)).line_height(px(36.))
    }
    fn headline_small(self) -> Self {
        self.text_size(px(24.)).line_height(px(32.))
    }
    fn title_large(self) -> Self {
        self.text_size(px(22.)).line_height(px(28.))
    }
    fn title_medium(self) -> Self {
        self.text_size(px(16.)).line_height(px(24.)).font_weight(FontWeight::MEDIUM)
    }
    fn title_small(self) -> Self {
        self.text_size(px(14.)).line_height(px(20.)).font_weight(FontWeight::MEDIUM)
    }
    fn body_large(self) -> Self {
        self.text_size(px(16.)).line_height(px(24.))
    }
    fn body_medium(self) -> Self {
        self.text_size(px(14.)).line_height(px(20.))
    }
    fn body_small(self) -> Self {
        self.text_size(px(12.)).line_height(px(16.))
    }
    fn label_large(self) -> Self {
        self.text_size(px(14.)).line_height(px(20.)).font_weight(FontWeight::MEDIUM)
    }
    fn label_medium(self) -> Self {
        self.text_size(px(12.)).line_height(px(16.)).font_weight(FontWeight::MEDIUM)
    }
    fn label_small(self) -> Self {
        self.text_size(px(11.)).line_height(px(16.)).font_weight(FontWeight::MEDIUM)
    }
}

impl<T: Styled> TypeScale for T {}

pub fn icon(name: IconName, size: f32, color: Hsla) -> Icon {
    Icon::new(name).w(px(size)).h(px(size)).flex_none().text_color(color)
}

pub fn tooltip_fn(text: SharedString) -> impl Fn(&mut Window, &mut App) -> AnyView + 'static {
    move |window, cx| Tooltip::new(text.clone()).build(window, cx)
}

// ---------------------------------------------------------------- buttons

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum BtnKind {
    Filled,
    Tonal,
    Outlined,
    Text,
    Elevated,
    Danger,
    DangerText,
}

#[derive(IntoElement)]
pub struct Btn {
    id: ElementId,
    label: SharedString,
    kind: BtnKind,
    icon: Option<IconName>,
    disabled: bool,
    loading: bool,
    dense: bool,
    tooltip: Option<SharedString>,
    on_click: Option<ClickHandler>,
}

impl Btn {
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>, kind: BtnKind) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            kind,
            icon: None,
            disabled: false,
            loading: false,
            dense: false,
            tooltip: None,
            on_click: None,
        }
    }
    pub fn filled(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self::new(id, label, BtnKind::Filled)
    }
    pub fn tonal(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self::new(id, label, BtnKind::Tonal)
    }
    pub fn outlined(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self::new(id, label, BtnKind::Outlined)
    }
    pub fn text(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self::new(id, label, BtnKind::Text)
    }
    pub fn elevated(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self::new(id, label, BtnKind::Elevated)
    }
    pub fn danger(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self::new(id, label, BtnKind::Danger)
    }
    pub fn danger_text(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self::new(id, label, BtnKind::DangerText)
    }
    pub fn icon(mut self, icon: IconName) -> Self {
        self.icon = Some(icon);
        self
    }
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }
    pub fn loading(mut self, loading: bool) -> Self {
        self.loading = loading;
        self
    }
    pub fn dense(mut self) -> Self {
        self.dense = true;
        self
    }
    pub fn tooltip(mut self, tooltip: impl Into<SharedString>) -> Self {
        self.tooltip = Some(tooltip.into());
        self
    }
    pub fn on_click(mut self, f: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static) -> Self {
        self.on_click = Some(Rc::new(f));
        self
    }
}

impl RenderOnce for Btn {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let m = *cx.m3();
        let none = transparent_black();
        let (mut bg, mut fg, mut border, shadow) = match self.kind {
            BtnKind::Filled => (m.primary, m.on_primary, None, false),
            BtnKind::Tonal => (m.secondary_container, m.on_secondary_container, None, false),
            BtnKind::Outlined => (none, m.primary, Some(m.outline_variant), false),
            BtnKind::Text => (none, m.primary, None, false),
            BtnKind::Elevated => (m.surface_container_low, m.primary, None, true),
            BtnKind::Danger => (m.error, m.on_error, None, false),
            BtnKind::DangerText => (none, m.error, None, false),
        };
        if self.disabled {
            if bg.a > 0. {
                bg = m.on_surface.opacity(0.12);
            }
            fg = m.on_surface.opacity(0.38);
            border = border.map(|_| m.on_surface.opacity(0.12));
        }
        let hover = if bg.a > 0. { state_layer(bg, fg, 0.08) } else { fg.opacity(0.08) };
        let press = if bg.a > 0. { state_layer(bg, fg, 0.12) } else { fg.opacity(0.12) };
        let is_text = matches!(self.kind, BtnKind::Text | BtnKind::DangerText);
        let height = if self.dense { 32. } else { 40. };
        let has_leading = self.icon.is_some() || self.loading;
        let (pl, pr) = match (is_text, self.dense, has_leading) {
            (true, _, true) => (12., 16.),
            (true, _, false) => (12., 12.),
            (false, true, true) => (12., 16.),
            (false, true, false) => (16., 16.),
            (false, false, true) => (16., 24.),
            (false, false, false) => (24., 24.),
        };
        let interactive = !self.disabled && !self.loading && self.on_click.is_some();
        div()
            .id(self.id)
            .flex()
            .flex_none()
            .items_center()
            .justify_center()
            .gap(px(8.))
            .h(px(height))
            .pl(px(pl))
            .pr(px(pr))
            .rounded_full()
            .bg(bg)
            .text_color(fg)
            .label_large()
            .whitespace_nowrap()
            .when_some(border, |el, color| el.border_1().border_color(color))
            .when(shadow && !self.disabled, |el| el.shadow_sm())
            .when(self.loading, |el| el.child(Spinner::new().color(fg).small()))
            .when_some(self.icon.filter(|_| !self.loading), |el, name| el.child(icon(name, 18., fg)))
            .child(self.label)
            .when(interactive, |el| {
                let handler = self.on_click.clone().unwrap();
                el.cursor_pointer()
                    .hover(move |s| s.bg(hover))
                    .active(move |s| s.bg(press))
                    .on_click(move |event, window, cx| handler(event, window, cx))
            })
            .when_some(self.tooltip, |el, text| el.tooltip(tooltip_fn(text)))
    }
}

// ----------------------------------------------------------- icon buttons

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum IconKind {
    Standard,
    Filled,
    Tonal,
    Outlined,
}

#[derive(IntoElement)]
pub struct IconBtn {
    id: ElementId,
    icon: IconName,
    kind: IconKind,
    selected: bool,
    disabled: bool,
    dense: bool,
    color: Option<Hsla>,
    tooltip: Option<SharedString>,
    on_click: Option<ClickHandler>,
}

impl IconBtn {
    pub fn new(id: impl Into<ElementId>, icon: IconName) -> Self {
        Self {
            id: id.into(),
            icon,
            kind: IconKind::Standard,
            selected: false,
            disabled: false,
            dense: false,
            color: None,
            tooltip: None,
            on_click: None,
        }
    }
    pub fn kind(mut self, kind: IconKind) -> Self {
        self.kind = kind;
        self
    }
    pub fn filled(self) -> Self {
        self.kind(IconKind::Filled)
    }
    pub fn tonal(self) -> Self {
        self.kind(IconKind::Tonal)
    }
    pub fn outlined(self) -> Self {
        self.kind(IconKind::Outlined)
    }
    pub fn selected(mut self, selected: bool) -> Self {
        self.selected = selected;
        self
    }
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }
    pub fn dense(mut self) -> Self {
        self.dense = true;
        self
    }
    pub fn color(mut self, color: Hsla) -> Self {
        self.color = Some(color);
        self
    }
    pub fn tooltip(mut self, tooltip: impl Into<SharedString>) -> Self {
        self.tooltip = Some(tooltip.into());
        self
    }
    pub fn on_click(mut self, f: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static) -> Self {
        self.on_click = Some(Rc::new(f));
        self
    }
}

impl RenderOnce for IconBtn {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let m = *cx.m3();
        let none = transparent_black();
        let (mut bg, mut fg, mut border) = match (self.kind, self.selected) {
            (IconKind::Standard, false) => (none, m.on_surface_variant, None),
            (IconKind::Standard, true) => (none, m.primary, None),
            (IconKind::Filled, _) => (m.primary, m.on_primary, None),
            (IconKind::Tonal, false) => (m.secondary_container, m.on_secondary_container, None),
            (IconKind::Tonal, true) => (m.secondary, m.on_secondary, None),
            (IconKind::Outlined, false) => (none, m.on_surface_variant, Some(m.outline_variant)),
            (IconKind::Outlined, true) => (m.inverse_surface, m.inverse_on_surface, None),
        };
        if let Some(color) = self.color {
            fg = color;
        }
        if self.disabled {
            if bg.a > 0. {
                bg = m.on_surface.opacity(0.12);
            }
            fg = m.on_surface.opacity(0.38);
            border = border.map(|_| m.on_surface.opacity(0.12));
        }
        let hover = if bg.a > 0. { state_layer(bg, fg, 0.08) } else { fg.opacity(0.08) };
        let press = if bg.a > 0. { state_layer(bg, fg, 0.12) } else { fg.opacity(0.12) };
        let size = if self.dense { 32. } else { 40. };
        let interactive = !self.disabled && self.on_click.is_some();
        div()
            .id(self.id)
            .flex()
            .flex_none()
            .items_center()
            .justify_center()
            .size(px(size))
            .rounded_full()
            .bg(bg)
            .when_some(border, |el, color| el.border_1().border_color(color))
            .child(icon(self.icon, if self.dense { 18. } else { 20. }, fg))
            .when(interactive, |el| {
                let handler = self.on_click.clone().unwrap();
                el.cursor_pointer()
                    .hover(move |s| s.bg(hover))
                    .active(move |s| s.bg(press))
                    .on_click(move |event, window, cx| handler(event, window, cx))
            })
            .when_some(self.tooltip, |el, text| el.tooltip(tooltip_fn(text)))
    }
}

// --------------------------------------------------------------------- FAB

#[derive(IntoElement)]
pub struct Fab {
    id: ElementId,
    icon: IconName,
    label: Option<SharedString>,
    on_click: Option<ClickHandler>,
    disabled: bool,
}

impl Fab {
    pub fn new(id: impl Into<ElementId>, icon: IconName) -> Self {
        Self { id: id.into(), icon, label: None, on_click: None, disabled: false }
    }
    pub fn label(mut self, label: impl Into<SharedString>) -> Self {
        self.label = Some(label.into());
        self
    }
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }
    pub fn on_click(mut self, f: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static) -> Self {
        self.on_click = Some(Rc::new(f));
        self
    }
}

impl RenderOnce for Fab {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let m = *cx.m3();
        let (bg, fg) = if self.disabled {
            (m.on_surface.opacity(0.12), m.on_surface.opacity(0.38))
        } else {
            (m.primary_container, m.on_primary_container)
        };
        let hover = state_layer(bg, fg, 0.08);
        let press = state_layer(bg, fg, 0.12);
        let extended = self.label.is_some();
        div()
            .id(self.id)
            .flex()
            .flex_none()
            .items_center()
            .justify_center()
            .gap(px(12.))
            .h(px(56.))
            .when(extended, |el| el.pl(px(16.)).pr(px(20.)))
            .when(!extended, |el| el.w(px(56.)))
            .rounded(px(16.))
            .bg(bg)
            .text_color(fg)
            .label_large()
            .when(!self.disabled, |el| el.shadow_lg())
            .child(icon(self.icon, 24., fg))
            .when_some(self.label, |el, label| el.child(label))
            .when(!self.disabled && self.on_click.is_some(), |el| {
                let handler = self.on_click.clone().unwrap();
                el.cursor_pointer()
                    .hover(move |s| s.bg(hover))
                    .active(move |s| s.bg(press))
                    .on_click(move |event, window, cx| handler(event, window, cx))
            })
    }
}

// -------------------------------------------------------------------- chips

#[derive(IntoElement)]
pub struct Chip {
    id: ElementId,
    label: SharedString,
    icon: Option<IconName>,
    selected: bool,
    filter: bool,
    disabled: bool,
    on_click: Option<ClickHandler>,
    on_close: Option<ClickHandler>,
    tooltip: Option<SharedString>,
}

impl Chip {
    /// Assist chip (action).
    pub fn assist(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            icon: None,
            selected: false,
            filter: false,
            disabled: false,
            on_click: None,
            on_close: None,
            tooltip: None,
        }
    }
    /// Filter chip (toggle with a check mark).
    pub fn filter(id: impl Into<ElementId>, label: impl Into<SharedString>, selected: bool) -> Self {
        let mut chip = Self::assist(id, label);
        chip.filter = true;
        chip.selected = selected;
        chip
    }
    pub fn icon(mut self, icon: IconName) -> Self {
        self.icon = Some(icon);
        self
    }
    pub fn selected(mut self, selected: bool) -> Self {
        self.selected = selected;
        self
    }
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }
    pub fn tooltip(mut self, tooltip: impl Into<SharedString>) -> Self {
        self.tooltip = Some(tooltip.into());
        self
    }
    pub fn on_click(mut self, f: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static) -> Self {
        self.on_click = Some(Rc::new(f));
        self
    }
    pub fn on_close(mut self, f: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static) -> Self {
        self.on_close = Some(Rc::new(f));
        self
    }
}

impl RenderOnce for Chip {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let m = *cx.m3();
        let (bg, fg, border) = if self.disabled {
            (transparent_black(), m.on_surface.opacity(0.38), Some(m.on_surface.opacity(0.12)))
        } else if self.selected {
            (m.secondary_container, m.on_secondary_container, None)
        } else {
            (transparent_black(), m.on_surface_variant, Some(m.outline_variant))
        };
        let icon_color = if self.selected || self.disabled { fg } else { m.primary };
        let hover = if bg.a > 0. { state_layer(bg, fg, 0.08) } else { fg.opacity(0.08) };
        let leading = if self.filter && self.selected { Some(IconName::Check) } else { self.icon };
        let interactive = !self.disabled && self.on_click.is_some();
        let close_id = sub_id(&self.id, "close");
        div()
            .id(self.id)
            .flex()
            .flex_none()
            .items_center()
            .gap(px(8.))
            .h(px(32.))
            .pl(px(if leading.is_some() { 8. } else { 16. }))
            .pr(px(if self.on_close.is_some() { 8. } else { 16. }))
            .rounded(px(8.))
            .bg(bg)
            .text_color(fg)
            .label_large()
            .whitespace_nowrap()
            .when_some(border, |el, color| el.border_1().border_color(color))
            .when_some(leading, |el, name| el.child(icon(name, 18., icon_color)))
            .child(self.label)
            .when_some(self.on_close, |el, handler| {
                el.child(
                    div()
                        .id(close_id)
                        .size(px(18.))
                        .rounded_full()
                        .flex()
                        .items_center()
                        .justify_center()
                        .cursor_pointer()
                        .hover(|s| s.bg(fg.opacity(0.12)))
                        .child(icon(IconName::X, 14., fg))
                        .on_click(move |event, window, cx| {
                            cx.stop_propagation();
                            handler(event, window, cx)
                        }),
                )
            })
            .when(interactive, |el| {
                let handler = self.on_click.clone().unwrap();
                el.cursor_pointer()
                    .hover(move |s| s.bg(hover))
                    .on_click(move |event, window, cx| handler(event, window, cx))
            })
            .when_some(self.tooltip, |el, text| el.tooltip(tooltip_fn(text)))
    }
}

// ------------------------------------------------------------------- switch

#[derive(IntoElement)]
pub struct Switch {
    id: ElementId,
    checked: bool,
    disabled: bool,
    on_change: Option<ToggleHandler>,
}

impl Switch {
    pub fn new(id: impl Into<ElementId>, checked: bool) -> Self {
        Self { id: id.into(), checked, disabled: false, on_change: None }
    }
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }
    pub fn on_change(mut self, f: impl Fn(&bool, &mut Window, &mut App) + 'static) -> Self {
        self.on_change = Some(Rc::new(f));
        self
    }
}

impl RenderOnce for Switch {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let m = *cx.m3();
        let checked = self.checked;
        let (track, border, handle, handle_size, icon_color) = match (checked, self.disabled) {
            (true, false) => (m.primary, None, m.on_primary, 24., m.on_primary_container),
            (false, false) => {
                (m.surface_container_highest, Some(m.outline), m.outline, 16., m.surface_container_highest)
            }
            (true, true) => (m.on_surface.opacity(0.12), None, m.surface, 24., m.on_surface.opacity(0.38)),
            (false, true) => (
                m.surface_container_highest.opacity(0.12),
                Some(m.on_surface.opacity(0.12)),
                m.on_surface.opacity(0.38),
                16.,
                m.surface,
            ),
        };
        let left = if checked { 52. - 4. - handle_size } else { (32. - handle_size) / 2. };
        let top = (32. - handle_size) / 2.;
        let interactive = !self.disabled && self.on_change.is_some();
        div()
            .id(self.id)
            .relative()
            .flex_none()
            .w(px(52.))
            .h(px(32.))
            .rounded_full()
            .bg(track)
            .when_some(border, |el, color| el.border_2().border_color(color))
            .child(
                div()
                    .absolute()
                    .left(px(left - if border.is_some() { 2. } else { 0. }))
                    .top(px(top - if border.is_some() { 2. } else { 0. }))
                    .size(px(handle_size))
                    .rounded_full()
                    .bg(handle)
                    .flex()
                    .items_center()
                    .justify_center()
                    .when(checked, |el| el.child(icon(IconName::Check, 16., icon_color))),
            )
            .when(interactive, |el| {
                let handler = self.on_change.clone().unwrap();
                el.cursor_pointer().on_click(move |_, window, cx| {
                    // The row of `switch_row` toggles too: one change per click.
                    cx.stop_propagation();
                    handler(&!checked, window, cx)
                })
            })
    }
}

/// Switch with a label (the whole row toggles).
pub fn switch_row(
    id: impl Into<ElementId>,
    label: impl Into<SharedString>,
    supporting: Option<SharedString>,
    checked: bool,
    disabled: bool,
    cx: &App,
    on_change: impl Fn(&bool, &mut Window, &mut App) + 'static,
) -> Stateful<Div> {
    let m = *cx.m3();
    let on_change = Rc::new(on_change);
    let handler = on_change.clone();
    let id: ElementId = id.into();
    div()
        .id(id.clone())
        .flex()
        .items_center()
        .gap(px(16.))
        .py(px(4.))
        .child(
            div()
                .flex()
                .flex_col()
                .flex_1()
                .min_w_0()
                .child(
                    div()
                        .body_large()
                        .text_color(if disabled { m.on_surface.opacity(0.38) } else { m.on_surface })
                        .child(label.into()),
                )
                .when_some(supporting, |el, text| {
                    el.child(div().body_medium().text_color(m.on_surface_variant).child(text))
                }),
        )
        .child(
            Switch::new(sub_id(&id, "switch"), checked)
                .disabled(disabled)
                .on_change(move |value: &bool, window, cx| handler(value, window, cx)),
        )
        .when(!disabled, |el| el.cursor_pointer().on_click(move |_, window, cx| on_change(&!checked, window, cx)))
}

// ----------------------------------------------------------------- checkbox

#[derive(IntoElement)]
pub struct Checkbox {
    id: ElementId,
    checked: bool,
    disabled: bool,
    label: Option<SharedString>,
    on_change: Option<ToggleHandler>,
}

impl Checkbox {
    pub fn new(id: impl Into<ElementId>, checked: bool) -> Self {
        Self { id: id.into(), checked, disabled: false, label: None, on_change: None }
    }
    pub fn label(mut self, label: impl Into<SharedString>) -> Self {
        self.label = Some(label.into());
        self
    }
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }
    pub fn on_change(mut self, f: impl Fn(&bool, &mut Window, &mut App) + 'static) -> Self {
        self.on_change = Some(Rc::new(f));
        self
    }
}

impl RenderOnce for Checkbox {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let m = *cx.m3();
        let checked = self.checked;
        let (box_bg, box_border, mark) = match (checked, self.disabled) {
            (true, false) => (m.primary, m.primary, m.on_primary),
            (false, false) => (transparent_black(), m.on_surface_variant, m.on_primary),
            (true, true) => (m.on_surface.opacity(0.38), transparent_black(), m.surface),
            (false, true) => (transparent_black(), m.on_surface.opacity(0.38), m.surface),
        };
        let interactive = !self.disabled && self.on_change.is_some();
        div()
            .id(self.id)
            .flex()
            .items_center()
            .gap(px(8.))
            .child(
                div()
                    .size(px(40.))
                    .flex_none()
                    .rounded_full()
                    .flex()
                    .items_center()
                    .justify_center()
                    .when(interactive, |el| el.hover(|s| s.bg(m.on_surface.opacity(0.08))))
                    .child(
                        div()
                            .size(px(18.))
                            .rounded(px(2.))
                            .border_2()
                            .border_color(box_border)
                            .bg(box_bg)
                            .flex()
                            .items_center()
                            .justify_center()
                            .when(checked, |el| el.child(icon(IconName::Check, 14., mark))),
                    ),
            )
            .when_some(self.label, |el, label| el.child(div().body_medium().text_color(m.on_surface).child(label)))
            .when(interactive, |el| {
                let handler = self.on_change.clone().unwrap();
                el.cursor_pointer().on_click(move |_, window, cx| handler(&!checked, window, cx))
            })
    }
}

// --------------------------------------------------------- segmented button

#[derive(IntoElement)]
pub struct Segmented {
    id: ElementId,
    items: Vec<(SharedString, Option<IconName>)>,
    selected: usize,
    on_select: Option<IndexHandler>,
    dense: bool,
}

impl Segmented {
    pub fn new(id: impl Into<ElementId>, selected: usize) -> Self {
        Self { id: id.into(), items: Vec::new(), selected, on_select: None, dense: false }
    }
    pub fn item(mut self, label: impl Into<SharedString>, icon: Option<IconName>) -> Self {
        self.items.push((label.into(), icon));
        self
    }
    pub fn dense(mut self) -> Self {
        self.dense = true;
        self
    }
    pub fn on_select(mut self, f: impl Fn(&usize, &mut Window, &mut App) + 'static) -> Self {
        self.on_select = Some(Rc::new(f));
        self
    }
}

impl RenderOnce for Segmented {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let m = *cx.m3();
        let count = self.items.len();
        let height = if self.dense { 32. } else { 40. };
        div()
            .id(self.id.clone())
            .flex()
            .flex_none()
            .h(px(height))
            .rounded_full()
            .border_1()
            .border_color(m.outline)
            .overflow_hidden()
            .children(self.items.into_iter().enumerate().map(|(index, (label, leading))| {
                let selected = index == self.selected;
                let (bg, fg) = if selected {
                    (m.secondary_container, m.on_secondary_container)
                } else {
                    (transparent_black(), m.on_surface)
                };
                let handler = self.on_select.clone();
                div()
                    .id(sub_id(&self.id, index))
                    .flex()
                    .items_center()
                    .justify_center()
                    .gap(px(8.))
                    .h_full()
                    .px(px(if self.dense { 12. } else { 16. }))
                    .min_w(px(48.))
                    .bg(bg)
                    .text_color(fg)
                    .label_large()
                    .whitespace_nowrap()
                    .when(index + 1 < count, |el| el.border_r_1().border_color(m.outline))
                    .when(selected, |el| el.child(icon(IconName::Check, 16., fg)))
                    .when_some(leading.filter(|_| !selected), |el, name| el.child(icon(name, 16., fg)))
                    .child(label)
                    .cursor_pointer()
                    .hover(move |s| s.bg(state_layer(bg, fg, 0.08)))
                    .when_some(handler, |el, handler| el.on_click(move |_, window, cx| handler(&index, window, cx)))
            }))
    }
}

// --------------------------------------------------------------- progress

/// Linear progress: `Some(fraction)` determinate, `None` indeterminate.
pub fn linear_progress(id: impl Into<ElementId>, value: Option<f32>, m: &M3) -> AnyElement {
    let track = div().relative().w_full().h(px(4.)).rounded_full().bg(m.secondary_container).overflow_hidden();
    match value {
        Some(fraction) => track
            .child(
                div()
                    .absolute()
                    .left_0()
                    .top_0()
                    .h_full()
                    .rounded_full()
                    .bg(m.primary)
                    .w(relative(fraction.clamp(0., 1.))),
            )
            .into_any_element(),
        None => track
            .child(div().absolute().top_0().h_full().w(relative(0.35)).rounded_full().bg(m.primary).with_animation(
                id,
                Animation::new(Duration::from_millis(1400)).repeat().with_easing(ease_in_out).with_max_fps(30.),
                |el, delta| el.left(relative(delta * 1.35 - 0.35)),
            ))
            .into_any_element(),
    }
}

pub fn spinner(color: Hsla) -> Spinner {
    Spinner::new().color(color)
}

// ------------------------------------------------------------------ surfaces

/// Elevated-like card (surface container low, 16 radius).
pub fn card(m: &M3) -> Div {
    div().flex().flex_col().bg(m.surface_container_low).rounded(px(16.)).p(px(16.))
}

/// Outlined card.
pub fn card_outlined(m: &M3) -> Div {
    div().flex().flex_col().bg(m.surface).border_1().border_color(m.outline_variant).rounded(px(12.)).p(px(16.))
}

/// Filled card.
pub fn card_filled(m: &M3) -> Div {
    div().flex().flex_col().bg(m.surface_container_highest).rounded(px(12.)).p(px(16.))
}

pub fn divider(m: &M3) -> Div {
    div().h(px(1.)).w_full().flex_none().bg(m.outline_variant)
}

pub fn vdivider(m: &M3) -> Div {
    div().w(px(1.)).h_full().flex_none().bg(m.outline_variant)
}

/// Small rounded label ("badge" / status pill).
pub fn pill(text: impl Into<SharedString>, bg: Hsla, fg: Hsla) -> Div {
    div()
        .flex()
        .flex_none()
        .items_center()
        .gap(px(4.))
        .h(px(20.))
        .px(px(8.))
        .rounded_full()
        .bg(bg)
        .text_color(fg)
        .label_small()
        .whitespace_nowrap()
        .child(text.into())
}

/// Live indicator dot (pulsing).
pub fn live_dot(id: impl Into<ElementId>, color: Hsla) -> impl IntoElement {
    div().size(px(8.)).rounded_full().bg(color).with_animation(
        id,
        Animation::new(Duration::from_millis(1200)).repeat().with_easing(ease_in_out).with_max_fps(12.),
        move |el, delta| el.opacity(0.35 + 0.65 * (1. - (delta * 2. - 1.).abs())),
    )
}

/// Empty state block: icon in a tonal circle, title, text and optional action.
pub fn empty_state(
    m: &M3,
    icon_name: IconName,
    title: impl Into<SharedString>,
    body: impl Into<SharedString>,
    action: Option<AnyElement>,
) -> Div {
    div()
        .flex()
        .flex_col()
        .items_center()
        .justify_center()
        .gap(px(12.))
        .p(px(32.))
        .size_full()
        .child(
            div()
                .size(px(72.))
                .rounded_full()
                .bg(m.secondary_container)
                .flex()
                .items_center()
                .justify_center()
                .child(icon(icon_name, 32., m.on_secondary_container)),
        )
        .child(div().title_large().text_color(m.on_surface).child(title.into()))
        .child(div().body_medium().text_color(m.on_surface_variant).max_w(px(420.)).text_center().child(body.into()))
        .when_some(action, |el, action| el.child(div().mt(px(8.)).child(action)))
}

/// Inline banner (info / warning / error) used inside pages and dialogs.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Tone {
    Info,
    Success,
    Warning,
    Error,
}

pub fn banner(m: &M3, tone: Tone, text: impl Into<SharedString>) -> Div {
    let (bg, fg, name) = match tone {
        Tone::Info => (m.secondary_container, m.on_secondary_container, IconName::Info),
        Tone::Success => (m.success_container, m.on_success_container, IconName::CircleCheck),
        Tone::Warning => (m.warning_container, m.on_warning_container, IconName::TriangleAlert),
        Tone::Error => (m.error_container, m.on_error_container, IconName::CircleAlert),
    };
    div()
        .flex()
        .items_start()
        .gap(px(12.))
        .px(px(16.))
        .py(px(12.))
        .rounded(px(12.))
        .bg(bg)
        .text_color(fg)
        .body_medium()
        .child(div().pt(px(1.)).child(icon(name, 18., fg)))
        .child(div().flex_1().min_w_0().child(text.into()))
}

/// Page header: title, optional subtitle and trailing actions.
pub fn page_header(m: &M3, title: impl Into<SharedString>, subtitle: Option<SharedString>) -> Div {
    div().flex().items_center().gap(px(12.)).min_h(px(56.)).child(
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
}

/// Labelled value used in stat tiles.
pub fn stat_tile(m: &M3, icon_name: IconName, label: impl Into<SharedString>, value: impl Into<SharedString>) -> Div {
    div()
        .flex()
        .items_center()
        .gap(px(12.))
        .px(px(16.))
        .py(px(12.))
        .rounded(px(16.))
        .bg(m.surface_container_low)
        .min_w(px(160.))
        .flex_1()
        .child(
            div()
                .size(px(40.))
                .rounded(px(12.))
                .bg(m.primary_container)
                .flex()
                .items_center()
                .justify_center()
                .child(icon(icon_name, 20., m.on_primary_container)),
        )
        .child(
            div()
                .flex()
                .flex_col()
                .min_w_0()
                .child(div().label_medium().text_color(m.on_surface_variant).child(label.into()))
                .child(div().title_large().text_color(m.on_surface).truncate().child(value.into())),
        )
}
