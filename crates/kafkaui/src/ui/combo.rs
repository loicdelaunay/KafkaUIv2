#![allow(dead_code)]
//! Text field with a filtered suggestion menu (M3 "exposed dropdown").
//! Free text is allowed: suggestions only help typing (topics, schemas).

use std::time::Duration;

use gpui_kit::assets::IconName;
use gpui_kit::component::input::{InputEvent, InputState};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;

use super::m3::{TypeScale, icon};
use super::text_field::TextField;
use crate::theme::{M3Ext, state_layer};

const ROW_HEIGHT: f32 = 40.;
const MAX_VISIBLE_ROWS: usize = 8;
const MAX_MATCHES: usize = 300;

#[derive(Clone, Debug)]
pub struct ComboItem {
    pub value: SharedString,
    pub detail: Option<SharedString>,
}

impl ComboItem {
    pub fn new(value: impl Into<SharedString>) -> Self {
        Self { value: value.into(), detail: None }
    }
    pub fn detail(mut self, detail: impl Into<SharedString>) -> Self {
        self.detail = Some(detail.into());
        self
    }
}

pub enum ComboEvent {
    /// The text changed (typing).
    Changed(SharedString),
    /// A suggestion was picked (or Enter pressed).
    Selected(SharedString),
}

pub struct Combo {
    pub input: Entity<InputState>,
    items: Vec<ComboItem>,
    matches: Vec<usize>,
    open: bool,
    highlighted: usize,
    scroll: UniformListScrollHandle,
    label: SharedString,
    leading: Option<IconName>,
    label_bg: Option<Hsla>,
    /// Offer the typed text as first entry when it matches no item.
    offer_custom: bool,
    field_bounds: Bounds<Pixels>,
    suppress_change: bool,
    /// Lists every item whatever the text (until the user types).
    show_all: bool,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<ComboEvent> for Combo {}

impl Combo {
    pub fn new(
        label: impl Into<SharedString>,
        placeholder: impl Into<SharedString>,
        value: impl Into<SharedString>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let placeholder = placeholder.into();
        let value = value.into();
        let input = cx.new(|cx| InputState::new(window, cx).placeholder(placeholder).default_value(value));
        let subscription =
            cx.subscribe_in(&input, window, |this: &mut Self, _, event: &InputEvent, window, cx| match event {
                InputEvent::Change => {
                    if this.suppress_change {
                        return;
                    }
                    this.show_all = false;
                    this.refilter(cx);
                    this.open = true;
                    let value = this.value(cx);
                    cx.emit(ComboEvent::Changed(value));
                    cx.notify();
                }
                InputEvent::Focus => {
                    this.refilter(cx);
                    this.open = true;
                    cx.notify();
                }
                InputEvent::Blur => {
                    cx.spawn_in(window, async move |this, cx| {
                        cx.background_executor().timer(Duration::from_millis(180)).await;
                        let _ = this.update_in(cx, |this, window, cx| {
                            if !this.input.read(cx).focus_handle(cx).is_focused(window) {
                                this.open = false;
                                this.show_all = false;
                                cx.notify();
                            }
                        });
                    })
                    .detach();
                }
                InputEvent::PressEnter { .. } => {
                    this.accept_highlighted(window, cx);
                }
            });
        Self {
            input,
            items: Vec::new(),
            matches: Vec::new(),
            open: false,
            highlighted: 0,
            scroll: UniformListScrollHandle::new(),
            label: label.into(),
            leading: None,
            label_bg: None,
            offer_custom: false,
            field_bounds: Bounds::default(),
            suppress_change: false,
            show_all: false,
            _subscriptions: vec![subscription],
        }
    }

    pub fn leading(mut self, icon: IconName) -> Self {
        self.leading = Some(icon);
        self
    }

    pub fn label_bg(mut self, color: Hsla) -> Self {
        self.label_bg = Some(color);
        self
    }

    pub fn offer_custom(mut self, offer: bool) -> Self {
        self.offer_custom = offer;
        self
    }

    pub fn set_label_bg(&mut self, color: Hsla) {
        self.label_bg = Some(color);
    }

    pub fn value(&self, cx: &App) -> SharedString {
        self.input.read(cx).value()
    }

    pub fn set_value(&mut self, value: impl Into<SharedString>, window: &mut Window, cx: &mut Context<Self>) {
        let value: SharedString = value.into();
        self.suppress_change = true;
        self.input.update(cx, |input, cx| input.set_value(value.clone(), window, cx));
        self.suppress_change = false;
        self.refilter(cx);
        cx.notify();
    }

    pub fn set_items(&mut self, items: Vec<ComboItem>, cx: &mut Context<Self>) {
        self.items = items;
        self.refilter(cx);
        cx.notify();
    }

    pub fn items_len(&self) -> usize {
        self.items.len()
    }

    /// Focuses the field and opens the menu with every item, the current
    /// value highlighted.
    pub fn open_all(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.input.update(cx, |input, cx| input.focus(window, cx));
        self.show_all = true;
        self.refilter(cx);
        self.open = true;
        cx.notify();
    }

    fn refilter(&mut self, cx: &App) {
        let value = self.value(cx).to_lowercase();
        let query = if self.show_all { "" } else { value.trim() };
        let mut starts = Vec::new();
        let mut contains = Vec::new();
        for (index, item) in self.items.iter().enumerate() {
            let value = item.value.to_lowercase();
            if query.is_empty() || value.starts_with(query) {
                starts.push(index);
            } else if value.contains(query)
                || item.detail.as_ref().map(|d| d.to_lowercase().contains(query)).unwrap_or(false)
            {
                contains.push(index);
            }
            if starts.len() + contains.len() >= MAX_MATCHES {
                break;
            }
        }
        starts.extend(contains);
        self.matches = starts;
        self.highlighted = 0;
        if self.show_all
            && let Some(position) =
                self.matches.iter().position(|i| self.items[*i].value.to_lowercase() == value.trim())
        {
            self.highlighted = position + usize::from(self.custom_entry(cx).is_some());
            self.scroll.scroll_to_item(self.highlighted, ScrollStrategy::Nearest);
        }
    }

    fn custom_entry(&self, cx: &App) -> Option<SharedString> {
        if !self.offer_custom {
            return None;
        }
        let value = self.value(cx);
        let trimmed = value.trim();
        if trimmed.is_empty() || self.items.iter().any(|i| i.value.eq_ignore_ascii_case(trimmed)) {
            None
        } else {
            Some(trimmed.to_string().into())
        }
    }

    fn row_count(&self, cx: &App) -> usize {
        self.matches.len() + usize::from(self.custom_entry(cx).is_some())
    }

    fn row_value(&self, row: usize, cx: &App) -> Option<SharedString> {
        let custom = self.custom_entry(cx);
        match (&custom, row) {
            (Some(value), 0) => Some(value.clone()),
            _ => {
                let index = if custom.is_some() { row.checked_sub(1)? } else { row };
                self.matches.get(index).map(|i| self.items[*i].value.clone())
            }
        }
    }

    fn select(&mut self, value: SharedString, window: &mut Window, cx: &mut Context<Self>) {
        self.set_value(value.clone(), window, cx);
        self.open = false;
        cx.emit(ComboEvent::Selected(value));
        cx.notify();
    }

    fn accept_highlighted(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.open
            && let Some(value) = self.row_value(self.highlighted, cx)
        {
            self.select(value, window, cx);
            return;
        }
        let value = self.value(cx);
        self.open = false;
        cx.emit(ComboEvent::Selected(value));
        cx.notify();
    }

    fn on_key(&mut self, event: &KeyDownEvent, window: &mut Window, cx: &mut Context<Self>) {
        let rows = self.row_count(cx);
        match event.keystroke.key.as_str() {
            "down" => {
                if !self.open {
                    self.open = true;
                } else if rows > 0 {
                    self.highlighted = (self.highlighted + 1) % rows;
                    self.scroll.scroll_to_item(self.highlighted, ScrollStrategy::Nearest);
                }
                cx.stop_propagation();
                cx.notify();
            }
            "up" => {
                if self.open && rows > 0 {
                    self.highlighted = (self.highlighted + rows - 1) % rows;
                    self.scroll.scroll_to_item(self.highlighted, ScrollStrategy::Nearest);
                    cx.stop_propagation();
                    cx.notify();
                }
            }
            "escape" if self.open => {
                self.open = false;
                cx.stop_propagation();
                cx.notify();
            }
            "tab" if self.open && rows > 0 && !self.value(cx).is_empty() => {
                if let Some(value) = self.row_value(self.highlighted, cx) {
                    self.select(value, window, cx);
                }
            }
            _ => {}
        }
    }
}

impl Render for Combo {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let rows = self.row_count(cx);
        let open = self.open && rows > 0 && self.input.read(cx).focus_handle(cx).is_focused(window);
        let entity = cx.entity();
        let custom = self.custom_entry(cx);
        let highlighted = self.highlighted;
        let bounds = self.field_bounds;
        let width = if bounds.size.width > px(0.) { bounds.size.width } else { px(320.) };
        let mut field = TextField::new(&self.input).label(self.label.clone()).trailing(icon(
            if open { IconName::ChevronUp } else { IconName::ChevronDown },
            18.,
            m.on_surface_variant,
        ));
        if let Some(leading) = self.leading {
            field = field.leading(leading);
        }
        if let Some(bg) = self.label_bg {
            field = field.label_bg(bg);
        }
        div()
            .flex()
            .flex_col()
            .w_full()
            .min_w_0()
            .capture_key_down(cx.listener(Self::on_key))
            .child(
                div().relative().w_full().child(field).child(
                    canvas(
                        {
                            let entity = entity.clone();
                            move |bounds, _, cx| {
                                entity.update(cx, |this, _| this.field_bounds = bounds);
                            }
                        },
                        |_, _, _, _| {},
                    )
                    .absolute()
                    .size_full(),
                ),
            )
            .when(open, |el| {
                let list_height = (rows.min(MAX_VISIBLE_ROWS) as f32) * ROW_HEIGHT + 8.;
                let items = self.items.clone();
                let matches = self.matches.clone();
                let custom = custom.clone();
                el.child(
                    deferred(
                        anchored().position(bounds.bottom_left()).snap_to_window_with_margin(px(8.)).child(
                            div()
                                .occlude()
                                .mt(px(4.))
                                .w(width)
                                .h(px(list_height))
                                .py(px(4.))
                                .rounded(px(8.))
                                .bg(m.surface_container)
                                .shadow_lg()
                                .border_1()
                                .border_color(m.outline_variant.opacity(0.5))
                                .child(
                                    uniform_list("combo-items", rows, {
                                        let entity = entity.clone();
                                        move |range, _window, _cx| {
                                            range
                                                .map(|row| {
                                                    let (value, detail, is_custom) = match (&custom, row) {
                                                        (Some(v), 0) => (v.clone(), None, true),
                                                        _ => {
                                                            let index = if custom.is_some() { row - 1 } else { row };
                                                            let item = &items[matches[index]];
                                                            (item.value.clone(), item.detail.clone(), false)
                                                        }
                                                    };
                                                    let selected = row == highlighted;
                                                    let bg = if selected {
                                                        state_layer(m.surface_container, m.on_surface, 0.12)
                                                    } else {
                                                        m.surface_container
                                                    };
                                                    let entity = entity.clone();
                                                    let pick = value.clone();
                                                    div()
                                                        .id(("combo-row", row))
                                                        .w_full()
                                                        .h(px(ROW_HEIGHT))
                                                        .px(px(12.))
                                                        .flex()
                                                        .items_center()
                                                        .gap(px(12.))
                                                        .bg(bg)
                                                        .hover(|s| {
                                                            s.bg(state_layer(m.surface_container, m.on_surface, 0.08))
                                                        })
                                                        .cursor_pointer()
                                                        .when(is_custom, |el| {
                                                            el.child(icon(IconName::Plus, 16., m.primary))
                                                        })
                                                        .child(
                                                            div()
                                                                .flex_1()
                                                                .min_w_0()
                                                                .truncate()
                                                                .body_medium()
                                                                .text_color(m.on_surface)
                                                                .child(if is_custom {
                                                                    format!("Utiliser « {value} »").into()
                                                                } else {
                                                                    value.clone()
                                                                }),
                                                        )
                                                        .when_some(detail, |el, detail| {
                                                            el.child(
                                                                div()
                                                                    .flex_none()
                                                                    .max_w(px(220.))
                                                                    .truncate()
                                                                    .body_small()
                                                                    .text_color(m.on_surface_variant)
                                                                    .child(detail),
                                                            )
                                                        })
                                                        .on_mouse_down(MouseButton::Left, move |_, window, cx| {
                                                            cx.stop_propagation();
                                                            let pick = pick.clone();
                                                            entity.update(cx, |this, cx| this.select(pick, window, cx));
                                                        })
                                                })
                                                .collect::<Vec<_>>()
                                        }
                                    })
                                    .track_scroll(&self.scroll)
                                    .size_full(),
                                ),
                        ),
                    )
                    .with_priority(2),
                )
            })
    }
}
