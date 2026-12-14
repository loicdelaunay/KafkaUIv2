#![allow(dead_code)]
//! Material 3 outlined text field wrapping the gpui-component input.

use gpui_kit::assets::IconName;
use gpui_kit::component::input::{Input, InputState};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;

use super::m3::{TypeScale, icon};
use crate::theme::M3Ext;

#[derive(IntoElement)]
pub struct TextField {
    state: Entity<InputState>,
    label: Option<SharedString>,
    leading: Option<IconName>,
    trailing: Option<AnyElement>,
    supporting: Option<SharedString>,
    error: Option<SharedString>,
    label_bg: Option<Hsla>,
    disabled: bool,
    dense: bool,
    masked: bool,
}

impl TextField {
    pub fn new(state: &Entity<InputState>) -> Self {
        Self {
            state: state.clone(),
            label: None,
            leading: None,
            trailing: None,
            supporting: None,
            error: None,
            label_bg: None,
            disabled: false,
            dense: false,
            masked: false,
        }
    }
    pub fn label(mut self, label: impl Into<SharedString>) -> Self {
        self.label = Some(label.into());
        self
    }
    pub fn leading(mut self, icon: IconName) -> Self {
        self.leading = Some(icon);
        self
    }
    pub fn trailing(mut self, element: impl IntoElement) -> Self {
        self.trailing = Some(element.into_any_element());
        self
    }
    pub fn supporting(mut self, text: impl Into<SharedString>) -> Self {
        self.supporting = Some(text.into());
        self
    }
    pub fn error(mut self, error: Option<impl Into<SharedString>>) -> Self {
        self.error = error.map(Into::into);
        self
    }
    /// Background behind the floating label (the color of the parent surface).
    pub fn label_bg(mut self, color: Hsla) -> Self {
        self.label_bg = Some(color);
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
    pub fn masked(mut self) -> Self {
        self.masked = true;
        self
    }
}

impl RenderOnce for TextField {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let m = *cx.m3();
        let focused = self.state.read(cx).focus_handle(cx).is_focused(window);
        let has_error = self.error.is_some();
        let (border, width) = if self.disabled {
            (m.on_surface.opacity(0.12), 1.)
        } else if has_error {
            (m.error, if focused { 2. } else { 1. })
        } else if focused {
            (m.primary, 2.)
        } else {
            (m.outline, 1.)
        };
        let label_color = if has_error {
            m.error
        } else if focused {
            m.primary
        } else {
            m.on_surface_variant
        };
        let height = if self.dense { 40. } else { 48. };
        let label_bg = self.label_bg.unwrap_or(m.surface);
        let supporting = self.error.clone().or(self.supporting.clone());
        let supporting_color = if has_error { m.error } else { m.on_surface_variant };
        div()
            .flex()
            .flex_col()
            .gap(px(4.))
            .w_full()
            .min_w_0()
            .child(
                div()
                    .relative()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .h(px(height))
                    .w_full()
                    .px(px(if self.leading.is_some() { 12. } else { 14. }))
                    .rounded(px(8.))
                    .when(width >= 2., |el| el.border_2())
                    .when(width < 2., |el| el.border_1().px(px(if self.leading.is_some() { 13. } else { 15. })))
                    .border_color(border)
                    .when_some(self.leading, |el, name| el.child(icon(name, 20., m.on_surface_variant)))
                    .child(
                        div().flex_1().min_w_0().child(
                            Input::new(&self.state)
                                .appearance(false)
                                .disabled(self.disabled)
                                .when(self.masked, |input| input.mask_toggle()),
                        ),
                    )
                    .when_some(self.trailing, |el, trailing| el.child(trailing))
                    .when_some(self.label, |el, label| {
                        el.child(
                            div()
                                .absolute()
                                .top(px(-9.))
                                .left(px(10.))
                                .px(px(4.))
                                .bg(label_bg)
                                .label_small()
                                .text_color(label_color)
                                .child(label),
                        )
                    }),
            )
            .when_some(supporting, |el, text| {
                el.child(div().px(px(16.)).body_small().text_color(supporting_color).child(text))
            })
    }
}

/// Creates a single line input state with a placeholder and initial value.
pub fn input_state(
    placeholder: impl Into<SharedString>,
    value: impl Into<SharedString>,
    window: &mut Window,
    cx: &mut App,
) -> Entity<InputState> {
    let placeholder = placeholder.into();
    let value = value.into();
    cx.new(|cx| InputState::new(window, cx).placeholder(placeholder).default_value(value))
}
