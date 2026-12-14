//! M3 dialogs: a frame helper and a generic confirmation dialog.

use std::rc::Rc;

use gpui_kit::assets::IconName;
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;

use super::m3::{Btn, TypeScale, icon};
use crate::shell::Shell;
use crate::theme::{M3, M3Ext};

actions!(dialog, [CloseDialog]);

/// Standard dialog surface: icon, headline, body and actions.
pub fn dialog_frame(
    m: &M3,
    icon_name: Option<IconName>,
    title: impl Into<SharedString>,
    width: f32,
    body: impl IntoElement,
    actions: Vec<AnyElement>,
) -> Div {
    div()
        .occlude()
        .flex()
        .flex_col()
        .w(px(width))
        .max_w(relative(0.92))
        .max_h(relative(0.9))
        .bg(m.surface_container_high)
        .rounded(px(28.))
        .shadow_2xl()
        .p(px(24.))
        .gap(px(16.))
        .when_some(icon_name, |el, name| el.child(div().flex().justify_center().child(icon(name, 24., m.secondary))))
        .child(
            div()
                .headline_small()
                .text_color(m.on_surface)
                .when(icon_name.is_some(), |el| el.text_center())
                .child(title.into()),
        )
        .child(
            div()
                .id("dialog-body")
                .flex()
                .flex_col()
                .gap(px(16.))
                .flex_1()
                .min_h_0()
                .overflow_y_scroll()
                .body_medium()
                .text_color(m.on_surface_variant)
                .pt(px(8.))
                .child(body),
        )
        .when(!actions.is_empty(), |el| el.child(div().flex().justify_end().gap(px(8.)).pt(px(8.)).children(actions)))
}

pub type ConfirmHandler = Rc<dyn Fn(&mut Window, &mut App)>;

/// "Are you sure?" dialog.
pub struct ConfirmDialog {
    shell: WeakEntity<Shell>,
    title: SharedString,
    message: SharedString,
    confirm_label: SharedString,
    danger: bool,
    icon: IconName,
    on_confirm: ConfirmHandler,
    focus: FocusHandle,
}

impl ConfirmDialog {
    pub fn new(
        shell: WeakEntity<Shell>,
        title: impl Into<SharedString>,
        message: impl Into<SharedString>,
        confirm_label: impl Into<SharedString>,
        danger: bool,
        icon: IconName,
        on_confirm: impl Fn(&mut Window, &mut App) + 'static,
        cx: &mut Context<Self>,
    ) -> Self {
        Self {
            shell,
            title: title.into(),
            message: message.into(),
            confirm_label: confirm_label.into(),
            danger,
            icon,
            on_confirm: Rc::new(on_confirm),
            focus: cx.focus_handle(),
        }
    }
}

impl Render for ConfirmDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        if !self.focus.contains_focused(window, cx) {
            self.focus.focus(window, cx);
        }
        let shell = self.shell.clone();
        let cancel_shell = self.shell.clone();
        let on_confirm = self.on_confirm.clone();
        let confirm = if self.danger {
            Btn::danger("confirm", self.confirm_label.clone())
        } else {
            Btn::filled("confirm", self.confirm_label.clone())
        };
        div()
            .track_focus(&self.focus)
            .key_context("Dialog")
            .on_action(move |_: &CloseDialog, _window, cx| {
                let _ = cancel_shell.update(cx, |shell, cx| shell.close_dialog(cx));
            })
            .child(dialog_frame(
                &m,
                Some(self.icon),
                self.title.clone(),
                440.,
                div().child(self.message.clone()),
                vec![
                    Btn::text("cancel", "Annuler")
                        .on_click({
                            let shell = self.shell.clone();
                            move |_, _, cx| {
                                let _ = shell.update(cx, |shell, cx| shell.close_dialog(cx));
                            }
                        })
                        .into_any_element(),
                    confirm
                        .on_click(move |_, window, cx| {
                            let _ = shell.update(cx, |shell, cx| shell.close_dialog(cx));
                            on_confirm(window, cx);
                        })
                        .into_any_element(),
                ],
            ))
    }
}
