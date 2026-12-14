use gpui_kit::*;

use super::{header, not_connected, page_fixed};
use crate::shell::{PageKind, Shell};
use crate::state::AppState;
use crate::theme::M3Ext;
use crate::ui::messages::{MessageView, ViewMode};

/// Messages of every topic (last N per topic + live).
pub struct AllMessagesPage {
    shell: WeakEntity<Shell>,
    view: Entity<MessageView>,
    started: bool,
    _subscriptions: Vec<Subscription>,
}

impl AllMessagesPage {
    pub fn new(shell: WeakEntity<Shell>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let view = cx.new(|cx| MessageView::new(shell.clone(), ViewMode::All, window, cx));
        let state = AppState::global(cx);
        let subscriptions = vec![cx.observe(&state, |this: &mut Self, state, cx| {
            if !state.read(cx).is_connected() {
                this.started = false;
                this.view.update(cx, |view, cx| view.stop_live(cx));
            }
            cx.notify();
        })];
        let mut page = Self { shell, view, started: false, _subscriptions: subscriptions };
        page.start(window, cx);
        page
    }

    fn start(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let state = AppState::global(cx).read(cx);
        if self.started || !state.is_connected() {
            return;
        }
        self.started = true;
        let auto_live = state.prefs.auto_live;
        self.view.update(cx, |view, cx| {
            view.load(window, cx);
            if auto_live {
                view.start_live(cx);
            }
        });
    }
}

impl Render for AllMessagesPage {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        if !AppState::global(cx).read(cx).is_connected() {
            return not_connected(&m, self.shell.clone()).into_any_element();
        }
        if !self.started {
            self.start(window, cx);
        }
        page_fixed()
            .child(header(
                &m,
                "Messages",
                Some("Tous les topics : derniers messages et flux en direct".into()),
                vec![],
                Some(PageKind::Messages),
            ))
            .child(div().flex_1().min_h_0().child(self.view.clone()))
            .into_any_element()
    }
}
