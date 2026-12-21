use gpui_kit::assets::IconName;
use gpui_kit::component::input::{InputEvent, InputState};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::storage::SavedConnection;

use super::page;
use crate::assets::LOGO_PATH;
use crate::shell::{PageKind, Shell};
use crate::state::{AppState, ConnStatus};
use crate::theme::{M3, M3Ext, state_layer};
use crate::ui::dialog::dialog_frame;
use crate::ui::m3::{Btn, IconBtn, Tone, TypeScale, banner, card, icon, pill, switch_row};
use crate::ui::text_field::{TextField, input_state};

pub struct ConnectPage {
    shell: WeakEntity<Shell>,
    bootstrap: Entity<InputState>,
    saved: Vec<SavedConnection>,
    saved_rev: u64,
    _subscriptions: Vec<Subscription>,
}

impl ConnectPage {
    pub fn new(shell: WeakEntity<Shell>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let state = AppState::global(cx);
        let last: Option<String> = state.read(cx).storage.get("last_connection");
        let initial = match &state.read(cx).status {
            ConnStatus::Connected(b) | ConnStatus::Connecting(b) => b.clone(),
            _ => last.unwrap_or_else(|| "localhost:9092".into()),
        };
        let bootstrap = input_state("localhost:9092", initial, window, cx);
        let mut subscriptions = vec![cx.observe(&state, |this: &mut Self, state, cx| {
            // AppState notifies often (snackbars, progress): read SQLite only
            // when the saved connections changed.
            let rev = state.read(cx).connections_rev;
            if rev != this.saved_rev {
                this.saved_rev = rev;
                this.saved = state.read(cx).storage.connections();
            }
            cx.notify();
        })];
        subscriptions.push(cx.subscribe_in(&bootstrap, window, |this: &mut Self, _, event: &InputEvent, _, cx| {
            if matches!(event, InputEvent::PressEnter { .. }) {
                this.connect(cx);
            }
        }));
        let saved_rev = state.read(cx).connections_rev;
        Self { shell, bootstrap, saved: state.read(cx).storage.connections(), saved_rev, _subscriptions: subscriptions }
    }

    fn connect(&mut self, cx: &mut Context<Self>) {
        let value = self.bootstrap.read(cx).value().to_string();
        AppState::global(cx).update(cx, |state, cx| state.connect(value, cx));
    }

    fn use_saved(&mut self, bootstrap: String, window: &mut Window, cx: &mut Context<Self>) {
        self.bootstrap.update(cx, |input, cx| input.set_value(bootstrap.clone(), window, cx));
        AppState::global(cx).update(cx, |state, cx| state.connect(bootstrap, cx));
    }

    fn rename(&mut self, saved: SavedConnection, window: &mut Window, cx: &mut Context<Self>) {
        let shell = self.shell.clone();
        let dialog = cx.new(|cx| RenameDialog::new(shell.clone(), saved, window, cx));
        let _ = shell.update(cx, |shell, cx| shell.open_dialog(dialog, cx));
    }

    fn render_status(&self, m: &M3, cx: &mut Context<Self>) -> Option<AnyElement> {
        let state = AppState::global(cx).read(cx);
        match &state.status {
            ConnStatus::Connected(bootstrap) => {
                let cluster = state.cluster.clone().unwrap_or_default();
                let shell = self.shell.clone();
                Some(
                    card(m)
                        .gap(px(12.))
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap(px(12.))
                                .child(
                                    div()
                                        .size(px(40.))
                                        .rounded_full()
                                        .bg(m.success_container)
                                        .flex()
                                        .items_center()
                                        .justify_center()
                                        .child(icon(IconName::PlugZap, 20., m.on_success_container)),
                                )
                                .child(
                                    div()
                                        .flex()
                                        .flex_col()
                                        .flex_1()
                                        .child(div().title_medium().child(format!("Connecté à {bootstrap}")))
                                        .child(div().body_medium().text_color(m.on_surface_variant).child(format!(
                                            "Cluster {} · {} broker(s) · contrôleur {}",
                                            cluster.cluster_id.clone().unwrap_or_else(|| "—".into()),
                                            cluster.brokers.len(),
                                            cluster.controller_id
                                        ))),
                                )
                                .child(Btn::filled("open-topics", "Voir les topics").icon(IconName::Layers).on_click(
                                    move |_, window, cx| {
                                        let _ =
                                            shell.update(cx, |shell, cx| shell.navigate(PageKind::Topics, window, cx));
                                    },
                                )),
                        )
                        .child(div().flex().flex_wrap().gap(px(8.)).children(cluster.brokers.iter().map(|b| {
                            pill(
                                format!("#{}  {}:{}", b.node_id, b.host, b.port),
                                if b.node_id == cluster.controller_id {
                                    m.primary_container
                                } else {
                                    m.surface_container_highest
                                },
                                if b.node_id == cluster.controller_id {
                                    m.on_primary_container
                                } else {
                                    m.on_surface_variant
                                },
                            )
                        })))
                        .into_any_element(),
                )
            }
            ConnStatus::Failed(error) => Some(banner(m, Tone::Error, error.clone()).into_any_element()),
            _ => None,
        }
    }
}

impl Render for ConnectPage {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let status = self.render_status(&m, cx);
        let state = AppState::global(cx).read(cx);
        let connecting = matches!(state.status, ConnStatus::Connecting(_));
        let connected = state.is_connected();
        let auto_connect = state.prefs.auto_connect;
        let current_status = state.status.clone();
        page("connect-page").items_center().child(
            div()
                .flex()
                .flex_col()
                .gap(px(20.))
                .w_full()
                .max_w(px(760.))
                .pt(px(24.))
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap(px(20.))
                        .child(img(LOGO_PATH).size(px(72.)).rounded(px(18.)))
                        .child(
                            div().flex().flex_col().child(div().headline_medium().child("Connexion à Kafka")).child(
                                div()
                                    .body_large()
                                    .text_color(m.on_surface_variant)
                                    .child("Indiquez l'adresse d'un ou plusieurs brokers (bootstrap servers)."),
                            ),
                        ),
                )
                .child(
                    card(&m)
                        .gap(px(20.))
                        .p(px(24.))
                        .child(
                            TextField::new(&self.bootstrap)
                                .label("Bootstrap servers")
                                .leading(IconName::Server)
                                .label_bg(m.surface_container_low)
                                .supporting("Exemple : localhost:9092 ou broker1:9092,broker2:9092 (sans SASL/SSL)")
                                .disabled(connecting),
                        )
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap(px(12.))
                                .child(
                                    Btn::filled("connect", if connected { "Reconnecter" } else { "Se connecter" })
                                        .icon(IconName::Cable)
                                        .loading(connecting)
                                        .on_click(cx.listener(|this, _, _, cx| this.connect(cx))),
                                )
                                .when(connected, |el| {
                                    el.child(
                                        Btn::outlined("disconnect", "Se déconnecter").icon(IconName::Unplug).on_click(
                                            |_, _, cx| {
                                                AppState::global(cx).update(cx, |state, cx| state.disconnect(cx))
                                            },
                                        ),
                                    )
                                })
                                .child(div().flex_1())
                                .child(div().w(px(320.)).child(switch_row(
                                    "auto-connect",
                                    "Reconnexion au démarrage",
                                    None,
                                    auto_connect,
                                    false,
                                    cx,
                                    |value: &bool, _, cx| {
                                        let value = *value;
                                        AppState::global(cx).update(cx, |state, cx| {
                                            state.prefs.auto_connect = value;
                                            state.save_prefs();
                                            cx.notify();
                                        })
                                    },
                                ))),
                        ),
                )
                .children(status)
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .gap(px(8.))
                        .child(
                            div()
                                .flex()
                                .items_center()
                                .gap(px(8.))
                                .child(icon(IconName::Clock, 18., m.on_surface_variant))
                                .child(div().title_medium().child("Connexions récentes")),
                        )
                        .when(self.saved.is_empty(), |el| {
                            el.child(
                                div()
                                    .body_medium()
                                    .text_color(m.on_surface_variant)
                                    .child("Les connexions réussies apparaîtront ici."),
                            )
                        })
                        .child(div().flex().flex_col().gap(px(2.)).rounded(px(16.)).overflow_hidden().children(
                            self.saved.clone().into_iter().enumerate().map(|(index, saved)| {
                                let current =
                                    matches!(&current_status, ConnStatus::Connected(b) if *b == saved.bootstrap);
                                let bootstrap = saved.bootstrap.clone();
                                let rename = saved.clone();
                                let id = saved.id;
                                let when = saved
                                    .last_used
                                    .map(|t| {
                                        format!("Dernière utilisation : {}", kafkaui_core::format::format_timestamp(t))
                                    })
                                    .unwrap_or_default();
                                let base = m.surface_container_low;
                                div()
                                    .id(("saved", index))
                                    .flex()
                                    .items_center()
                                    .gap(px(16.))
                                    .px(px(16.))
                                    .h(px(64.))
                                    .bg(base)
                                    .cursor_pointer()
                                    .hover(|s| s.bg(state_layer(base, m.on_surface, 0.08)))
                                    .child(
                                        div()
                                            .size(px(40.))
                                            .rounded_full()
                                            .bg(if current { m.primary } else { m.secondary_container })
                                            .flex()
                                            .items_center()
                                            .justify_center()
                                            .child(icon(
                                                IconName::Server,
                                                20.,
                                                if current { m.on_primary } else { m.on_secondary_container },
                                            )),
                                    )
                                    .child(
                                        div()
                                            .flex()
                                            .flex_col()
                                            .flex_1()
                                            .min_w_0()
                                            .child(div().body_large().truncate().child(saved.name.clone()))
                                            .child(
                                                div().body_small().text_color(m.on_surface_variant).truncate().child(
                                                    if saved.name != saved.bootstrap {
                                                        format!("{} · {when}", saved.bootstrap)
                                                    } else {
                                                        when
                                                    },
                                                ),
                                            ),
                                    )
                                    .when(current, |el| {
                                        el.child(pill("Connecté", m.success_container, m.on_success_container))
                                    })
                                    .child(
                                        IconBtn::new(("rename", index), IconName::Pencil)
                                            .dense()
                                            .tooltip("Renommer")
                                            .on_click(cx.listener(move |this, _, window, cx| {
                                                cx.stop_propagation();
                                                this.rename(rename.clone(), window, cx)
                                            })),
                                    )
                                    .child(
                                        IconBtn::new(("forget", index), IconName::Trash)
                                            .dense()
                                            .tooltip("Oublier")
                                            .on_click(move |_, _, cx| {
                                                cx.stop_propagation();
                                                AppState::global(cx).update(cx, |state, cx| {
                                                    let _ = state.storage.delete_connection(id);
                                                    state.connections_rev += 1;
                                                    cx.notify();
                                                });
                                            }),
                                    )
                                    .on_click(cx.listener(move |this, _, window, cx| {
                                        this.use_saved(bootstrap.clone(), window, cx)
                                    }))
                            }),
                        )),
                ),
        )
    }
}

struct RenameDialog {
    shell: WeakEntity<Shell>,
    saved: SavedConnection,
    name: Entity<InputState>,
}

impl RenameDialog {
    fn new(shell: WeakEntity<Shell>, saved: SavedConnection, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let name = input_state("Nom de la connexion", saved.name.clone(), window, cx);
        name.update(cx, |input, cx| input.focus(window, cx));
        Self { shell, saved, name }
    }

    fn save(&mut self, cx: &mut Context<Self>) {
        let name = self.name.read(cx).value().trim().to_string();
        let name = if name.is_empty() { self.saved.bootstrap.clone() } else { name };
        let id = self.saved.id;
        AppState::global(cx).update(cx, |state, cx| {
            let _ = state.storage.rename_connection(id, &name);
            state.connections_rev += 1;
            cx.notify();
        });
        let _ = self.shell.update(cx, |shell, cx| shell.close_dialog(cx));
    }
}

impl Render for RenameDialog {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let shell = self.shell.clone();
        dialog_frame(
            &m,
            Some(IconName::Pencil),
            "Renommer la connexion",
            420.,
            div()
                .pt(px(8.))
                .child(TextField::new(&self.name).label("Nom").label_bg(m.surface_container_high))
                .child(div().pt(px(8.)).body_small().child(self.saved.bootstrap.clone())),
            vec![
                Btn::text("cancel", "Annuler")
                    .on_click(move |_, _, cx| {
                        let _ = shell.update(cx, |shell, cx| shell.close_dialog(cx));
                    })
                    .into_any_element(),
                Btn::filled("save", "Enregistrer")
                    .on_click(cx.listener(|this, _, _, cx| this.save(cx)))
                    .into_any_element(),
            ],
        )
    }
}
