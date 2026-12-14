use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;

use gpui_kit::assets::IconName;
use gpui_kit::component::input::{InputEvent, InputState};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::mcp::{self, McpSettings, TOOL_DESCRIPTIONS, new_token};

use super::{header, page};
use crate::shell::{PageKind, Shell};
use crate::state::{AppState, UpdateState, spawn_blocking};
use crate::theme::{M3, M3Ext, SEEDS, ThemePreference};
use crate::ui::dialog::ConfirmDialog;
use crate::ui::m3::{
    Btn, Checkbox, IconBtn, Segmented, Tone, TypeScale, banner, card, divider, icon, pill, switch_row,
};
use crate::ui::text_field::{TextField, input_state};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tab {
    General,
    Topics,
    Mcp,
    Updates,
}

pub struct SettingsPage {
    shell: WeakEntity<Shell>,
    tab: Tab,
    topic_count: Entity<InputState>,
    all_count: Entity<InputState>,
    max_rows: Entity<InputState>,
    mcp_port: Entity<InputState>,
    mcp_draft: McpSettings,
    show_token: bool,
    selected_topics: HashSet<String>,
    clear_results: HashMap<String, Result<(), String>>,
    clearing: bool,
    last_mcp_revision: u64,
    _subscriptions: Vec<Subscription>,
}

impl SettingsPage {
    pub fn new(shell: WeakEntity<Shell>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let state = AppState::global(cx);
        let prefs = state.read(cx).prefs.clone();
        let mcp_draft = state.read(cx).mcp_settings.clone();
        let topic_count = input_state("50", prefs.topic_count.to_string(), window, cx);
        let all_count = input_state("5", prefs.all_count.to_string(), window, cx);
        let max_rows = input_state("2000", prefs.max_rows.to_string(), window, cx);
        let mcp_port = input_state("4318", mcp_draft.port.to_string(), window, cx);
        let mut subscriptions = vec![cx.observe(&state, |_, _, cx| cx.notify())];
        for (input, field) in [(&topic_count, 0u8), (&all_count, 1), (&max_rows, 2)] {
            subscriptions.push(cx.subscribe(input, move |_, input, event: &InputEvent, cx| {
                if !matches!(event, InputEvent::Change) {
                    return;
                }
                let Ok(value) = input.read(cx).value().trim().parse::<usize>() else {
                    return;
                };
                AppState::global(cx).update(cx, |state, cx| {
                    match field {
                        0 => state.prefs.topic_count = value.clamp(1, 100_000),
                        1 => state.prefs.all_count = value.clamp(1, 10_000),
                        _ => state.prefs.max_rows = value.clamp(100, 200_000),
                    }
                    state.save_prefs();
                    cx.notify();
                });
            }));
        }
        // Poll the MCP status (tool calls) while the page is alive.
        cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(std::time::Duration::from_secs(1)).await;
                let alive = this
                    .update(cx, |this, cx| {
                        let revision = AppState::global(cx).read(cx).mcp_status.revision.load(Ordering::Relaxed);
                        if revision != this.last_mcp_revision {
                            this.last_mcp_revision = revision;
                            cx.notify();
                        }
                    })
                    .is_ok();
                if !alive {
                    break;
                }
            }
        })
        .detach();
        Self {
            shell,
            tab: Tab::General,
            topic_count,
            all_count,
            max_rows,
            mcp_port,
            mcp_draft,
            show_token: false,
            selected_topics: HashSet::new(),
            clear_results: HashMap::new(),
            clearing: false,
            last_mcp_revision: 0,
            _subscriptions: subscriptions,
        }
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
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.tab = value;
                    cx.notify();
                }))
        };
        div()
            .flex()
            .border_b_1()
            .border_color(m.outline_variant)
            .child(tab("s-general", "Général", IconName::Settings2, Tab::General, cx))
            .child(tab("s-topics", "Vider des topics", IconName::Eraser, Tab::Topics, cx))
            .child(tab("s-mcp", "Serveur MCP", IconName::Bot, Tab::Mcp, cx))
            .child(tab("s-updates", "Mises à jour", IconName::CircleArrowUp, Tab::Updates, cx))
    }

    fn section(m: &M3, icon_name: IconName, title: &'static str, subtitle: &'static str) -> Div {
        div()
            .flex()
            .items_center()
            .gap(px(12.))
            .child(
                div()
                    .size(px(40.))
                    .rounded(px(12.))
                    .bg(m.secondary_container)
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(icon(icon_name, 20., m.on_secondary_container)),
            )
            .child(
                div()
                    .flex()
                    .flex_col()
                    .child(div().title_medium().child(title))
                    .child(div().body_small().text_color(m.on_surface_variant).child(subtitle)),
            )
    }

    fn render_general(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let state = AppState::global(cx).read(cx);
        let prefs = state.prefs.clone();
        let theme_index = ThemePreference::ALL.iter().position(|p| *p == prefs.theme).unwrap_or(0);
        let bg = m.surface_container_low;
        div()
            .flex()
            .flex_col()
            .gap(px(16.))
            .child(
                card(m)
                    .gap(px(16.))
                    .child(Self::section(
                        m,
                        IconName::Palette,
                        "Apparence",
                        "Material Design 3 · couleurs dynamiques générées depuis une couleur source",
                    ))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(16.))
                            .child(div().w(px(140.)).body_large().child("Thème"))
                            .child(
                                Segmented::new("theme-mode", theme_index)
                                    .item("Système", Some(IconName::Maximize))
                                    .item("Clair", Some(IconName::Sun))
                                    .item("Sombre", Some(IconName::Moon))
                                    .on_select(|index: &usize, window, cx| {
                                        let preference = ThemePreference::ALL[*index];
                                        let state = AppState::global(cx);
                                        let seed = state.read(cx).prefs.seed;
                                        state.update(cx, |state, cx| state.set_theme(preference, seed, window, cx));
                                    }),
                            ),
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(16.))
                            .child(div().w(px(140.)).body_large().child("Couleur source"))
                            .child(div().flex().gap(px(10.)).children(SEEDS.iter().enumerate().map(
                                |(index, (name, seed))| {
                                    let seed = *seed;
                                    let selected = prefs.seed == seed;
                                    let color: Hsla = rgb(seed).into();
                                    div()
                                        .id(("seed", index))
                                        .size(px(36.))
                                        .rounded_full()
                                        .bg(color)
                                        .flex()
                                        .items_center()
                                        .justify_center()
                                        .cursor_pointer()
                                        .when(selected, |el| el.border_2().border_color(m.on_surface))
                                        .hover(|s| s.opacity(0.85))
                                        .child(div().when(selected, |el| {
                                            el.child(icon(IconName::Check, 18., gpui_kit::white()))
                                        }))
                                        .tooltip({
                                            let name: SharedString = (*name).into();
                                            move |window, cx| {
                                                gpui_kit::component::tooltip::Tooltip::new(name.clone())
                                                    .build(window, cx)
                                            }
                                        })
                                        .on_click(move |_, window, cx| {
                                            let state = AppState::global(cx);
                                            let preference = state.read(cx).prefs.theme;
                                            state.update(cx, |state, cx| state.set_theme(preference, seed, window, cx));
                                        })
                                },
                            ))),
                    ),
            )
            .child(
                card(m)
                    .gap(px(16.))
                    .child(Self::section(
                        m,
                        IconName::MessagesSquare,
                        "Messages",
                        "Valeurs par défaut des vues de messages",
                    ))
                    .child(
                        div()
                            .flex()
                            .gap(px(12.))
                            .pt(px(6.))
                            .child(
                                div()
                                    .w(px(220.))
                                    .child(TextField::new(&self.topic_count).label("Derniers N (topic)").label_bg(bg)),
                            )
                            .child(div().w(px(220.)).child(
                                TextField::new(&self.all_count).label("Derniers N par topic (tous)").label_bg(bg),
                            ))
                            .child(div().w(px(220.)).child(
                                TextField::new(&self.max_rows).label("Lignes affichées au maximum").label_bg(bg),
                            )),
                    )
                    .child(switch_row(
                        "auto-live",
                        "Démarrer le live automatiquement",
                        Some("À l'ouverture d'un topic ou de la vue Messages".into()),
                        prefs.auto_live,
                        false,
                        cx,
                        |value: &bool, _, cx| {
                            let value = *value;
                            AppState::global(cx).update(cx, |state, cx| {
                                state.prefs.auto_live = value;
                                state.save_prefs();
                                cx.notify();
                            })
                        },
                    ))
                    .child(switch_row(
                        "show-internal",
                        "Afficher les topics internes",
                        Some("Topics commençant par « _ » (__consumer_offsets…)".into()),
                        prefs.show_internal_topics,
                        false,
                        cx,
                        |value: &bool, _, cx| {
                            let value = *value;
                            AppState::global(cx).update(cx, |state, cx| {
                                state.prefs.show_internal_topics = value;
                                state.save_prefs();
                                cx.notify();
                            })
                        },
                    )),
            )
            .child(
                card(m)
                    .gap(px(12.))
                    .child(Self::section(m, IconName::Cable, "Connexion", "Comportement au démarrage"))
                    .child(switch_row(
                        "auto-connect-settings",
                        "Se reconnecter au dernier broker au démarrage",
                        None,
                        prefs.auto_connect,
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
                    )),
            )
            .child(
                card(m)
                    .gap(px(12.))
                    .child(Self::section(
                        m,
                        IconName::Database,
                        "Données",
                        "Base SQLite et journal à côté de l'exécutable",
                    ))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(8.))
                            .child(
                                div()
                                    .flex_1()
                                    .body_medium()
                                    .font_family("Consolas")
                                    .truncate()
                                    .child(kafkaui_core::paths::db_path().display().to_string()),
                            )
                            .child(
                                Btn::text("open-data", "Ouvrir le dossier")
                                    .dense()
                                    .icon(IconName::FolderOpen)
                                    .on_click(|_, _, cx| {
                                        let dir = kafkaui_core::paths::data_dir();
                                        cx.open_url(&format!(
                                            "file:///{}",
                                            dir.display().to_string().replace('\\', "/")
                                        ));
                                    }),
                            ),
                    ),
            )
    }

    fn render_topics(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let state = AppState::global(cx).read(cx);
        if !state.is_connected() {
            return super::not_connected(m, self.shell.clone()).into_any_element();
        }
        let topics: Vec<_> =
            state.topics.iter().filter(|t| state.prefs.show_internal_topics || !t.internal).cloned().collect();
        let selected = self.selected_topics.len();
        div()
            .flex()
            .flex_col()
            .gap(px(12.))
            .child(banner(
                m,
                Tone::Warning,
                "Supprime définitivement tous les messages des topics sélectionnés (les offsets restent, les données disparaissent du log). Action irréversible.",
            ))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(8.))
                    .child(
                        Btn::text("select-all", "Tout sélectionner")
                            .dense()
                            .disabled(self.clearing)
                            .on_click(cx.listener(|this, _, _, cx| {
                                let state = AppState::global(cx).read(cx);
                                this.selected_topics = state
                                    .topics
                                    .iter()
                                    .filter(|t| state.prefs.show_internal_topics || !t.internal)
                                    .map(|t| t.name.clone())
                                    .collect();
                                cx.notify();
                            })),
                    )
                    .child(
                        Btn::text("select-none", "Tout désélectionner")
                            .dense()
                            .disabled(self.clearing)
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.selected_topics.clear();
                                cx.notify();
                            })),
                    )
                    .child(div().flex_1())
                    .child(
                        Btn::danger("clear-selected", format!("Vider {selected} topic(s)"))
                            .icon(IconName::Eraser)
                            .disabled(selected == 0)
                            .loading(self.clearing)
                            .on_click(cx.listener(|this, _, _, cx| this.confirm_clear(cx))),
                    ),
            )
            .child(
                div()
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
                            .child(div().w(px(56.)))
                            .child(div().flex_1().label_large().text_color(m.on_surface_variant).child("Nom"))
                            .child(div().w(px(110.)).label_large().text_color(m.on_surface_variant).child("Partitions"))
                            .child(div().w(px(110.)).label_large().text_color(m.on_surface_variant).child("Réplication"))
                            .child(div().w(px(260.)).label_large().text_color(m.on_surface_variant).child("Résultat")),
                    )
                    .children(topics.into_iter().enumerate().map(|(index, topic)| {
                        let checked = self.selected_topics.contains(&topic.name);
                        let name = topic.name.clone();
                        let result = self.clear_results.get(&topic.name).cloned();
                        div()
                            .flex()
                            .items_center()
                            .min_h(px(44.))
                            .border_t_1()
                            .border_color(m.outline_variant.opacity(0.35))
                            .child(
                                div().w(px(56.)).flex().justify_center().child(
                                    Checkbox::new(("clear-check", index), checked)
                                        .disabled(self.clearing)
                                        .on_change(cx.listener(move |this, value: &bool, _, cx| {
                                            if *value {
                                                this.selected_topics.insert(name.clone());
                                            } else {
                                                this.selected_topics.remove(&name);
                                            }
                                            cx.notify();
                                        })),
                                ),
                            )
                            .child(div().flex_1().body_medium().truncate().child(topic.name.clone()))
                            .child(div().w(px(110.)).body_medium().child(topic.partitions.to_string()))
                            .child(div().w(px(110.)).body_medium().child(topic.replication_factor.to_string()))
                            .child(div().w(px(260.)).pr(px(12.)).map(|el| match result {
                                None => el.body_medium().text_color(m.on_surface_variant).child("—"),
                                Some(Ok(())) => el.child(
                                    div()
                                        .flex()
                                        .items_center()
                                        .gap(px(6.))
                                        .text_color(m.success)
                                        .body_medium()
                                        .child(icon(IconName::CircleCheck, 16., m.success))
                                        .child("Vidé"),
                                ),
                                Some(Err(error)) => el.body_small().text_color(m.error).child(error),
                            }))
                    })),
            )
            .into_any_element()
    }

    fn confirm_clear(&mut self, cx: &mut Context<Self>) {
        let topics: Vec<String> = self.selected_topics.iter().cloned().collect();
        let count = topics.len();
        let page = cx.entity().downgrade();
        let shell = self.shell.clone();
        let dialog = cx.new(|cx| {
            ConfirmDialog::new(
                shell.clone(),
                "Vider les topics sélectionnés ?",
                format!("{count} topic(s) seront vidés définitivement. Cette action est irréversible."),
                "Vider",
                true,
                IconName::Eraser,
                move |_, cx| {
                    let topics = topics.clone();
                    let _ = page.update(cx, |this, cx| this.clear_topics(topics, cx));
                },
                cx,
            )
        });
        let _ = self.shell.update(cx, |shell, cx| shell.open_dialog(dialog, cx));
    }

    fn clear_topics(&mut self, topics: Vec<String>, cx: &mut Context<Self>) {
        let Some(client) = AppState::global(cx).read(cx).client() else {
            return;
        };
        self.clearing = true;
        self.clear_results.clear();
        cx.notify();
        spawn_blocking(
            cx,
            move || {
                topics
                    .into_iter()
                    .map(|topic| {
                        let result = client.clear_topic(&topic).map_err(|e| e.to_string());
                        (topic, result)
                    })
                    .collect::<Vec<_>>()
            },
            |this, results, cx| {
                this.clearing = false;
                let failed = results.iter().filter(|(_, r)| r.is_err()).count();
                let total = results.len();
                this.clear_results = results.into_iter().collect();
                AppState::global(cx).update(cx, |state, cx| {
                    if failed == 0 {
                        state.toast(format!("{total} topic(s) vidé(s)"), Tone::Success, cx);
                    } else {
                        state.toast(format!("{failed} topic(s) en erreur sur {total}"), Tone::Error, cx);
                    }
                    state.refresh_topics(cx);
                });
                cx.notify();
            },
        );
    }

    fn render_mcp(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let state = AppState::global(cx).read(cx);
        let running = state.mcp_running();
        let status = state.mcp_status.clone();
        let url = status.url().unwrap_or_else(|| self.mcp_draft.url());
        let token = self.mcp_draft.token.clone();
        let masked: String = "•".repeat(token.len().min(24));
        let bg = m.surface_container_low;
        let calls = status.tool_calls.load(Ordering::Relaxed);
        let last_tool = status.last_tool();
        let error = status.last_error();
        let config = mcp::client_config(&url, &token);
        let copy_url = url.clone();
        let copy_token = token.clone();
        div()
            .flex()
            .flex_col()
            .gap(px(16.))
            .child(
                card(m)
                    .gap(px(16.))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(12.))
                            .child(Self::section(
                                m,
                                IconName::Bot,
                                "Serveur MCP (outils IA)",
                                "Expose le Kafka connecté à un assistant IA via le Model Context Protocol (HTTP)",
                            ))
                            .child(div().flex_1())
                            .child(if running {
                                pill("En écoute", m.success_container, m.on_success_container)
                            } else {
                                pill("Arrêté", m.surface_container_highest, m.on_surface_variant)
                            }),
                    )
                    .when_some(error, |el, error| el.child(banner(m, Tone::Error, error)))
                    .child(switch_row(
                        "mcp-enabled",
                        "Activer le serveur MCP",
                        Some("Démarre automatiquement avec l'application".into()),
                        self.mcp_draft.enabled,
                        false,
                        cx,
                        {
                            let page = cx.entity().downgrade();
                            move |value: &bool, _, cx| {
                                let value = *value;
                                let _ = page.update(cx, |this, cx| {
                                    this.mcp_draft.enabled = value;
                                    cx.notify();
                                });
                            }
                        },
                    ))
                    .child(switch_row(
                        "mcp-writes",
                        "Autoriser l'écriture (produce_message)",
                        Some("Laissez désactivé pour une exploration en lecture seule".into()),
                        self.mcp_draft.writes_enabled,
                        false,
                        cx,
                        {
                            let page = cx.entity().downgrade();
                            move |value: &bool, _, cx| {
                                let value = *value;
                                let _ = page.update(cx, |this, cx| {
                                    this.mcp_draft.writes_enabled = value;
                                    cx.notify();
                                });
                            }
                        },
                    ))
                    .child(divider(m))
                    .child(
                        div()
                            .flex()
                            .gap(px(12.))
                            .pt(px(6.))
                            .child(
                                div()
                                    .w(px(160.))
                                    .child(TextField::new(&self.mcp_port).label("Port local").label_bg(bg).supporting("0 = port libre")),
                            )
                            .child(
                                div().flex_1().child(
                                    div()
                                        .flex()
                                        .flex_col()
                                        .gap(px(4.))
                                        .child(div().label_medium().text_color(m.on_surface_variant).child("URL du serveur"))
                                        .child(
                                            div()
                                                .flex()
                                                .items_center()
                                                .gap(px(8.))
                                                .h(px(48.))
                                                .px(px(14.))
                                                .rounded(px(8.))
                                                .bg(m.surface_container_highest)
                                                .child(div().flex_1().font_family("Consolas").text_size(px(13.)).truncate().child(url.clone()))
                                                .child(IconBtn::new("copy-url", IconName::Copy).dense().tooltip("Copier l'URL").on_click(
                                                    move |_, _, cx| cx.write_to_clipboard(ClipboardItem::new_string(copy_url.clone())),
                                                )),
                                        ),
                                ),
                            ),
                    )
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap(px(4.))
                            .child(div().label_medium().text_color(m.on_surface_variant).child("Jeton (Authorization: Bearer)"))
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .gap(px(8.))
                                    .h(px(48.))
                                    .px(px(14.))
                                    .rounded(px(8.))
                                    .bg(m.surface_container_highest)
                                    .child(div().flex_1().font_family("Consolas").text_size(px(13.)).truncate().child(
                                        if self.show_token { token.clone() } else { masked },
                                    ))
                                    .child(
                                        IconBtn::new("toggle-token", if self.show_token { IconName::EyeOff } else { IconName::Eye })
                                            .dense()
                                            .tooltip(if self.show_token { "Masquer" } else { "Afficher" })
                                            .on_click(cx.listener(|this, _, _, cx| {
                                                this.show_token = !this.show_token;
                                                cx.notify();
                                            })),
                                    )
                                    .child(IconBtn::new("copy-token", IconName::Copy).dense().tooltip("Copier le jeton").on_click(
                                        move |_, _, cx| cx.write_to_clipboard(ClipboardItem::new_string(copy_token.clone())),
                                    ))
                                    .child(
                                        IconBtn::new("regen-token", IconName::RefreshCw)
                                            .dense()
                                            .tooltip("Régénérer (invalide l'ancien jeton)")
                                            .on_click(cx.listener(|this, _, _, cx| {
                                                this.mcp_draft.token = new_token();
                                                cx.notify();
                                            })),
                                    ),
                            ),
                    )
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(8.))
                            .child(
                                Btn::filled("mcp-apply", "Appliquer et redémarrer")
                                    .icon(IconName::Play)
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        let port = this.mcp_port.read(cx).value().trim().parse::<u16>().unwrap_or(mcp::DEFAULT_PORT);
                                        this.mcp_draft.port = port;
                                        let settings = this.mcp_draft.clone();
                                        AppState::global(cx).update(cx, |state, cx| {
                                            state.apply_mcp_settings(settings, cx);
                                            let message = if state.mcp_running() {
                                                ("Serveur MCP démarré", Tone::Success)
                                            } else if state.mcp_settings.enabled {
                                                ("Le serveur MCP n'a pas pu démarrer", Tone::Error)
                                            } else {
                                                ("Serveur MCP désactivé", Tone::Info)
                                            };
                                            state.toast(message.0, message.1, cx);
                                        });
                                        let draft = AppState::global(cx).read(cx).mcp_settings.clone();
                                        this.mcp_draft = draft;
                                        cx.notify();
                                    })),
                            )
                            .child(
                                Btn::outlined("mcp-stop", "Arrêter")
                                    .icon(IconName::Square)
                                    .disabled(!running)
                                    .on_click(|_, _, cx| AppState::global(cx).update(cx, |state, cx| state.stop_mcp(cx))),
                            )
                            .child(div().flex_1())
                            .child(
                                Btn::text("copy-config", "Copier la config client (mcp.json)")
                                    .icon(IconName::Clipboard)
                                    .on_click(move |_, _, cx| {
                                        cx.write_to_clipboard(ClipboardItem::new_string(config.clone()));
                                        AppState::global(cx).update(cx, |state, cx| state.toast("Configuration copiée", Tone::Success, cx));
                                    }),
                            ),
                    ),
            )
            .child(
                card(m)
                    .gap(px(8.))
                    .child(div().title_medium().child("Outils exposés à l'IA"))
                    .children(TOOL_DESCRIPTIONS.iter().map(|(name, description)| {
                        div()
                            .flex()
                            .items_center()
                            .gap(px(12.))
                            .py(px(4.))
                            .child(
                                div()
                                    .w(px(170.))
                                    .font_family("Consolas")
                                    .text_size(px(13.))
                                    .text_color(m.primary)
                                    .child(*name),
                            )
                            .child(div().flex_1().body_medium().text_color(m.on_surface_variant).child(*description))
                    }))
                    .child(divider(m))
                    .child(div().body_small().text_color(m.on_surface_variant).child(format!(
                        "Appels reçus depuis le démarrage : {calls}{}",
                        last_tool.map(|t| format!(" · dernier : {t}")).unwrap_or_default()
                    ))),
            )
            .child(
                card(m)
                    .gap(px(8.))
                    .child(div().title_medium().child("Connexion depuis VS Code / Claude / MCP Inspector"))
                    .child(
                        div()
                            .p(px(12.))
                            .rounded(px(10.))
                            .bg(m.surface_container_highest)
                            .font_family("Consolas")
                            .text_size(px(12.))
                            .child(format!(
                                "npx @modelcontextprotocol/inspector --url {url} --header \"Authorization: Bearer <jeton>\""
                            )),
                    )
                    .child(div().body_small().text_color(m.on_surface_variant).child(
                        "Le jeton est requis sur chaque requête ; « Régénérer » invalide l'ancien (pensez à appliquer).",
                    )),
            )
    }

    fn render_updates(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let state = AppState::global(cx).read(cx);
        let auto = state.prefs.auto_check_updates;
        let (status, tone) = match &state.update {
            UpdateState::Idle => ("Aucune vérification effectuée.".to_string(), None),
            UpdateState::Checking => ("Vérification en cours…".to_string(), Some(Tone::Info)),
            UpdateState::UpToDate => ("KafkaUI est à jour.".to_string(), Some(Tone::Success)),
            UpdateState::Available(release) => {
                (format!("La version {} est disponible.", release.version), Some(Tone::Info))
            }
            UpdateState::Downloading(release, fraction) => {
                (format!("Téléchargement de la v{} ({:.0} %)…", release.version, fraction * 100.), Some(Tone::Info))
            }
            UpdateState::Installing(_) => ("Installation…".to_string(), Some(Tone::Info)),
            UpdateState::Failed(error) => (error.clone(), Some(Tone::Error)),
        };
        let available = matches!(state.update, UpdateState::Available(_));
        let checking = matches!(state.update, UpdateState::Checking);
        div().flex().flex_col().gap(px(16.)).child(
            card(m)
                .gap(px(16.))
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap(px(16.))
                        .child(img(crate::assets::LOGO_PATH).size(px(56.)).rounded(px(14.)))
                        .child(div().flex().flex_col().flex_1().child(div().title_large().child("KafkaUI")).child(
                            div().body_medium().text_color(m.on_surface_variant).child(format!(
                                "Version {} · Rust / GPUI · Material Design 3",
                                kafkaui_core::APP_VERSION
                            )),
                        ))
                        .child(Btn::text("open-releases", "Notes de version").icon(IconName::ExternalLink).on_click(
                            |_, _, cx| {
                                cx.open_url(&format!("https://github.com/{}/releases", kafkaui_core::GITHUB_REPO))
                            },
                        )),
                )
                .map(|el| match tone {
                    Some(tone) => el.child(banner(m, tone, status)),
                    None => el.child(div().body_medium().text_color(m.on_surface_variant).child(status)),
                })
                .child(
                    div()
                        .flex()
                        .gap(px(8.))
                        .child(
                            Btn::filled("check-now", "Rechercher des mises à jour")
                                .icon(IconName::RefreshCw)
                                .loading(checking)
                                .on_click(|_, _, cx| {
                                    AppState::global(cx).update(cx, |state, cx| state.check_updates(true, cx))
                                }),
                        )
                        .when(available, |el| {
                            el.child(
                                Btn::tonal("show-update", "Voir la mise à jour").icon(IconName::Download).on_click(
                                    |_, _, cx| {
                                        AppState::global(cx).update(cx, |state, cx| {
                                            state.update_card_open = true;
                                            cx.notify();
                                        })
                                    },
                                ),
                            )
                        }),
                )
                .child(switch_row(
                    "auto-updates",
                    "Vérifier automatiquement au démarrage",
                    Some("Les mises à jour proviennent des releases GitHub du projet".into()),
                    auto,
                    false,
                    cx,
                    |value: &bool, _, cx| {
                        let value = *value;
                        AppState::global(cx).update(cx, |state, cx| {
                            state.prefs.auto_check_updates = value;
                            state.save_prefs();
                            cx.notify();
                        })
                    },
                )),
        )
    }
}

impl Render for SettingsPage {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let content = match self.tab {
            Tab::General => self.render_general(&m, cx).into_any_element(),
            Tab::Topics => self.render_topics(&m, cx).into_any_element(),
            Tab::Mcp => self.render_mcp(&m, cx).into_any_element(),
            Tab::Updates => self.render_updates(&m, cx).into_any_element(),
        };
        page("settings-page")
            .child(header(&m, "Réglages", None, vec![], Some(PageKind::Settings)))
            .child(self.render_tabs(&m, cx))
            .child(div().max_w(px(1100.)).w_full().child(content))
    }
}
