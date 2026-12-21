//! "Schémas" page: chooses the `.proto` folder shared by every page (producer,
//! shortcuts, watches), the JSON key style, and browses the messages with
//! their fields and a JSON example.

use std::rc::Rc;
use std::sync::Arc;

use gpui_kit::assets::IconName;
use gpui_kit::component::input::{Editor, EditorState, InputEvent, InputState};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::proto::{FieldKind, JsonKeyStyle, ProtoCatalog, ProtoField, short_name};

use super::{header, page_fixed};
use crate::schemas::{SchemaStore, key_style_selector};
use crate::shell::{PageKind, Shell};
use crate::state::AppState;
use crate::theme::{M3, M3Ext, state_layer};
use crate::ui::m3::{
    Btn, IconBtn, Tone, TypeScale, banner, card, empty_state, icon, linear_progress, pill, tooltip_fn,
};
use crate::ui::text_field::{TextField, input_state};

pub struct SchemasPage {
    shell: WeakEntity<Shell>,
    folder: Entity<InputState>,
    search: Entity<InputState>,
    selected: Option<String>,
    example: Entity<EditorState>,
    example_for: Option<(String, JsonKeyStyle, usize)>,
    scroll: UniformListScrollHandle,
    seen_folder: String,
    _subscriptions: Vec<Subscription>,
}

impl SchemasPage {
    pub fn new(shell: WeakEntity<Shell>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let store = SchemaStore::global(cx);
        store.update(cx, |store, cx| store.refresh_quietly(cx));
        let folder_value = store.read(cx).folder.clone();
        let folder = input_state(r"C:\chemin\vers\les\proto", folder_value.clone(), window, cx);
        let search = input_state("Nom, package ou fichier", "", window, cx);
        let example = cx.new(|cx| EditorState::new(window, cx).language("json").line_number(true));
        let subscriptions = vec![
            // Theme changes go through AppState.
            cx.observe(&AppState::global(cx), |_, _, cx| cx.notify()),
            cx.observe_in(&store, window, |this: &mut Self, store, window, cx| {
                let folder = store.read(cx).folder.clone();
                if folder != this.seen_folder {
                    this.seen_folder = folder.clone();
                    this.folder.update(cx, |input, cx| input.set_value(folder, window, cx));
                }
                this.ensure_selection(cx);
                cx.notify();
            }),
            cx.subscribe(&folder, |this: &mut Self, _, event: &InputEvent, cx| {
                if matches!(event, InputEvent::PressEnter { .. }) {
                    this.load(false, cx);
                }
            }),
            cx.subscribe(&search, |this: &mut Self, _, event: &InputEvent, cx| {
                if matches!(event, InputEvent::Change) {
                    this.scroll.scroll_to_item(0, ScrollStrategy::Top);
                    // The detail follows the filter.
                    let filtered = this.filtered(cx);
                    if !this.selected.as_ref().is_some_and(|s| filtered.iter().any(|n| n.as_ref() == s))
                        && let Some(first) = filtered.first()
                    {
                        this.selected = Some(first.to_string());
                    }
                    cx.notify();
                }
            }),
        ];
        let mut page = Self {
            shell,
            folder,
            search,
            selected: None,
            example,
            example_for: None,
            scroll: UniformListScrollHandle::new(),
            seen_folder: folder_value,
            _subscriptions: subscriptions,
        };
        page.ensure_selection(cx);
        page
    }

    fn load(&mut self, force: bool, cx: &mut Context<Self>) {
        let folder = self.folder.read(cx).value().to_string();
        SchemaStore::global(cx).update(cx, |store, cx| store.load(folder, force, true, cx));
    }

    /// Keeps a valid selection (first message by default).
    fn ensure_selection(&mut self, cx: &App) {
        let store = SchemaStore::global(cx).read(cx);
        if self.selected.as_deref().is_some_and(|name| store.has(name)) {
            return;
        }
        self.selected = store.names().first().map(|name| name.to_string());
    }

    fn filtered(&self, cx: &App) -> Vec<SharedString> {
        let store = SchemaStore::global(cx).read(cx);
        let names = store.names();
        let query = self.search.read(cx).value().trim().to_lowercase();
        if query.is_empty() {
            return names.as_ref().clone();
        }
        let catalog = store.catalog.clone();
        names
            .iter()
            .filter(|name| {
                name.to_lowercase().contains(&query)
                    || catalog
                        .as_ref()
                        .and_then(|c| c.sources.get(name.as_ref()))
                        .is_some_and(|file| file.to_lowercase().contains(&query))
            })
            .cloned()
            .collect()
    }

    fn select(&mut self, name: String, cx: &mut Context<Self>) {
        let filtered = self.filtered(cx);
        if let Some(index) = filtered.iter().position(|n| n.as_ref() == name) {
            self.scroll.scroll_to_item(index, ScrollStrategy::Center);
        }
        self.selected = Some(name);
        cx.notify();
    }

    fn sync_example(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let store = SchemaStore::global(cx).read(cx);
        let catalog_id = store.catalog.as_ref().map(|c| Arc::as_ptr(c) as usize).unwrap_or(0);
        let key = self.selected.clone().map(|name| (name, store.key_style, catalog_id));
        if key == self.example_for {
            return;
        }
        let text = self.selected.as_deref().and_then(|name| store.template(name)).unwrap_or_default();
        self.example_for = key;
        self.example.update(cx, |editor, cx| editor.set_value(text, window, cx));
    }

    // ------------------------------------------------------------- render

    fn render_folder_card(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let store = SchemaStore::global(cx).read(cx);
        let bg = m.surface_container_low;
        let summary = store
            .catalog
            .as_ref()
            .map(|c| (c.messages.len(), c.enums.len(), c.files.len(), c.root.display().to_string()));
        card(m)
            .gap(px(14.))
            .child(
                div()
                    .flex()
                    .items_end()
                    .gap(px(12.))
                    .child(
                        div().flex_1().min_w_0().child(
                            TextField::new(&self.folder)
                                .label("Dossier des fichiers .proto (sous-dossiers inclus)")
                                .leading(IconName::FolderCode)
                                .label_bg(bg)
                                .trailing(
                                    IconBtn::new("schemas-browse", IconName::FolderOpen)
                                        .dense()
                                        .tooltip("Parcourir…")
                                        .on_click(|_, _, cx| {
                                            SchemaStore::global(cx).update(cx, |store, cx| store.browse(cx))
                                        }),
                                ),
                        ),
                    )
                    .child(
                        Btn::tonal("schemas-load", "Charger")
                            .icon(IconName::Download)
                            .loading(store.loading)
                            .on_click(cx.listener(|this, _, _, cx| this.load(false, cx))),
                    )
                    .child(
                        Btn::text("schemas-reload", "Recharger")
                            .icon(IconName::RotateCcw)
                            .disabled(store.loading)
                            .tooltip("Relire tous les fichiers .proto")
                            .on_click(cx.listener(|this, _, _, cx| this.load(true, cx))),
                    )
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap(px(4.))
                            .child(div().label_small().text_color(m.on_surface_variant).child("Format des clés JSON"))
                            .child(key_style_selector("schemas-key-style", store.key_style)),
                    ),
            )
            .when(store.loading, |el| el.child(linear_progress("schemas-loading", None, m)))
            .when_some(store.error.clone(), |el, error| el.child(banner(m, Tone::Error, error)))
            .when_some(summary, |el, (messages, enums, files, root)| {
                el.child(
                    div()
                        .flex()
                        .items_center()
                        .gap(px(8.))
                        .child(pill(format!("{messages} message(s)"), m.primary_container, m.on_primary_container))
                        .child(pill(format!("{enums} enum(s)"), m.secondary_container, m.on_secondary_container))
                        .child(pill(
                            format!("{files} fichier(s) .proto"),
                            m.surface_container_highest,
                            m.on_surface_variant,
                        ))
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .truncate()
                                .body_small()
                                .text_color(m.on_surface_variant)
                                .child(format!("Utilisés par le Producer et les Templates · {root}")),
                        ),
                )
            })
    }

    fn render_list(&self, m: &M3, cx: &mut Context<Self>) -> impl IntoElement {
        let names = Rc::new(self.filtered(cx));
        let store = SchemaStore::global(cx).read(cx);
        let total = store.names().len();
        let catalog = store.catalog.clone();
        let selected = self.selected.clone();
        let entity = cx.entity();
        let m = *m;
        let count = names.len();
        let list = if names.is_empty() {
            div()
                .flex_1()
                .flex()
                .items_center()
                .justify_center()
                .body_medium()
                .text_color(m.on_surface_variant)
                .child("Aucun message ne correspond.")
                .into_any_element()
        } else {
            uniform_list("schemas-list", count, move |range, _window, _cx| {
                range
                    .map(|index| {
                        let name = names[index].clone();
                        let is_selected = selected.as_deref() == Some(name.as_ref());
                        let package = name.rsplit_once('.').map(|(p, _)| p.to_string()).unwrap_or_default();
                        let file = catalog.as_ref().and_then(|c| c.sources.get(name.as_ref()).cloned());
                        let detail = [package, file.unwrap_or_default()]
                            .into_iter()
                            .filter(|s| !s.is_empty())
                            .collect::<Vec<_>>()
                            .join(" · ");
                        let base = if is_selected { m.secondary_container } else { m.surface_container_low };
                        let fg = if is_selected { m.on_secondary_container } else { m.on_surface };
                        let entity = entity.clone();
                        let pick = name.to_string();
                        div()
                            .id(("schemas-row", index))
                            .w_full()
                            .h(px(52.))
                            .px(px(12.))
                            .flex()
                            .flex_col()
                            .justify_center()
                            .rounded(px(10.))
                            .bg(base)
                            .cursor_pointer()
                            .hover(move |s| s.bg(state_layer(base, m.on_surface, 0.08)))
                            .child(div().body_medium().text_color(fg).truncate().child(short_name(&name).to_string()))
                            .child(div().body_small().text_color(m.on_surface_variant).truncate().child(detail))
                            .on_click(move |_, _, cx| {
                                let pick = pick.clone();
                                entity.update(cx, |this, cx| this.select(pick, cx));
                            })
                    })
                    .collect::<Vec<_>>()
            })
            .track_scroll(&self.scroll)
            .flex_1()
            .into_any_element()
        };
        card(&m)
            .w(px(340.))
            .flex_none()
            .h_full()
            .gap(px(10.))
            .child(
                TextField::new(&self.search)
                    .label("Rechercher un message")
                    .leading(IconName::Search)
                    .label_bg(m.surface_container_low)
                    .dense(),
            )
            .child(div().label_medium().text_color(m.on_surface_variant).child(format!("{count} / {total} message(s)")))
            .child(div().flex_1().min_h_0().flex().flex_col().child(list))
    }

    fn render_field(
        &self,
        catalog: &ProtoCatalog,
        scope: &str,
        index: usize,
        field: &ProtoField,
        m: &M3,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let kind = catalog.field_kind(field, scope);
        let label = catalog.type_label(field, scope);
        let enum_values = match &kind {
            FieldKind::Enum(full) => catalog.enums.get(full).map(|e| e.values.join(" · ")),
            _ => None,
        };
        let target = match &kind {
            FieldKind::Message(full) if catalog.messages.contains_key(full) => Some(full.clone()),
            _ => None,
        };
        let type_color = match kind {
            FieldKind::Message(_) | FieldKind::Enum(_) => m.primary,
            FieldKind::Unknown => m.error,
            _ => m.on_surface,
        };
        let mut rules: Vec<String> = Vec::new();
        if field.is_map {
            rules.push("map".into());
        } else if field.repeated {
            rules.push("repeated".into());
        }
        if field.optional {
            rules.push("optional".into());
        }
        if let Some(oneof) = &field.oneof {
            rules.push(format!("oneof {oneof}"));
        }
        let base = if index.is_multiple_of(2) { m.surface_container_low } else { m.surface_container };
        div()
            .flex()
            .flex_col()
            .px(px(12.))
            .py(px(6.))
            .gap(px(2.))
            .bg(base)
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(12.))
                    .min_h(px(26.))
                    .child(
                        div()
                            .w(px(40.))
                            .flex_none()
                            .body_small()
                            .text_color(m.on_surface_variant)
                            .child(field.number.to_string()),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .truncate()
                            .body_medium()
                            .font_family("Consolas")
                            .child(field.name.clone()),
                    )
                    .child(
                        div()
                            .id(("schemas-field-type", index))
                            .w(px(240.))
                            .flex_none()
                            .truncate()
                            .body_medium()
                            .text_color(type_color)
                            .child(label)
                            .when_some(target, |el, target| {
                                el.cursor_pointer()
                                    .hover(|s| s.underline())
                                    .tooltip(tooltip_fn("Afficher ce message".into()))
                                    .on_click(cx.listener(move |this, _, _, cx| this.select(target.clone(), cx)))
                            }),
                    )
                    .child(div().w(px(150.)).flex_none().flex().gap(px(4.)).children(
                        rules.into_iter().map(|rule| pill(rule, m.surface_container_highest, m.on_surface_variant)),
                    )),
            )
            .when_some(enum_values, |el, values| {
                el.child(div().pl(px(52.)).body_small().text_color(m.on_surface_variant).truncate().child(values))
            })
    }

    fn render_detail(&self, m: &M3, cx: &mut Context<Self>) -> AnyElement {
        let store = SchemaStore::global(cx).read(cx);
        let (Some(catalog), Some(name)) = (store.catalog.clone(), self.selected.clone()) else {
            return card(m).flex_1().into_any_element();
        };
        let Some(message) = catalog.messages.get(&name).cloned() else {
            return card(m).flex_1().into_any_element();
        };
        let source = store.source(&name);
        let enums = store.enum_hints(&name).len();
        let template = store.template(&name).unwrap_or_default();
        let produce_name = name.clone();
        let connected = AppState::global(cx).read(cx).is_connected();
        let fields: Vec<AnyElement> = message
            .fields
            .iter()
            .enumerate()
            .map(|(index, field)| {
                self.render_field(&catalog, &message.full_name, index, field, m, cx).into_any_element()
            })
            .collect();
        card(m)
            .flex_1()
            .min_w_0()
            .h_full()
            .gap(px(12.))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(12.))
                    .child(
                        div()
                            .size(px(40.))
                            .flex_none()
                            .rounded(px(12.))
                            .bg(m.primary_container)
                            .flex()
                            .items_center()
                            .justify_center()
                            .child(icon(IconName::Braces, 20., m.on_primary_container)),
                    )
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .flex_1()
                            .min_w_0()
                            .child(div().title_medium().truncate().child(message.name.clone()))
                            .child(div().body_small().text_color(m.on_surface_variant).truncate().child(name.clone())),
                    )
                    .when_some(source, |el, file| {
                        el.child(pill(file, m.surface_container_highest, m.on_surface_variant))
                    })
                    .child(Btn::text("schemas-copy", "Copier l'exemple").icon(IconName::Copy).on_click(
                        move |_, _, cx| {
                            cx.write_to_clipboard(ClipboardItem::new_string(template.clone()));
                            AppState::global(cx)
                                .update(cx, |state, cx| state.toast("Exemple copié", Tone::Success, cx));
                        },
                    ))
                    .child(
                        Btn::tonal("schemas-produce", "Envoyer avec le Producer")
                            .icon(IconName::Send)
                            .tooltip(if connected {
                                "Ouvre le Producer avec cet exemple"
                            } else {
                                "Ouvre le Producer avec cet exemple (connexion requise pour l'envoi)"
                            })
                            .on_click(cx.listener(move |this, _, window, cx| {
                                let name = produce_name.clone();
                                let _ = this.shell.update(cx, |shell, cx| shell.produce_schema(name, window, cx));
                            })),
                    ),
            )
            .child(
                div()
                    .flex()
                    .flex_col()
                    .flex_1()
                    .min_h_0()
                    .gap(px(6.))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(8.))
                            .child(icon(IconName::ListTree, 16., m.on_surface_variant))
                            .child(
                                div()
                                    .label_large()
                                    .text_color(m.on_surface_variant)
                                    .child(format!("Champs ({})", message.fields.len())),
                            ),
                    )
                    .child(
                        div()
                            .id("schemas-fields")
                            .flex_1()
                            .min_h_0()
                            .rounded(px(12.))
                            .overflow_y_scroll()
                            .border_1()
                            .border_color(m.outline_variant)
                            .when(fields.is_empty(), |el| {
                                el.child(
                                    div()
                                        .p(px(12.))
                                        .body_medium()
                                        .text_color(m.on_surface_variant)
                                        .child("Ce message n'a aucun champ."),
                                )
                            })
                            .children(fields),
                    ),
            )
            .child(
                div()
                    .flex()
                    .flex_col()
                    .flex_1()
                    .min_h_0()
                    .gap(px(6.))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(px(8.))
                            .child(icon(IconName::Braces, 16., m.on_surface_variant))
                            .child(div().label_large().text_color(m.on_surface_variant).child("Exemple JSON"))
                            .child(div().flex_1())
                            .when(enums > 0, |el| {
                                el.child(
                                    div()
                                        .body_small()
                                        .text_color(m.on_surface_variant)
                                        .child(format!("{enums} champ(s) enum · Ctrl+Espace dans les éditeurs")),
                                )
                            }),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_h_0()
                            .rounded(px(12.))
                            .overflow_hidden()
                            .border_1()
                            .border_color(m.outline_variant)
                            .child(Editor::new(&self.example).readonly(true).h_full()),
                    ),
            )
            .into_any_element()
    }
}

impl Render for SchemasPage {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        self.sync_example(window, cx);
        let store = SchemaStore::global(cx).read(cx);
        let has_catalog = store.catalog.as_ref().is_some_and(|c| !c.messages.is_empty());
        let loading = store.loading;
        let content = if has_catalog {
            div()
                .flex()
                .gap(px(16.))
                .flex_1()
                .min_h_0()
                .child(self.render_list(&m, cx))
                .child(self.render_detail(&m, cx))
                .into_any_element()
        } else {
            div()
                .flex_1()
                .min_h_0()
                .child(empty_state(
                    &m,
                    IconName::FolderCode,
                    if loading { "Chargement des schémas…" } else { "Aucun schéma chargé" },
                    "Choisissez le dossier contenant vos fichiers .proto. Les messages seront proposés dans le \
                     Producer (préchargement d'un exemple, autocomplétion des enums) et dans les Templates \
                     (raccourcis et propriétés à surveiller).",
                    (!loading).then(|| {
                        Btn::filled("schemas-first-browse", "Choisir un dossier…")
                            .icon(IconName::FolderOpen)
                            .on_click(|_, _, cx| SchemaStore::global(cx).update(cx, |store, cx| store.browse(cx)))
                            .into_any_element()
                    }),
                ))
                .into_any_element()
        };
        page_fixed()
            .child(header(
                &m,
                "Schémas",
                Some("Fichiers .proto utilisés par toutes les pages : Producer, raccourcis et surveillances".into()),
                vec![],
                Some(PageKind::Schemas),
            ))
            .child(self.render_folder_card(&m, cx))
            .child(content)
    }
}
