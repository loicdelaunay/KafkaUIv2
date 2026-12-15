//! `.proto` schemas shared by every page: the loaded catalog (global entity,
//! managed from the "Schémas" page), the message picker dialog with its JSON
//! example, and the enum value completion of the JSON editors.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use gpui_kit::assets::IconName;
use gpui_kit::component::RopeExt as _;
use gpui_kit::component::input::{CompletionProvider, Editor, EditorState, InputEvent, InputState, Rope};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use kafkaui_core::format::json_value_context;
use kafkaui_core::proto::{self, EnumFieldHint, FieldPath, JsonKeyStyle, ProtoCatalog, short_name};
use kafkaui_core::storage::Storage;
use lsp_types::{
    CompletionContext, CompletionItem, CompletionItemKind, CompletionResponse, CompletionTextEdit, TextEdit,
};

use crate::shell::{PageKind, Shell};
use crate::state::{AppState, spawn_blocking};
use crate::theme::{M3, M3Ext, state_layer};
use crate::ui::dialog::{CloseDialog, dialog_frame};
use crate::ui::m3::{Btn, Segmented, Tone, TypeScale, banner, empty_state, linear_progress, pill};
use crate::ui::text_field::{TextField, input_state};

// ------------------------------------------------------------------- store

/// The `.proto` folder loaded for the whole application.
pub struct SchemaStore {
    storage: Storage,
    /// Folder requested last (saved once it loads).
    pub folder: String,
    pub catalog: Option<Arc<ProtoCatalog>>,
    /// Message names sorted case-insensitively.
    names: Rc<Vec<SharedString>>,
    pub key_style: JsonKeyStyle,
    pub loading: bool,
    pub error: Option<String>,
    generation: u64,
}

pub struct GlobalSchemas(pub Entity<SchemaStore>);

impl Global for GlobalSchemas {}

impl SchemaStore {
    pub fn global(cx: &App) -> Entity<SchemaStore> {
        cx.global::<GlobalSchemas>().0.clone()
    }

    pub fn new(storage: Storage, cx: &mut Context<Self>) -> Self {
        let folder: String = storage.get("proto_path").unwrap_or_default();
        let key_style: JsonKeyStyle = storage.get("json_key_style").unwrap_or_default();
        let mut store = Self {
            storage,
            folder: folder.clone(),
            catalog: None,
            names: Rc::new(Vec::new()),
            key_style,
            loading: false,
            error: None,
            generation: 0,
        };
        if !folder.trim().is_empty() {
            store.load(folder, false, false, cx);
        }
        store
    }

    /// Loads a folder of `.proto` files (recursively). `announce` shows the
    /// number of messages in a snackbar.
    pub fn load(&mut self, folder: String, force: bool, announce: bool, cx: &mut Context<Self>) {
        let folder = folder.trim().trim_matches('"').to_string();
        if folder.is_empty() {
            self.error = Some("Saisissez d'abord le chemin du dossier contenant les fichiers .proto.".into());
            cx.notify();
            return;
        }
        self.generation += 1;
        let generation = self.generation;
        self.folder = folder.clone();
        self.loading = true;
        self.error = None;
        cx.notify();
        let path = folder.clone();
        spawn_blocking(
            cx,
            move || proto::load_folder(&path, force),
            move |this, result, cx| {
                if this.generation != generation {
                    return;
                }
                this.loading = false;
                match result {
                    Ok(catalog) => {
                        this.storage.set("proto_path", &folder);
                        let count = catalog.messages.len();
                        this.set_catalog(catalog);
                        if count == 0 {
                            this.error = Some("Aucun message trouvé dans les fichiers .proto chargés.".into());
                        } else if announce {
                            AppState::global(cx).update(cx, |state, cx| {
                                state.toast(format!("{count} message(s) .proto chargé(s)"), Tone::Success, cx)
                            });
                        }
                    }
                    Err(error) => this.error = Some(error.to_string()),
                }
                cx.notify();
            },
        );
    }

    /// Re-reads the folder in the background: picks up edited `.proto` files
    /// (the parse is skipped while no file changed).
    pub fn refresh_quietly(&mut self, cx: &mut Context<Self>) {
        if self.loading || self.catalog.is_none() || self.folder.trim().is_empty() {
            return;
        }
        let generation = self.generation;
        let path = self.folder.clone();
        spawn_blocking(
            cx,
            move || proto::load_folder(&path, false),
            move |this, result, cx| {
                if this.generation != generation || this.loading {
                    return;
                }
                if let Ok(catalog) = result
                    && !this.catalog.as_ref().is_some_and(|current| Arc::ptr_eq(current, &catalog))
                {
                    log::info!("proto folder changed: {} message(s)", catalog.messages.len());
                    this.set_catalog(catalog);
                    cx.notify();
                }
            },
        );
    }

    fn set_catalog(&mut self, catalog: Arc<ProtoCatalog>) {
        self.names = Rc::new(catalog.message_names().into_iter().map(SharedString::from).collect());
        self.catalog = Some(catalog);
    }

    /// Asks for a folder, then loads it.
    pub fn browse(&mut self, cx: &mut Context<Self>) {
        let receiver = cx.prompt_for_paths(PathPromptOptions {
            files: false,
            directories: true,
            multiple: false,
            prompt: Some("Choisir ce dossier".into()),
        });
        cx.spawn(async move |this, cx| {
            if let Ok(Ok(Some(paths))) = receiver.await
                && let Some(path) = paths.into_iter().next()
            {
                let _ = this.update(cx, |this, cx| this.load(path.display().to_string(), true, true, cx));
            }
        })
        .detach();
    }

    pub fn set_key_style(&mut self, style: JsonKeyStyle, cx: &mut Context<Self>) {
        if self.key_style != style {
            self.key_style = style;
            self.storage.set("json_key_style", &style);
            cx.notify();
        }
    }

    pub fn names(&self) -> Rc<Vec<SharedString>> {
        self.names.clone()
    }

    pub fn has(&self, name: &str) -> bool {
        self.catalog.as_ref().is_some_and(|c| c.messages.contains_key(name))
    }

    /// JSON example of a message (keys in the chosen style).
    pub fn template(&self, name: &str) -> Option<String> {
        self.catalog.as_ref()?.json_template(name, self.key_style).ok()
    }

    pub fn enum_hints(&self, name: &str) -> Vec<EnumFieldHint> {
        self.catalog.as_ref().and_then(|c| c.enum_fields(name, self.key_style).ok()).unwrap_or_default()
    }

    pub fn field_paths(&self, name: &str) -> Vec<FieldPath> {
        self.catalog.as_ref().and_then(|c| c.field_paths(name, self.key_style).ok()).unwrap_or_default()
    }

    /// `.proto` file declaring the message.
    pub fn source(&self, name: &str) -> Option<String> {
        self.catalog.as_ref()?.sources.get(name).cloned()
    }
}

/// Index of a key style in the segmented buttons.
pub fn key_style_index(style: JsonKeyStyle) -> usize {
    JsonKeyStyle::ALL.iter().position(|s| *s == style).unwrap_or(0)
}

/// Segmented buttons choosing the JSON key style (global setting).
pub fn key_style_selector(id: &'static str, style: JsonKeyStyle) -> Segmented {
    Segmented::new(id, key_style_index(style))
        .dense()
        .item("camelCase", None)
        .item("PascalCase", None)
        .item(".proto", None)
        .on_select(|index: &usize, _, cx| {
            let style = JsonKeyStyle::ALL[*index];
            SchemaStore::global(cx).update(cx, |store, cx| store.set_key_style(style, cx));
        })
}

// -------------------------------------------------------------- completion

/// Enum value completion inside a JSON editor (driven by a `.proto` message).
pub struct EnumCompletion {
    hints: Rc<RefCell<Vec<EnumFieldHint>>>,
}

/// Installs the enum completion on an editor; fill the returned hints from
/// [`SchemaStore::enum_hints`].
pub fn enum_completion(editor: &mut EditorState) -> Rc<RefCell<Vec<EnumFieldHint>>> {
    let hints = Rc::new(RefCell::new(Vec::new()));
    editor.lsp_mut().completion_provider = Some(Rc::new(EnumCompletion { hints: hints.clone() }));
    hints
}

impl CompletionProvider for EnumCompletion {
    fn completions(
        &self,
        text: &Rope,
        offset: usize,
        trigger: CompletionContext,
        _window: &mut Window,
        _cx: &mut App,
    ) -> Task<anyhow::Result<CompletionResponse>> {
        let empty = || Task::ready(Ok(CompletionResponse::Array(Vec::new())));
        let source = text.to_string();
        log::debug!("enum completion requested at {offset} ({} hint(s))", self.hints.borrow().len());
        let Some(context) = json_value_context(&source, offset) else {
            return empty();
        };
        let hints = self.hints.borrow();
        let Some(hint) = hints.iter().find(|h| h.path_string().eq_ignore_ascii_case(&context.path)) else {
            log::debug!("no enum for path '{}'", context.path);
            return empty();
        };
        let typed_end = offset.clamp(context.content_start, context.content_end);
        // Ctrl+Space lists every value; typing filters by prefix.
        let invoked = trigger.trigger_kind == lsp_types::CompletionTriggerKind::INVOKED;
        let typed = if invoked { String::new() } else { source[context.content_start..typed_end].to_lowercase() };
        let start = text.offset_to_position(context.content_start);
        let end = text.offset_to_position(context.content_end);
        let items = hint
            .values
            .iter()
            .filter(|value| typed.is_empty() || value.to_lowercase().starts_with(&typed))
            .take(200)
            .map(|value| CompletionItem {
                label: value.clone(),
                kind: Some(CompletionItemKind::ENUM_MEMBER),
                detail: Some(hint.short_enum_name().to_string()),
                text_edit: Some(CompletionTextEdit::Edit(TextEdit {
                    range: lsp_types::Range { start, end },
                    new_text: value.clone(),
                })),
                ..Default::default()
            })
            .collect();
        Task::ready(Ok(CompletionResponse::Array(items)))
    }

    fn is_completion_trigger(&self, _offset: usize, new_text: &str, _cx: &mut App) -> bool {
        !self.hints.borrow().is_empty() && new_text.chars().any(|c| c.is_alphanumeric() || c == '"' || c == '_')
    }
}

// -------------------------------------------------------------------- chip

/// Chip showing the `.proto` message attached to a JSON editor: click to
/// choose it, cross to detach it.
pub fn schema_chip(
    id: impl Into<ElementId>,
    schema: Option<&str>,
    on_click: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    on_clear: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
) -> crate::ui::m3::Chip {
    use crate::ui::m3::Chip;
    match schema {
        Some(name) => Chip::assist(id, short_name(name).to_string())
            .icon(IconName::FileCode)
            .selected(true)
            .tooltip(format!("Schéma .proto : {name} — cliquer pour en choisir un autre"))
            .on_click(on_click)
            .on_close(on_clear),
        None => Chip::assist(id, "Schéma .proto")
            .icon(IconName::FileCode)
            .tooltip("Choisir le message .proto à précharger")
            .on_click(on_click),
    }
}

// ------------------------------------------------------------------ picker

pub type PickHandler = Rc<dyn Fn(String, &mut Window, &mut App)>;

/// Dialog listing the messages of the loaded schemas, with the JSON example
/// of the highlighted one.
pub struct SchemaPicker {
    shell: WeakEntity<Shell>,
    title: SharedString,
    confirm_label: SharedString,
    search: Entity<InputState>,
    selected: Option<String>,
    example: Entity<EditorState>,
    example_for: Option<(String, JsonKeyStyle, usize)>,
    scroll: UniformListScrollHandle,
    scrolled: bool,
    on_pick: PickHandler,
    focus: FocusHandle,
    _subscriptions: Vec<Subscription>,
}

impl SchemaPicker {
    /// Opens the picker on top of the current dialogs.
    pub fn open(
        shell: WeakEntity<Shell>,
        title: impl Into<SharedString>,
        confirm_label: impl Into<SharedString>,
        current: Option<String>,
        on_pick: impl Fn(String, &mut Window, &mut App) + 'static,
        window: &mut Window,
        cx: &mut App,
    ) {
        let (title, confirm_label) = (title.into(), confirm_label.into());
        let on_pick: PickHandler = Rc::new(on_pick);
        let store = SchemaStore::global(cx);
        store.update(cx, |store, cx| store.refresh_quietly(cx));
        let dialog = cx.new(|cx| {
            let search = input_state("Rechercher un message…", "", window, cx);
            search.update(cx, |input, cx| input.focus(window, cx));
            let example = cx.new(|cx| EditorState::new(window, cx).language("json").line_number(false));
            let subscriptions = vec![
                cx.observe(&store, |_, _, cx| cx.notify()),
                cx.subscribe_in(&search, window, |this: &mut Self, _, event: &InputEvent, window, cx| match event {
                    // The selection follows the filter (never a hidden message).
                    InputEvent::Change => {
                        this.scroll.scroll_to_item(0, ScrollStrategy::Top);
                        this.select_first_if_needed(cx);
                        cx.notify()
                    }
                    InputEvent::PressEnter { .. } => {
                        this.select_first_if_needed(cx);
                        this.confirm(window, cx);
                    }
                    _ => {}
                }),
            ];
            Self {
                shell: shell.clone(),
                title,
                confirm_label,
                search,
                selected: current,
                example,
                example_for: None,
                scroll: UniformListScrollHandle::new(),
                scrolled: false,
                on_pick,
                focus: cx.focus_handle(),
                _subscriptions: subscriptions,
            }
        });
        let _ = shell.update(cx, |shell, cx| shell.open_dialog(dialog, cx));
    }

    fn filtered(&self, cx: &App) -> Vec<SharedString> {
        let store = SchemaStore::global(cx).read(cx);
        let query = self.search.read(cx).value().trim().to_lowercase();
        let names = store.names();
        if query.is_empty() {
            return names.as_ref().clone();
        }
        let catalog = store.catalog.clone();
        let mut starts = Vec::new();
        let mut contains = Vec::new();
        for name in names.iter() {
            let lower = name.to_lowercase();
            if short_name(&lower).starts_with(&query) {
                starts.push(name.clone());
            } else if lower.contains(&query)
                || catalog
                    .as_ref()
                    .and_then(|c| c.sources.get(name.as_ref()))
                    .is_some_and(|file| file.to_lowercase().contains(&query))
            {
                contains.push(name.clone());
            }
        }
        starts.extend(contains);
        starts
    }

    fn select_first_if_needed(&mut self, cx: &mut Context<Self>) {
        let filtered = self.filtered(cx);
        let keep = self.selected.as_ref().is_some_and(|s| filtered.iter().any(|n| n.as_ref() == s));
        if !keep && let Some(first) = filtered.first() {
            self.selected = Some(first.to_string());
            cx.notify();
        }
    }

    fn close(&self, cx: &mut App) {
        let _ = self.shell.update(cx, |shell, cx| shell.close_dialog(cx));
    }

    fn confirm(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(name) = self.selected.clone().filter(|name| SchemaStore::global(cx).read(cx).has(name)) else {
            return;
        };
        self.close(cx);
        (self.on_pick)(name, window, cx);
    }

    fn open_schemas_page(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let _ = self.shell.update(cx, |shell, cx| {
            shell.close_all_dialogs(cx);
            shell.navigate(PageKind::Schemas, window, cx);
        });
    }

    /// Regenerates the example when the selection, key style or catalog changed.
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

    fn render_list(&self, names: Rc<Vec<SharedString>>, m: &M3, cx: &mut Context<Self>) -> AnyElement {
        if names.is_empty() {
            return div()
                .size_full()
                .flex()
                .items_center()
                .justify_center()
                .p(px(16.))
                .body_medium()
                .text_color(m.on_surface_variant)
                .child("Aucun message ne correspond.")
                .into_any_element();
        }
        let store = SchemaStore::global(cx).read(cx);
        let catalog = store.catalog.clone();
        let selected = self.selected.clone();
        let entity = cx.entity();
        let m = *m;
        uniform_list("schema-picker-list", names.len(), move |range, _window, _cx| {
            range
                .map(|index| {
                    let name = names[index].clone();
                    let is_selected = selected.as_deref() == Some(name.as_ref());
                    let package = name.rsplit_once('.').map(|(p, _)| p.to_string()).unwrap_or_default();
                    let file = catalog.as_ref().and_then(|c| c.sources.get(name.as_ref()).cloned());
                    let detail = match (package.is_empty(), file) {
                        (false, Some(file)) => format!("{package} · {file}"),
                        (true, Some(file)) => file,
                        (false, None) => package,
                        (true, None) => String::new(),
                    };
                    let base = if is_selected { m.secondary_container } else { m.surface_container_high };
                    let fg = if is_selected { m.on_secondary_container } else { m.on_surface };
                    let entity = entity.clone();
                    let pick = name.to_string();
                    div()
                        .id(("schema-picker-row", index))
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
                        .on_click(move |event, window, cx| {
                            let pick = pick.clone();
                            entity.update(cx, |this, cx| {
                                this.selected = Some(pick);
                                cx.notify();
                                if event.click_count() >= 2 {
                                    this.confirm(window, cx);
                                }
                            });
                        })
                })
                .collect::<Vec<_>>()
        })
        .track_scroll(&self.scroll)
        .size_full()
        .into_any_element()
    }

    fn render_body(&mut self, m: &M3, window: &mut Window, cx: &mut Context<Self>) -> AnyElement {
        let store = SchemaStore::global(cx).read(cx);
        let loading = store.loading;
        let error = store.error.clone();
        let key_style = store.key_style;
        let stacked = self.shell.upgrade().map(|shell| shell.read(cx).dialog_depth() > 1).unwrap_or(false);
        if store.catalog.is_none() {
            if loading {
                return div()
                    .flex()
                    .flex_col()
                    .gap(px(12.))
                    .py(px(32.))
                    .child(linear_progress("schema-picker-loading", None, m))
                    .child(div().text_center().child("Chargement des schémas .proto…"))
                    .into_any_element();
            }
            return div()
                .h(px(360.))
                .flex()
                .flex_col()
                .when_some(error, |el, error| el.child(banner(m, Tone::Error, error)))
                .child(empty_state(
                    m,
                    IconName::FolderCode,
                    "Aucun schéma chargé",
                    "Choisissez le dossier contenant vos fichiers .proto : ils seront disponibles dans toutes les pages (onglet Schémas).",
                    Some(
                        div()
                            .flex()
                            .gap(px(8.))
                            .when(!stacked, |el| {
                                el.child(
                                    Btn::text("picker-open-page", "Onglet Schémas")
                                        .icon(IconName::FileCode)
                                        .on_click(cx.listener(|this, _, window, cx| this.open_schemas_page(window, cx))),
                                )
                            })
                            .child(Btn::filled("picker-browse", "Choisir un dossier…").icon(IconName::FolderOpen).on_click(
                                |_, _, cx| SchemaStore::global(cx).update(cx, |store, cx| store.browse(cx)),
                            ))
                            .into_any_element(),
                    ),
                ))
                .into_any_element();
        }
        if !self.scrolled {
            self.scrolled = true;
            self.select_first_if_needed(cx);
            let filtered = self.filtered(cx);
            if let Some(index) = self.selected.as_ref().and_then(|s| filtered.iter().position(|n| n.as_ref() == s)) {
                self.scroll.scroll_to_item(index, ScrollStrategy::Center);
            }
        }
        self.sync_example(window, cx);
        let store = SchemaStore::global(cx).read(cx);
        let names = Rc::new(self.filtered(cx));
        let total = store.names().len();
        let selected = self.selected.clone().filter(|name| store.has(name));
        let source = selected.as_deref().and_then(|name| store.source(name));
        let enums = selected.as_deref().map(|name| store.enum_hints(name).len()).unwrap_or(0);
        let bg = m.surface_container_high;
        div()
            .flex()
            .flex_col()
            .gap(px(16.))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(px(16.))
                    .child(
                        div().flex_1().child(
                            TextField::new(&self.search).label("Message").leading(IconName::Search).label_bg(bg),
                        ),
                    )
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap(px(4.))
                            .child(div().label_small().text_color(m.on_surface_variant).child("Format des clés JSON"))
                            .child(key_style_selector("picker-key-style", key_style)),
                    ),
            )
            .when(loading, |el| el.child(linear_progress("schema-picker-reload", None, m)))
            .when_some(error, |el, error| el.child(banner(m, Tone::Error, error)))
            .child(
                div()
                    .flex()
                    .gap(px(16.))
                    .h(px(400.))
                    .child(
                        div()
                            .w(px(300.))
                            .flex_none()
                            .flex()
                            .flex_col()
                            .gap(px(6.))
                            .child(
                                div()
                                    .label_medium()
                                    .text_color(m.on_surface_variant)
                                    .child(format!("{} / {total} message(s)", names.len())),
                            )
                            .child(div().flex_1().min_h_0().child(self.render_list(names, m, cx))),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .flex()
                            .flex_col()
                            .gap(px(6.))
                            .child(
                                div()
                                    .flex()
                                    .items_center()
                                    .gap(px(8.))
                                    .label_medium()
                                    .text_color(m.on_surface_variant)
                                    .child("Exemple")
                                    .when_some(selected.clone(), |el, name| {
                                        el.child(
                                            div().flex_1().min_w_0().truncate().text_color(m.on_surface).child(name),
                                        )
                                    })
                                    .when_some(source, |el, file| {
                                        el.child(pill(file, m.surface_container_highest, m.on_surface_variant))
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
                                    .map(|el| {
                                        if selected.is_some() {
                                            el.child(Editor::new(&self.example).readonly(true).h_full())
                                        } else {
                                            el.flex().items_center().justify_center().child(
                                                div()
                                                    .body_medium()
                                                    .text_color(m.on_surface_variant)
                                                    .child("Sélectionnez un message pour voir un exemple."),
                                            )
                                        }
                                    }),
                            )
                            .child(div().body_small().text_color(m.on_surface_variant).child(if enums > 0 {
                                format!("{enums} champ(s) enum : Ctrl+Espace dans l'éditeur propose leurs valeurs.")
                            } else {
                                "Double-cliquez sur un message pour le choisir directement.".to_string()
                            })),
                    ),
            )
            .into_any_element()
    }
}

impl Render for SchemaPicker {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let m = *cx.m3();
        let body = self.render_body(&m, window, cx);
        let store = SchemaStore::global(cx).read(cx);
        let can_pick = self.selected.as_deref().is_some_and(|name| store.has(name));
        let has_catalog = store.catalog.is_some();
        let stacked = self.shell.upgrade().map(|shell| shell.read(cx).dialog_depth() > 1).unwrap_or(false);
        let mut actions = Vec::new();
        if has_catalog && !stacked {
            actions.push(
                Btn::text("picker-manage", "Gérer les schémas")
                    .icon(IconName::FileCode)
                    .on_click(cx.listener(|this, _, window, cx| this.open_schemas_page(window, cx)))
                    .into_any_element(),
            );
        }
        actions.push(div().flex_1().into_any_element());
        actions.push(
            Btn::text("picker-cancel", "Annuler")
                .on_click(cx.listener(|this, _, _, cx| this.close(cx)))
                .into_any_element(),
        );
        if has_catalog {
            actions.push(
                Btn::filled("picker-confirm", self.confirm_label.clone())
                    .icon(IconName::Check)
                    .disabled(!can_pick)
                    .on_click(cx.listener(|this, _, window, cx| this.confirm(window, cx)))
                    .into_any_element(),
            );
        }
        div()
            .track_focus(&self.focus)
            .key_context("Dialog")
            .on_action(cx.listener(|this, _: &CloseDialog, _, cx| this.close(cx)))
            .child(dialog_frame(&m, Some(IconName::FileCode), self.title.clone(), 920., body, actions))
    }
}
