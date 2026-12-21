#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod assets;
mod pages;
mod schemas;
mod shell;
mod state;
mod theme;
mod ui;

use std::time::Duration;

use gpui_kit::component::TitleBar;
use gpui_kit::*;
use kafkaui_core::storage::Storage;
use serde::{Deserialize, Serialize};

use crate::schemas::{GlobalSchemas, SchemaStore};
use crate::shell::{
    GoConnect, GoMessages, GoProducer, GoSchemas, GoSearch, GoSettings, GoTemplates, GoTopics, PageKind, Shell,
    ToggleTheme,
};
use crate::state::{AppState, GlobalState};
use crate::ui::dialog::CloseDialog;
use gpui_kit::component::input::ShowCompletions;

/// Setting holding the updater network options.
pub const NETWORK_SETTINGS_KEY: &str = "update_network";

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct SavedBounds {
    x: f32,
    y: f32,
    width: f32,
    height: f32,
    maximized: bool,
}

fn main() {
    kafkaui_core::logging::init(&kafkaui_core::paths::log_path());
    kafkaui_core::logging::install_panic_hook();
    log::info!("KafkaUI {} starting", kafkaui_core::APP_VERSION);
    let previous_crash = std::fs::read_to_string(kafkaui_core::logging::crash_marker_path()).ok();
    if previous_crash.is_some() {
        let _ = std::fs::remove_file(kafkaui_core::logging::crash_marker_path());
    }
    kafkaui_core::updater::cleanup();
    let storage = match Storage::open(&kafkaui_core::paths::db_path()) {
        Ok(storage) => storage,
        Err(error) => {
            log::error!("cannot open the database: {error}");
            Storage::open_in_memory().expect("in-memory database")
        }
    };

    // Network options of the updater (certificates, proxy).
    kafkaui_core::updater::configure(storage.get(NETWORK_SETTINGS_KEY).unwrap_or_default());

    gpui_kit::application().with_assets(assets::AppAssets).run(move |cx| {
        gpui_kit::init(cx);
        cx.bind_keys([
            KeyBinding::new("ctrl-1", GoConnect, Some("Shell")),
            KeyBinding::new("ctrl-2", GoTopics, Some("Shell")),
            KeyBinding::new("ctrl-3", GoMessages, Some("Shell")),
            KeyBinding::new("ctrl-4", GoSearch, Some("Shell")),
            KeyBinding::new("ctrl-5", GoProducer, Some("Shell")),
            KeyBinding::new("ctrl-6", GoTemplates, Some("Shell")),
            KeyBinding::new("ctrl-7", GoSchemas, Some("Shell")),
            KeyBinding::new("ctrl-,", GoSettings, Some("Shell")),
            KeyBinding::new("ctrl-shift-l", ToggleTheme, Some("Shell")),
            KeyBinding::new("escape", CloseDialog, Some("Dialog")),
            KeyBinding::new("ctrl-space", ShowCompletions, Some("Input && mode == editor")),
        ]);

        let state = cx.new(|cx| AppState::new(storage.clone(), cx));
        cx.set_global(GlobalState(state.clone()));
        let schemas = cx.new(|cx| SchemaStore::new(storage.clone(), cx));
        cx.set_global(GlobalSchemas(schemas));
        let appearance = cx.window_appearance();
        state.update(cx, |state, cx| state.apply_theme(appearance, cx));

        let prefs = state.read(cx).prefs.clone();
        let last: Option<String> = storage.get("last_connection");
        let reconnect = prefs.auto_connect && last.is_some();
        let start_page = cli_page().unwrap_or(if reconnect { PageKind::Topics } else { PageKind::Connect });
        open_window(start_page, true, cx);
        if let (true, Some(bootstrap)) = (reconnect, last) {
            state.update(cx, |state, cx| state.connect(bootstrap, cx));
        }

        state.update(cx, |state, cx| {
            state.check_whats_new(cx);
            if let Some(crash) = previous_crash.as_deref() {
                state.toast(
                    format!("KafkaUI s'est fermé à cause d'une erreur interne : {crash}. Détails dans kafkaui.log."),
                    crate::ui::m3::Tone::Error,
                    cx,
                );
            }
            let demo = cfg!(debug_assertions) && std::env::args().any(|a| a == "--demo-update");
            if state.prefs.auto_check_updates && !demo {
                cx.spawn(async move |this, cx| {
                    cx.background_executor().timer(Duration::from_secs(4)).await;
                    loop {
                        if this.update(cx, |state, cx| state.check_updates(false, cx)).is_err() {
                            break;
                        }
                        cx.background_executor().timer(Duration::from_secs(6 * 3600)).await;
                    }
                })
                .detach();
            }
        });

        #[cfg(debug_assertions)]
        if std::env::args().any(|a| a == "--demo-update") {
            state.update(cx, |state, cx| state.demo_update(cx));
        }

        cx.on_window_closed(|cx, _| {
            if cx.windows().is_empty() {
                cx.quit();
            }
        })
        .detach();
    });
}

/// `--page <name>` opens the main window on a given page (handy for demos and tests).
fn cli_page() -> Option<PageKind> {
    let args: Vec<String> = std::env::args().collect();
    let index = args.iter().position(|a| a == "--page")?;
    Some(match args.get(index + 1)?.to_lowercase().as_str() {
        "connect" | "connexion" => PageKind::Connect,
        "topics" => PageKind::Topics,
        "messages" => PageKind::Messages,
        "search" | "recherche" => PageKind::Search,
        "producer" => PageKind::Producer,
        "templates" => PageKind::Templates,
        "schemas" | "schémas" => PageKind::Schemas,
        "settings" | "reglages" => PageKind::Settings,
        _ => return None,
    })
}

/// Opens a KafkaUI window on `page`. The main window restores its geometry.
pub fn open_window(page: PageKind, is_main: bool, cx: &mut App) {
    let storage = AppState::global(cx).read(cx).storage.clone();
    let default_size = size(px(1440.), px(900.));
    let mut bounds = WindowBounds::Windowed(Bounds::centered(None, default_size, cx));
    if is_main {
        if let Some(saved) = storage.get::<SavedBounds>("window").filter(|b| b.width >= 900. && b.height >= 560.) {
            let restored =
                Bounds { origin: point(px(saved.x), px(saved.y)), size: size(px(saved.width), px(saved.height)) };
            bounds = if saved.maximized { WindowBounds::Maximized(restored) } else { WindowBounds::Windowed(restored) };
        }
    } else {
        let offset = 32. * (cx.windows().len() as f32);
        let base = Bounds::centered(None, size(px(1280.), px(820.)), cx);
        bounds = WindowBounds::Windowed(Bounds {
            origin: point(base.origin.x + px(offset), base.origin.y + px(offset)),
            size: base.size,
        });
    }
    let options = WindowOptions {
        window_bounds: Some(bounds),
        window_min_size: Some(size(px(960.), px(600.))),
        icon: assets::window_icon(),
        app_id: Some("KafkaUI".into()),
        ..TitleBar::window_options()
    };
    gpui_kit::open_window(options, cx, move |window, cx| {
        window.set_window_title(&format!("KafkaUI — {}", page.title()));
        if is_main {
            window.on_window_should_close(cx, move |window, cx| {
                let (bounds, maximized) = match window.window_bounds() {
                    WindowBounds::Windowed(b) => (b, false),
                    WindowBounds::Maximized(b) | WindowBounds::Fullscreen(b) => (b, true),
                };
                let saved = SavedBounds {
                    x: f32::from(bounds.origin.x),
                    y: f32::from(bounds.origin.y),
                    width: f32::from(bounds.size.width),
                    height: f32::from(bounds.size.height),
                    maximized,
                };
                AppState::global(cx).read(cx).storage.set("window", &saved);
                true
            });
        }
        cx.new(|cx| Shell::new(page, is_main, window, cx))
    })
    .detach_and_log_err(cx);
}
