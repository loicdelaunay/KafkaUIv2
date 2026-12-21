//! Application wide state (one entity shared by every window): connection,
//! topic cache, preferences, MCP server, updater and snackbars.

use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use gpui_kit::*;
use kafkaui_core::mcp::{McpServer, McpSettings, McpStatus};
use kafkaui_core::storage::Storage;
use kafkaui_core::updater::{self, ReleaseInfo};
use kafkaui_core::{ClusterInfo, ConnectionSlot, KafkaClient, TopicInfo, TopicStats};
use serde::{Deserialize, Serialize};

use crate::theme::{self, ThemePreference};
use crate::ui::m3::Tone;

/// User preferences (stored as JSON in the `prefs` setting).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Prefs {
    pub theme: ThemePreference,
    pub seed: u32,
    pub auto_connect: bool,
    pub auto_check_updates: bool,
    pub show_internal_topics: bool,
    /// "Load last N" default of the topic view.
    pub topic_count: usize,
    /// "Last N per topic" default of the all-messages view.
    pub all_count: usize,
    /// Maximum rows kept in message tables (oldest dropped).
    pub max_rows: usize,
    pub auto_live: bool,
    pub last_seen_version: String,
}

impl Default for Prefs {
    fn default() -> Self {
        Self {
            theme: ThemePreference::System,
            seed: theme::DEFAULT_SEED,
            auto_connect: true,
            auto_check_updates: true,
            show_internal_topics: false,
            topic_count: 50,
            all_count: 5,
            max_rows: 2000,
            auto_live: true,
            last_seen_version: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnStatus {
    Disconnected,
    Connecting(String),
    Connected(String),
    Failed(String),
}

#[derive(Debug, Clone)]
pub enum UpdateState {
    Idle,
    Checking,
    UpToDate,
    Available(ReleaseInfo),
    Downloading(ReleaseInfo, f32),
    Installing(ReleaseInfo),
    Failed(String),
}

pub type SnackAction = Rc<dyn Fn(&mut Window, &mut App)>;

/// Release notes kept across the restart of an update.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingWhatsNew {
    tag: String,
    name: String,
    notes: String,
    html_url: String,
    published_at: Option<String>,
}

impl From<&ReleaseInfo> for PendingWhatsNew {
    fn from(release: &ReleaseInfo) -> Self {
        Self {
            tag: release.tag.clone(),
            name: release.name.clone(),
            notes: release.notes.clone(),
            html_url: release.html_url.clone(),
            published_at: release.published_at.clone(),
        }
    }
}

impl PendingWhatsNew {
    fn into_release(self) -> Option<ReleaseInfo> {
        Some(ReleaseInfo {
            version: updater::parse_version(&self.tag)?,
            tag: self.tag,
            name: self.name,
            notes: self.notes,
            html_url: self.html_url,
            published_at: self.published_at,
            asset: None,
        })
    }
}

#[derive(Clone)]
pub struct Snack {
    pub id: u64,
    pub text: SharedString,
    pub tone: Tone,
    pub action: Option<(SharedString, SnackAction)>,
}

pub struct AppState {
    pub storage: Storage,
    pub slot: ConnectionSlot,
    pub status: ConnStatus,
    pub cluster: Option<ClusterInfo>,
    pub topics: Vec<TopicInfo>,
    pub topics_loading: bool,
    pub topics_error: Option<String>,
    pub stats: HashMap<String, TopicStats>,
    /// Bumped whenever `topics` or `stats` change (views cache on it).
    pub topics_rev: u64,
    /// Bumped when the saved connections change.
    pub connections_rev: u64,
    /// Bumped on connect/disconnect: older topic refreshes are ignored.
    refresh_generation: u64,
    /// A refresh was asked while one was running: run it again after.
    refresh_queued: bool,
    pub prefs: Prefs,
    pub mcp_settings: McpSettings,
    pub mcp_status: Arc<McpStatus>,
    mcp_server: Option<McpServer>,
    pub update: UpdateState,
    pub update_card_open: bool,
    pub whats_new: Option<ReleaseInfo>,
    pub snacks: Vec<Snack>,
    next_snack: u64,
    /// Number of live tails running (badge in the navigation).
    pub live_tails: usize,
    pub dark: bool,
}

pub struct GlobalState(pub Entity<AppState>);

impl Global for GlobalState {}

/// Result of background work that can stand for a panic of that work, so
/// that `done` still runs (loading flags are reset, the error is shown).
pub trait FromPanic {
    fn from_panic(message: String) -> Self;
}

impl<T> FromPanic for kafkaui_core::Result<T> {
    fn from_panic(message: String) -> Self {
        Err(kafkaui_core::Error::new(message))
    }
}

impl<T> FromPanic for Vec<T> {
    fn from_panic(_message: String) -> Self {
        Vec::new()
    }
}

/// Runs blocking `work` on the background executor, then `done` on the entity.
/// A panic of `work` is logged and turned into an error result.
pub fn spawn_blocking<V: 'static, T: FromPanic + Send + 'static>(
    cx: &mut Context<V>,
    work: impl FnOnce() -> T + Send + 'static,
    done: impl FnOnce(&mut V, T, &mut Context<V>) + 'static,
) {
    let task = cx.background_spawn(async move {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).unwrap_or_else(|payload| {
            let message = kafkaui_core::logging::panic_message(payload.as_ref());
            T::from_panic(format!("Erreur interne : {message} (détails dans kafkaui.log)"))
        })
    });
    cx.spawn(async move |this, cx| {
        let result = task.await;
        let _ = this.update(cx, |this, cx| done(this, result, cx));
    })
    .detach();
}

impl AppState {
    pub fn global(cx: &App) -> Entity<AppState> {
        cx.global::<GlobalState>().0.clone()
    }

    pub fn new(storage: Storage, cx: &mut Context<Self>) -> Self {
        let prefs: Prefs = storage.get_or("prefs", Prefs::default());
        let mcp_settings: McpSettings = storage.get("mcp").unwrap_or_default();
        storage.set("mcp", &mcp_settings);
        let mut state = Self {
            storage,
            slot: ConnectionSlot::default(),
            status: ConnStatus::Disconnected,
            cluster: None,
            topics: Vec::new(),
            topics_loading: false,
            topics_error: None,
            stats: HashMap::new(),
            topics_rev: 0,
            connections_rev: 0,
            refresh_generation: 0,
            refresh_queued: false,
            prefs,
            mcp_settings,
            mcp_status: Arc::new(McpStatus::default()),
            mcp_server: None,
            update: UpdateState::Idle,
            update_card_open: false,
            whats_new: None,
            snacks: Vec::new(),
            next_snack: 0,
            live_tails: 0,
            dark: true,
        };
        if state.mcp_settings.enabled {
            state.start_mcp(cx);
        }
        state
    }

    pub fn client(&self) -> Option<Arc<KafkaClient>> {
        self.slot.get()
    }

    pub fn is_connected(&self) -> bool {
        matches!(self.status, ConnStatus::Connected(_))
    }

    pub fn save_prefs(&self) {
        self.storage.set("prefs", &self.prefs);
    }

    // ------------------------------------------------------------- snackbars

    pub fn toast(&mut self, text: impl Into<SharedString>, tone: Tone, cx: &mut Context<Self>) {
        self.toast_with_action(text, tone, None, cx);
    }

    pub fn toast_with_action(
        &mut self,
        text: impl Into<SharedString>,
        tone: Tone,
        action: Option<(SharedString, SnackAction)>,
        cx: &mut Context<Self>,
    ) {
        self.next_snack += 1;
        let id = self.next_snack;
        self.snacks.push(Snack { id, text: text.into(), tone, action });
        if self.snacks.len() > 3 {
            self.snacks.remove(0);
        }
        let duration = match tone {
            Tone::Error => Duration::from_secs(8),
            _ => Duration::from_secs(4),
        };
        cx.spawn(async move |this, cx| {
            cx.background_executor().timer(duration).await;
            let _ = this.update(cx, |this, cx| {
                this.snacks.retain(|s| s.id != id);
                cx.notify();
            });
        })
        .detach();
        cx.notify();
    }

    pub fn dismiss_snack(&mut self, id: u64, cx: &mut Context<Self>) {
        self.snacks.retain(|s| s.id != id);
        cx.notify();
    }

    // ------------------------------------------------------------ connection

    pub fn connect(&mut self, bootstrap: String, cx: &mut Context<Self>) {
        let bootstrap = bootstrap.trim().to_string();
        if bootstrap.is_empty() {
            self.toast("Saisissez l'adresse du broker.", Tone::Warning, cx);
            return;
        }
        self.status = ConnStatus::Connecting(bootstrap.clone());
        cx.notify();
        let address = bootstrap.clone();
        spawn_blocking(
            cx,
            move || {
                KafkaClient::connect(&address).map(|client| {
                    let cluster = client.cluster_info().ok();
                    (Arc::new(client), cluster)
                })
            },
            move |this, result, cx| {
                // A newer connect/disconnect request wins.
                if this.status != ConnStatus::Connecting(bootstrap.clone()) {
                    return;
                }
                match result {
                    Ok((client, cluster)) => {
                        this.slot.set(Some(client));
                        this.cluster = cluster;
                        // Another cluster: forget the previous topics and any refresh in flight.
                        this.refresh_generation += 1;
                        this.topics_loading = false;
                        this.refresh_queued = false;
                        this.topics.clear();
                        this.stats.clear();
                        this.topics_rev += 1;
                        this.status = ConnStatus::Connected(bootstrap.clone());
                        let _ = this.storage.touch_connection(&bootstrap, None);
                        this.connections_rev += 1;
                        this.storage.set("last_connection", &bootstrap);
                        this.toast(format!("Connecté à {bootstrap}"), Tone::Success, cx);
                        this.refresh_topics(cx);
                    }
                    Err(error) => {
                        this.status = ConnStatus::Failed(error.to_string());
                        this.toast(error.to_string(), Tone::Error, cx);
                    }
                }
                cx.notify();
            },
        );
    }

    pub fn disconnect(&mut self, cx: &mut Context<Self>) {
        self.slot.set(None);
        self.status = ConnStatus::Disconnected;
        self.topics.clear();
        self.stats.clear();
        self.topics_rev += 1;
        self.refresh_generation += 1;
        self.topics_loading = false;
        self.refresh_queued = false;
        self.cluster = None;
        self.storage.remove("last_connection");
        self.toast("Déconnecté", Tone::Info, cx);
        cx.notify();
    }

    /// Reloads the topic list and their message counts. Calls made while a
    /// refresh runs are merged into one more refresh.
    pub fn refresh_topics(&mut self, cx: &mut Context<Self>) {
        let Some(client) = self.client() else {
            return;
        };
        if self.topics_loading {
            self.refresh_queued = true;
            return;
        }
        let generation = self.refresh_generation;
        self.topics_loading = true;
        cx.notify();
        spawn_blocking(
            cx,
            move || {
                let topics = client.list_topics()?;
                let names: Vec<String> = topics.iter().map(|t| t.name.clone()).collect();
                let stats = client.topic_stats(&names).unwrap_or_default();
                let cluster = client.cluster_info().ok();
                Ok::<_, kafkaui_core::Error>((topics, stats, cluster))
            },
            move |this, result, cx| {
                if generation != this.refresh_generation {
                    // Disconnected or connected elsewhere meanwhile.
                    return;
                }
                this.topics_loading = false;
                match result {
                    Ok((topics, stats, cluster)) => {
                        this.topics = topics;
                        this.stats = stats;
                        this.topics_rev += 1;
                        if cluster.is_some() {
                            this.cluster = cluster;
                        }
                        this.topics_error = None;
                    }
                    Err(error) => {
                        this.topics_error = Some(error.to_string());
                        this.toast(error.to_string(), Tone::Error, cx);
                    }
                }
                if std::mem::take(&mut this.refresh_queued) {
                    this.refresh_topics(cx);
                }
                cx.notify();
            },
        );
    }

    /// Refreshes the message counts of a few topics only (after a send, a
    /// purge…); a topic not listed yet (auto-created) reloads everything.
    pub fn refresh_topic_stats(&mut self, topics: Vec<String>, cx: &mut Context<Self>) {
        let Some(client) = self.client() else {
            return;
        };
        if topics.iter().any(|name| !self.topics.iter().any(|t| &t.name == name)) {
            self.refresh_topics(cx);
            return;
        }
        let generation = self.refresh_generation;
        spawn_blocking(
            cx,
            move || client.topic_stats(&topics),
            move |this, result, cx| {
                if generation != this.refresh_generation {
                    return;
                }
                if let Ok(stats) = result {
                    this.stats.extend(stats);
                    this.topics_rev += 1;
                    cx.notify();
                }
            },
        );
    }

    /// Topic names (non internal unless asked) for suggestions.
    pub fn topic_names(&self) -> Vec<String> {
        self.topics.iter().filter(|t| self.prefs.show_internal_topics || !t.internal).map(|t| t.name.clone()).collect()
    }

    // ------------------------------------------------------------------ theme

    pub fn set_theme(&mut self, preference: ThemePreference, seed: u32, window: &Window, cx: &mut Context<Self>) {
        self.prefs.theme = preference;
        self.prefs.seed = seed;
        self.save_prefs();
        self.apply_theme(window.appearance(), cx);
    }

    pub fn apply_theme(&mut self, appearance: WindowAppearance, cx: &mut Context<Self>) {
        let dark = theme::is_dark(self.prefs.theme, appearance);
        self.dark = dark;
        theme::apply(self.prefs.seed, dark, cx);
        cx.notify();
    }

    // -------------------------------------------------------------------- MCP

    pub fn start_mcp(&mut self, cx: &mut Context<Self>) {
        self.start_mcp_attempt(0, cx);
    }

    /// Starts the MCP server; when the port is still held (previous instance
    /// quitting after an update), retries a few times.
    fn start_mcp_attempt(&mut self, attempt: u32, cx: &mut Context<Self>) {
        self.mcp_server = None;
        match McpServer::start(&self.mcp_settings, self.slot.clone(), self.mcp_status.clone()) {
            Ok(server) => {
                // A port 0 request becomes the effective port.
                if self.mcp_settings.port == 0
                    && let Some(port) =
                        server.url.rsplit(':').next().and_then(|p| p.split('/').next()).and_then(|p| p.parse().ok())
                {
                    self.mcp_settings.port = port;
                    self.storage.set("mcp", &self.mcp_settings);
                }
                self.mcp_server = Some(server);
            }
            Err(error) => {
                log::warn!("MCP server: {error}");
                if attempt < 5 {
                    cx.spawn(async move |this, cx| {
                        cx.background_executor().timer(Duration::from_secs(2)).await;
                        let _ = this.update(cx, |this, cx| {
                            if this.mcp_settings.enabled && this.mcp_server.is_none() {
                                this.start_mcp_attempt(attempt + 1, cx);
                            }
                        });
                    })
                    .detach();
                }
            }
        }
        cx.notify();
    }

    pub fn stop_mcp(&mut self, cx: &mut Context<Self>) {
        self.mcp_server = None;
        cx.notify();
    }

    pub fn mcp_running(&self) -> bool {
        self.mcp_server.is_some()
    }

    pub fn apply_mcp_settings(&mut self, settings: McpSettings, cx: &mut Context<Self>) {
        self.mcp_settings = settings;
        self.storage.set("mcp", &self.mcp_settings);
        if self.mcp_settings.enabled {
            self.start_mcp(cx);
        } else {
            self.stop_mcp(cx);
        }
    }

    // ---------------------------------------------------------------- updates

    pub fn check_updates(&mut self, manual: bool, cx: &mut Context<Self>) {
        if matches!(self.update, UpdateState::Checking | UpdateState::Downloading(..) | UpdateState::Installing(_)) {
            return;
        }
        self.update = UpdateState::Checking;
        cx.notify();
        spawn_blocking(cx, updater::check_for_update, move |this, result, cx| {
            match result {
                Ok(Some(release)) => {
                    log::info!("update available: {}", release.version);
                    this.update = UpdateState::Available(release);
                    this.update_card_open = true;
                }
                Ok(None) => {
                    this.update = UpdateState::UpToDate;
                    if manual {
                        this.toast("KafkaUI est à jour.", Tone::Success, cx);
                    }
                }
                Err(error) => {
                    log::warn!("update check failed: {error}");
                    this.update = UpdateState::Failed(error.to_string());
                    if manual {
                        this.toast(error.to_string(), Tone::Error, cx);
                    }
                }
            }
            cx.notify();
        });
    }

    /// Downloads, installs and restarts.
    pub fn install_update(&mut self, cx: &mut Context<Self>) {
        let release = match &self.update {
            UpdateState::Available(release) => release.clone(),
            _ => return,
        };
        let Some(asset) = release.asset.clone() else {
            return;
        };
        self.update = UpdateState::Downloading(release.clone(), 0.);
        // Keep the changelog to show it after the restart.
        self.storage.set("pending_whats_new", &PendingWhatsNew::from(&release));
        cx.notify();
        let (progress_tx, progress_rx) = async_channel::unbounded::<f32>();
        cx.spawn(async move |this, cx| {
            while let Ok(fraction) = progress_rx.recv().await {
                let keep_going = this
                    .update(cx, |this, cx| {
                        if let UpdateState::Downloading(release, _) = &this.update {
                            this.update = UpdateState::Downloading(release.clone(), fraction);
                            cx.notify();
                        }
                    })
                    .is_ok();
                if !keep_going {
                    break;
                }
            }
        })
        .detach();
        let install_release = release.clone();
        spawn_blocking(
            cx,
            move || {
                let mut last = 0.0f32;
                let path = updater::download(&asset, |done, total| {
                    let fraction = if total > 0 { done as f32 / total as f32 } else { 0. };
                    if fraction - last >= 0.01 || fraction >= 1. {
                        last = fraction;
                        let _ = progress_tx.try_send(fraction);
                    }
                })?;
                updater::install_and_restart(&path)
            },
            move |this, result, cx| match result {
                Ok(()) => {
                    this.update = UpdateState::Installing(install_release);
                    cx.notify();
                    cx.quit();
                }
                Err(error) => {
                    this.storage.remove("pending_whats_new");
                    this.update = UpdateState::Failed(error.to_string());
                    this.toast(error.to_string(), Tone::Error, cx);
                    cx.notify();
                }
            },
        );
    }

    /// Debug helper (`--demo-update`): shows the update card with a fake release.
    #[cfg(debug_assertions)]
    pub fn demo_update(&mut self, cx: &mut Context<Self>) {
        self.update = UpdateState::Available(ReleaseInfo {
            version: semver::Version::new(9, 9, 9),
            tag: "v9.9.9".into(),
            name: "KafkaUI v9.9.9".into(),
            notes: "### Nouveautés\n- **Recherche** : nouveaux filtres par en-tête.\n- Export CSV des messages.\n\n### Corrections\n- Le live reprend automatiquement après une coupure réseau.".into(),
            html_url: String::new(),
            published_at: Some("2026-12-14T10:00:00Z".into()),
            asset: None,
        });
        self.update_card_open = true;
        cx.notify();
    }

    /// After an update (or a new version started for the first time), shows
    /// the "what's new" card with the release notes of the running version.
    pub fn check_whats_new(&mut self, cx: &mut Context<Self>) {
        let current = kafkaui_core::APP_VERSION.to_string();
        let first_run = self.prefs.last_seen_version.is_empty();
        let changed = self.prefs.last_seen_version != current;
        self.prefs.last_seen_version = current.clone();
        self.save_prefs();
        let raw = self.storage.get_raw("pending_whats_new");
        self.storage.remove("pending_whats_new");
        let tag = format!("v{current}");
        // Notes saved by the previous version right before installing: no network needed.
        let saved = raw
            .as_deref()
            .and_then(|r| serde_json::from_str::<PendingWhatsNew>(r).ok())
            .and_then(PendingWhatsNew::into_release)
            .filter(|r| r.tag == tag);
        if let Some(release) = saved {
            log::info!("showing what's new for {tag} (saved notes)");
            self.whats_new = Some(release);
            cx.notify();
            return;
        }
        if first_run && raw.is_none() || !changed && raw.is_none() {
            return;
        }
        self.fetch_whats_new(tag, 0, cx);
    }

    /// Loads the notes of `tag` from GitHub, retrying a few times (the network
    /// may not be ready right after a restart).
    fn fetch_whats_new(&mut self, tag: String, attempt: u32, cx: &mut Context<Self>) {
        let request = tag.clone();
        spawn_blocking(
            cx,
            move || updater::fetch_release(&request),
            move |this, result, cx| match result {
                Ok(release) => {
                    log::info!("showing what's new for {}", release.tag);
                    this.whats_new = Some(release);
                    cx.notify();
                }
                Err(error) => {
                    log::warn!("cannot load the release notes of {tag} (attempt {}): {error}", attempt + 1);
                    if attempt < 4 {
                        cx.spawn(async move |this, cx| {
                            cx.background_executor().timer(Duration::from_secs(5 * (attempt as u64 + 1))).await;
                            let _ = this.update(cx, |this, cx| this.fetch_whats_new(tag, attempt + 1, cx));
                        })
                        .detach();
                    }
                }
            },
        );
    }
}
