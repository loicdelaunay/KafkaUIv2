//! Asset source: the default component icons, the extra Lucide icons used by
//! the application and the KafkaUI logo.

use std::borrow::Cow;

use gpui_kit::assets::{Assets, icon_assets};
use gpui_kit::{AssetSource, Result, SharedString};

icon_assets!(
    pub ExtraIcons,
    [
        Activity,
        ArrowUpRight,
        Boxes,
        Braces,
        Cable,
        CircleArrowUp,
        CircleStop,
        Clipboard,
        Clock,
        Columns3,
        Database,
        Download,
        Eraser,
        FileBadge,
        FileCode,
        FolderCode,
        FolderSearch,
        Funnel,
        FunnelX,
        Gauge,
        Gift,
        GlobeLock,
        Hash,
        KeyRound,
        Layers,
        LayoutGrid,
        Link,
        List,
        ListTree,
        ListFilter,
        ListRestart,
        Maximize2,
        Megaphone,
        Monitor,
        MessagesSquare,
        PartyPopper,
        Pencil,
        Plug,
        PlugZap,
        Radio,
        Rocket,
        RotateCcw,
        Save,
        Send,
        Server,
        ShieldAlert,
        Sparkles,
        SquarePen,
        TextSearch,
        Timer,
        Trash,
        Unplug,
        Wifi,
        WifiOff,
        X,
        Zap,
    ]
);

pub const LOGO_PATH: &str = "kafkaui/logo.png";
pub const LOGO_PNG: &[u8] = include_bytes!("../assets/logo.png");
pub const LOGO_128_PNG: &[u8] = include_bytes!("../assets/logo-128.png");

pub struct AppAssets;

impl AssetSource for AppAssets {
    fn load(&self, path: &str) -> Result<Option<Cow<'static, [u8]>>> {
        if path == LOGO_PATH {
            return Ok(Some(Cow::Borrowed(LOGO_PNG)));
        }
        if let Some(bytes) = ExtraIcons.load(path)? {
            return Ok(Some(bytes));
        }
        Assets.load(path)
    }

    fn list(&self, path: &str) -> Result<Vec<SharedString>> {
        let mut paths = Assets.list(path)?;
        paths.extend(ExtraIcons.list(path)?);
        if LOGO_PATH.starts_with(path) {
            paths.push(LOGO_PATH.into());
        }
        paths.sort();
        paths.dedup();
        Ok(paths)
    }
}

/// Window icon decoded from the embedded PNG.
pub fn window_icon() -> Option<std::sync::Arc<image::RgbaImage>> {
    image::load_from_memory_with_format(LOGO_128_PNG, image::ImageFormat::Png)
        .ok()
        .map(|img| std::sync::Arc::new(img.to_rgba8()))
}
