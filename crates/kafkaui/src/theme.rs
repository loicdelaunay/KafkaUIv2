//! Material Design 3 theming: a dynamic color scheme generated from a seed
//! color (HCT, `material-colors`), exposed as the [`M3`] global for our own
//! components and projected onto the gpui-component theme so the reused
//! controls (inputs, tables, menus, scrollbars) follow the same palette.

use gpui_kit::component::{Theme, ThemeMode};
use gpui_kit::*;
use material_colors::color::Rgb;
use material_colors::scheme::Scheme;
use material_colors::theme::ThemeBuilder;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ThemePreference {
    #[default]
    System,
    Light,
    Dark,
}

impl ThemePreference {
    pub const ALL: [ThemePreference; 3] = [Self::System, Self::Light, Self::Dark];
}

/// Seed colors offered in the settings.
pub const SEEDS: [(&str, u32); 8] = [
    ("Violet", 0x6750A4),
    ("Indigo", 0x4355B9),
    ("Bleu", 0x0B57D0),
    ("Cyan", 0x006A6A),
    ("Vert", 0x386A20),
    ("Ambre", 0x8B5000),
    ("Rose", 0x984061),
    ("Rouge", 0xB3261E),
];

pub const DEFAULT_SEED: u32 = 0x6750A4;

/// M3 color roles (plus success/warning harmonised groups).
#[allow(dead_code)]
#[derive(Debug, Clone, Copy)]
pub struct M3 {
    pub dark: bool,
    pub primary: Hsla,
    pub on_primary: Hsla,
    pub primary_container: Hsla,
    pub on_primary_container: Hsla,
    pub secondary: Hsla,
    pub on_secondary: Hsla,
    pub secondary_container: Hsla,
    pub on_secondary_container: Hsla,
    pub tertiary: Hsla,
    pub on_tertiary: Hsla,
    pub tertiary_container: Hsla,
    pub on_tertiary_container: Hsla,
    pub error: Hsla,
    pub on_error: Hsla,
    pub error_container: Hsla,
    pub on_error_container: Hsla,
    pub surface: Hsla,
    pub surface_dim: Hsla,
    pub surface_bright: Hsla,
    pub surface_container_lowest: Hsla,
    pub surface_container_low: Hsla,
    pub surface_container: Hsla,
    pub surface_container_high: Hsla,
    pub surface_container_highest: Hsla,
    pub on_surface: Hsla,
    pub on_surface_variant: Hsla,
    pub outline: Hsla,
    pub outline_variant: Hsla,
    pub inverse_surface: Hsla,
    pub inverse_on_surface: Hsla,
    pub inverse_primary: Hsla,
    pub scrim: Hsla,
    pub shadow: Hsla,
    pub success: Hsla,
    pub on_success: Hsla,
    pub success_container: Hsla,
    pub on_success_container: Hsla,
    pub warning: Hsla,
    pub on_warning: Hsla,
    pub warning_container: Hsla,
    pub on_warning_container: Hsla,
    // JSON syntax colors derived from the scheme.
    pub json_key: Hsla,
    pub json_string: Hsla,
    pub json_number: Hsla,
    pub json_literal: Hsla,
    pub json_punctuation: Hsla,
}

impl Global for M3 {}

pub trait M3Ext {
    fn m3(&self) -> &M3;
}

impl M3Ext for App {
    fn m3(&self) -> &M3 {
        self.global::<M3>()
    }
}

fn to_hsla(c: Rgb) -> Hsla {
    rgb(((c.red as u32) << 16) | ((c.green as u32) << 8) | c.blue as u32).into()
}

fn scheme(seed: u32, dark: bool) -> Scheme {
    let theme = ThemeBuilder::with_source(Rgb::from_u32(seed)).build();
    if dark { theme.schemes.dark } else { theme.schemes.light }
}

/// Overlay `layer` at `opacity` on top of `base` (M3 state layers).
pub fn state_layer(base: Hsla, layer: Hsla, opacity: f32) -> Hsla {
    base.blend(layer.opacity(opacity))
}

pub fn build(seed: u32, dark: bool) -> M3 {
    let s = scheme(seed, dark);
    let green = scheme(0x2E7D32, dark);
    let amber = scheme(0xB26A00, dark);
    let tertiary = to_hsla(s.tertiary);
    M3 {
        dark,
        primary: to_hsla(s.primary),
        on_primary: to_hsla(s.on_primary),
        primary_container: to_hsla(s.primary_container),
        on_primary_container: to_hsla(s.on_primary_container),
        secondary: to_hsla(s.secondary),
        on_secondary: to_hsla(s.on_secondary),
        secondary_container: to_hsla(s.secondary_container),
        on_secondary_container: to_hsla(s.on_secondary_container),
        tertiary,
        on_tertiary: to_hsla(s.on_tertiary),
        tertiary_container: to_hsla(s.tertiary_container),
        on_tertiary_container: to_hsla(s.on_tertiary_container),
        error: to_hsla(s.error),
        on_error: to_hsla(s.on_error),
        error_container: to_hsla(s.error_container),
        on_error_container: to_hsla(s.on_error_container),
        surface: to_hsla(s.surface),
        surface_dim: to_hsla(s.surface_dim),
        surface_bright: to_hsla(s.surface_bright),
        surface_container_lowest: to_hsla(s.surface_container_lowest),
        surface_container_low: to_hsla(s.surface_container_low),
        surface_container: to_hsla(s.surface_container),
        surface_container_high: to_hsla(s.surface_container_high),
        surface_container_highest: to_hsla(s.surface_container_highest),
        on_surface: to_hsla(s.on_surface),
        on_surface_variant: to_hsla(s.on_surface_variant),
        outline: to_hsla(s.outline),
        outline_variant: to_hsla(s.outline_variant),
        inverse_surface: to_hsla(s.inverse_surface),
        inverse_on_surface: to_hsla(s.inverse_on_surface),
        inverse_primary: to_hsla(s.inverse_primary),
        scrim: to_hsla(s.scrim),
        shadow: to_hsla(s.shadow),
        success: to_hsla(green.primary),
        on_success: to_hsla(green.on_primary),
        success_container: to_hsla(green.primary_container),
        on_success_container: to_hsla(green.on_primary_container),
        warning: to_hsla(amber.primary),
        on_warning: to_hsla(amber.on_primary),
        warning_container: to_hsla(amber.primary_container),
        on_warning_container: to_hsla(amber.on_primary_container),
        json_key: to_hsla(s.primary),
        json_string: to_hsla(green.primary),
        json_number: tertiary,
        json_literal: to_hsla(amber.primary),
        json_punctuation: to_hsla(s.outline),
    }
}

/// Resolves the effective dark flag for a preference.
pub fn is_dark(preference: ThemePreference, appearance: WindowAppearance) -> bool {
    match preference {
        ThemePreference::Light => false,
        ThemePreference::Dark => true,
        ThemePreference::System => matches!(appearance, WindowAppearance::Dark | WindowAppearance::VibrantDark),
    }
}

/// Installs the scheme: our M3 global + the gpui-component theme.
pub fn apply(seed: u32, dark: bool, cx: &mut App) {
    let m3 = build(seed, dark);
    cx.set_global(m3);
    Theme::change(if dark { ThemeMode::Dark } else { ThemeMode::Light }, None, cx);
    Theme::update(cx, |theme| {
        theme.font_family = "Segoe UI".into();
        theme.font_size = px(14.);
        theme.mono_font_family = "Consolas".into();
        theme.mono_font_size = px(13.);
        theme.radius = px(8.);
        theme.radius_lg = px(12.);
        theme.shadow = true;
        let c = &mut theme.colors;
        let hover = |base: Hsla| state_layer(base, m3.on_surface, 0.08);
        let press = |base: Hsla| state_layer(base, m3.on_surface, 0.12);
        c.background = m3.surface;
        c.foreground = m3.on_surface;
        c.border = m3.outline_variant;
        c.input = m3.outline;
        c.ring = m3.primary;
        c.caret = m3.primary;
        c.selection = m3.primary.opacity(0.32);
        c.primary = m3.primary;
        c.primary_foreground = m3.on_primary;
        c.primary_hover = state_layer(m3.primary, m3.on_primary, 0.08);
        c.primary_active = state_layer(m3.primary, m3.on_primary, 0.12);
        c.secondary = m3.secondary_container;
        c.secondary_foreground = m3.on_secondary_container;
        c.secondary_hover = state_layer(m3.secondary_container, m3.on_secondary_container, 0.08);
        c.secondary_active = state_layer(m3.secondary_container, m3.on_secondary_container, 0.12);
        c.muted = m3.surface_container_high;
        c.muted_foreground = m3.on_surface_variant;
        c.accent = m3.secondary_container;
        c.accent_foreground = m3.on_secondary_container;
        c.popover = m3.surface_container;
        c.popover_foreground = m3.on_surface;
        c.danger = m3.error;
        c.danger_foreground = m3.on_error;
        c.danger_hover = state_layer(m3.error, m3.on_error, 0.08);
        c.danger_active = state_layer(m3.error, m3.on_error, 0.12);
        c.success = m3.success;
        c.success_foreground = m3.on_success;
        c.success_hover = state_layer(m3.success, m3.on_success, 0.08);
        c.success_active = state_layer(m3.success, m3.on_success, 0.12);
        c.warning = m3.warning;
        c.warning_foreground = m3.on_warning;
        c.warning_hover = state_layer(m3.warning, m3.on_warning, 0.08);
        c.warning_active = state_layer(m3.warning, m3.on_warning, 0.12);
        c.info = m3.tertiary;
        c.info_foreground = m3.on_tertiary;
        c.info_hover = state_layer(m3.tertiary, m3.on_tertiary, 0.08);
        c.info_active = state_layer(m3.tertiary, m3.on_tertiary, 0.12);
        c.link = m3.primary;
        c.link_hover = m3.primary;
        c.link_active = m3.primary;
        c.list = m3.surface;
        c.list_even = m3.surface_container_low;
        c.list_head = m3.surface_container;
        c.list_hover = hover(m3.surface);
        c.list_active = m3.secondary_container;
        c.list_active_border = m3.secondary_container;
        c.table = m3.surface_container_lowest;
        c.table_even = m3.surface_container_low;
        c.table_head = m3.surface_container;
        c.table_head_foreground = m3.on_surface_variant;
        c.table_hover = hover(m3.surface_container_lowest);
        c.table_active = m3.secondary_container;
        c.table_active_border = m3.primary;
        c.table_row_border = m3.outline_variant.opacity(0.5);
        c.title_bar = m3.surface_container;
        c.title_bar_border = m3.surface_container;
        c.sidebar = m3.surface_container;
        c.sidebar_foreground = m3.on_surface_variant;
        c.sidebar_border = m3.surface_container;
        c.sidebar_accent = m3.secondary_container;
        c.sidebar_accent_foreground = m3.on_secondary_container;
        c.sidebar_primary = m3.primary;
        c.sidebar_primary_foreground = m3.on_primary;
        c.scrollbar = gpui_kit::transparent_black();
        c.scrollbar_thumb = m3.on_surface_variant.opacity(0.35);
        c.scrollbar_thumb_hover = m3.on_surface_variant.opacity(0.55);
        c.switch = m3.surface_container_highest;
        c.switch_thumb = m3.outline;
        c.slider_bar = m3.primary;
        c.slider_thumb = m3.primary;
        c.progress_bar = m3.primary;
        c.skeleton = m3.surface_container_highest;
        c.tab = gpui_kit::transparent_black();
        c.tab_active = m3.secondary_container;
        c.tab_active_foreground = m3.on_secondary_container;
        c.tab_bar = m3.surface_container;
        c.tab_foreground = m3.on_surface_variant;
        c.overlay = m3.scrim.opacity(0.32);
        c.window_border = m3.outline_variant;
        c.drag_border = m3.primary;
        c.drop_target = m3.primary.opacity(0.16);
        c.button = m3.surface_container_low;
        c.button_foreground = m3.primary;
        c.button_hover = press(m3.surface_container_low);
        c.button_active = press(m3.surface_container_low);
        c.button_primary = m3.primary;
        c.button_primary_foreground = m3.on_primary;
        c.button_primary_hover = state_layer(m3.primary, m3.on_primary, 0.08);
        c.button_primary_active = state_layer(m3.primary, m3.on_primary, 0.12);
        c.accordion = m3.surface_container_low;
        c.group_box = m3.surface_container_low;
        c.group_box_foreground = m3.on_surface;
        c.description_list_label = m3.surface_container;
        c.description_list_label_foreground = m3.on_surface_variant;
        c.status_bar = m3.surface_container;
        c.status_bar_border = m3.outline_variant;
    });
}
