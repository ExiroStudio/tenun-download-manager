//! Framework-agnostic UI core module (`tenun_core::ui`).
//!
//! Provides pure data formatting/parsing, state management, view-model projection,
//! and the [`UiController`] orchestrating the background Tokio runtime and
//! [`crate::DownloadManager`] without any dependency on a specific UI framework.

pub mod controller;
pub mod format;
pub mod model;

pub use controller::UiController;
pub use format::{
    fallback_filename_from_url, format_bytes, format_eta, format_probe_info, format_speed,
    is_http_url, normalize_http_url, parse_checksum_input, parse_speed_limit,
};
pub use model::{
    map_item_to_view, AddDownloadInput, AddUrlPreview, ClipboardTracker, DownloadItemState,
    DownloadItemView, DownloadTab, ParsedSettings, SettingsInput, UiNotification, UiSnapshot,
    UiState,
};
