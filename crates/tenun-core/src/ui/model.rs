//! Framework-agnostic UI state, view models, input forms, and event projection.

use crate::db::{DownloadRecord, DownloadStatus};
use crate::manager::{AddDownloadRequest, ManagerEvent};
use crate::ui::format::{
    format_bytes, format_eta, format_speed, normalize_http_url, parse_checksum_input,
    parse_speed_limit,
};
use std::path::PathBuf;

/// Navigation tab filter for the download list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DownloadTab {
    /// Show all download records.
    #[default]
    All = 0,
    /// Show active (`Probing`, `Downloading`, `Verifying`) and `Queued` downloads.
    Downloading = 1,
    /// Show completed downloads.
    Completed = 2,
}

impl DownloadTab {
    /// Converts a numeric tab index (`0`, `1`, `2`) into a [`DownloadTab`], defaulting to [`DownloadTab::All`].
    pub fn from_index(idx: i32) -> Self {
        match idx {
            1 => Self::Downloading,
            2 => Self::Completed,
            _ => Self::All,
        }
    }

    /// Returns the numeric tab index (`0`, `1`, `2`).
    pub fn as_index(self) -> i32 {
        self as i32
    }

    /// Returns `true` if a download with the given status belongs in this tab.
    pub fn matches_status(self, status: DownloadStatus) -> bool {
        match self {
            Self::All => true,
            Self::Downloading => status.is_active() || status == DownloadStatus::Queued,
            Self::Completed => status == DownloadStatus::Completed,
        }
    }
}

/// In-memory state of an individual download record tracked by the UI core.
#[derive(Debug, Clone, PartialEq)]
pub struct DownloadItemState {
    pub id: u64,
    pub uuid: String,
    pub filename: String,
    pub url: String,
    pub dest_dir: String,
    pub total_bytes: Option<u64>,
    pub downloaded_bytes: u64,
    pub speed_bps: f64,
    pub status: DownloadStatus,
    pub error_message: Option<String>,
}

impl From<DownloadRecord> for DownloadItemState {
    fn from(rec: DownloadRecord) -> Self {
        Self {
            id: rec.id,
            uuid: rec.uuid,
            filename: rec.filename,
            url: rec.url,
            dest_dir: rec.dest_dir,
            total_bytes: rec.total_bytes,
            downloaded_bytes: rec.downloaded_bytes,
            speed_bps: 0.0,
            status: rec.status,
            error_message: rec.error_message,
        }
    }
}

/// Pre-formatted, framework-agnostic view model for a single download item.
///
/// UI adapters (such as Slint) only need to copy these fields without any formatting or computation.
#[derive(Debug, Clone, PartialEq)]
pub struct DownloadItemView {
    pub id: u64,
    pub uuid: String,
    pub filename: String,
    pub url: String,
    pub dest_folder: String,
    pub error_msg: String,
    pub progress_pct: f32,
    pub progress_text: String,
    pub info_text: String,
    pub status_str: String,
    pub is_downloading: bool,
    pub is_paused: bool,
    pub is_completed: bool,
    pub is_failed: bool,
}

/// Complete, pre-computed snapshot of the main UI view state.
#[derive(Debug, Clone, PartialEq)]
pub struct UiSnapshot {
    pub active_tab: DownloadTab,
    pub count_all: usize,
    pub count_downloading: usize,
    pub count_completed: usize,
    pub active_count: usize,
    pub total_speed_bps: f64,
    pub footer_text: String,
    pub items: Vec<DownloadItemView>,
    pub selected_item: Option<DownloadItemView>,
}

/// Pre-formatted preview state for the Add Download dialog while/after probing a URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddUrlPreview {
    pub url: String,
    /// Suggested or detected filename. `None` indicates the UI should keep its current filename.
    pub filename: Option<String>,
    pub info_text: String,
    pub is_loading: bool,
    pub error: Option<String>,
}

/// Raw user inputs collected from the Add Download form.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AddDownloadInput {
    pub url: String,
    pub folder: String,
    pub custom_filename: String,
    pub connections: String,
    pub speed_limit: String,
    pub checksum: String,
}

impl AddDownloadInput {
    /// Converts raw UI form inputs into a validated [`AddDownloadRequest`].
    ///
    /// Returns `None` if `url` is empty after trimming.
    pub fn into_request(self) -> Option<AddDownloadRequest> {
        let url_str = self.url.trim().to_string();
        if url_str.is_empty() {
            return None;
        }

        let mut req = AddDownloadRequest::new(url_str);

        let folder_str = self.folder.trim();
        if !folder_str.is_empty() {
            req.output_dir = Some(PathBuf::from(folder_str));
        }

        let name_str = self.custom_filename.trim();
        if !name_str.is_empty() {
            req.filename = Some(name_str.to_string());
        }

        if let Ok(conns) = self.connections.trim().parse::<usize>() {
            req.options.connections = Some(conns);
        }

        if let Some(limit) = parse_speed_limit(&self.speed_limit) {
            req.options.limit_rate = Some(limit);
        }

        let check_str = self.checksum.trim();
        if !check_str.is_empty() {
            if let Some(expected) = parse_checksum_input(check_str) {
                req.options.expected_checksum = Some(expected);
            }
        }

        Some(req)
    }
}

/// Raw user inputs collected from the Settings dialog.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SettingsInput {
    pub default_folder: String,
    pub max_concurrent: String,
    pub global_speed_limit: String,
}

/// Parsed and validated settings produced from [`SettingsInput`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedSettings {
    pub default_folder: Option<String>,
    pub max_concurrent: Option<usize>,
    pub global_speed_limit: Option<u64>,
}

impl SettingsInput {
    /// Parses and normalizes raw settings form strings.
    pub fn parse(&self) -> ParsedSettings {
        let folder = self.default_folder.trim();
        let default_folder = if folder.is_empty() {
            None
        } else {
            Some(folder.to_string())
        };
        let max_concurrent = self.max_concurrent.trim().parse::<usize>().ok();
        let global_speed_limit = parse_speed_limit(&self.global_speed_limit);

        ParsedSettings {
            default_folder,
            max_concurrent,
            global_speed_limit,
        }
    }
}

/// High-level notifications emitted by the UI core for OS-level side effects (e.g., desktop toasts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UiNotification {
    /// A download finished successfully.
    DownloadCompleted {
        id: u64,
        filename: String,
        path: PathBuf,
    },
}

/// Tracks and deduplicates clipboard text to detect newly copied HTTP/HTTPS URLs.
#[derive(Debug, Default)]
pub struct ClipboardTracker {
    last_clipboard: String,
}

impl ClipboardTracker {
    /// Checks raw clipboard text and returns `Some(url)` only if it is a valid HTTP/HTTPS URL
    /// that differs from the previously observed clipboard URL.
    pub fn check(&mut self, raw_text: &str) -> Option<String> {
        let url = normalize_http_url(raw_text)?;
        if url != self.last_clipboard {
            self.last_clipboard = url.clone();
            Some(url)
        } else {
            None
        }
    }
}

/// Projects an internal [`DownloadItemState`] into a clean [`DownloadItemView`].
pub fn map_item_to_view(item: &DownloadItemState) -> DownloadItemView {
    let is_downloading = item.status.is_active();
    let is_paused = item.status == DownloadStatus::Paused;
    let is_completed = item.status == DownloadStatus::Completed;
    let is_failed = item.status == DownloadStatus::Failed
        || item.status == DownloadStatus::NeedsRefresh
        || item.status == DownloadStatus::Cancelled;

    let progress_pct = match (item.total_bytes, is_completed) {
        (_, true) => 1.0,
        (Some(total), false) if total > 0 => {
            (item.downloaded_bytes as f32 / total as f32).clamp(0.0, 1.0)
        }
        _ => 0.0,
    };

    let progress_text = match (item.total_bytes, is_completed) {
        (_, true) => "100%".to_string(),
        (Some(total), false) if total > 0 => {
            let pct = (item.downloaded_bytes as f64 / total as f64 * 100.0).clamp(0.0, 100.0);
            format!("{pct:.1}%")
        }
        _ => format_bytes(item.downloaded_bytes),
    };

    let info_text = match item.status {
        DownloadStatus::Downloading => {
            if let Some(total) = item.total_bytes {
                let remaining = total.saturating_sub(item.downloaded_bytes);
                let eta = format_eta(remaining, item.speed_bps);
                format!(
                    "{} / {} · {} · ETA {}",
                    format_bytes(item.downloaded_bytes),
                    format_bytes(total),
                    format_speed(item.speed_bps),
                    eta
                )
            } else {
                format!(
                    "{} · {}",
                    format_bytes(item.downloaded_bytes),
                    format_speed(item.speed_bps)
                )
            }
        }
        DownloadStatus::Completed => {
            format!("{} · Completed", format_bytes(item.downloaded_bytes))
        }
        DownloadStatus::Paused => {
            if let Some(total) = item.total_bytes {
                format!(
                    "{} / {} · Paused",
                    format_bytes(item.downloaded_bytes),
                    format_bytes(total)
                )
            } else {
                format!("{} · Paused", format_bytes(item.downloaded_bytes))
            }
        }
        DownloadStatus::Failed => format!(
            "Failed: {}",
            item.error_message.as_deref().unwrap_or("Unknown error")
        ),
        DownloadStatus::Queued => "Queued".to_string(),
        DownloadStatus::Probing => "Connecting...".to_string(),
        DownloadStatus::Verifying => "Verifying integrity...".to_string(),
        DownloadStatus::Cancelled => "Cancelled".to_string(),
        DownloadStatus::NeedsRefresh => "Download link expired".to_string(),
    };

    DownloadItemView {
        id: item.id,
        uuid: item.uuid.clone(),
        filename: item.filename.clone(),
        url: item.url.clone(),
        dest_folder: item.dest_dir.clone(),
        error_msg: item.error_message.as_deref().unwrap_or("").to_string(),
        progress_pct,
        progress_text,
        info_text,
        status_str: item.status.as_str().to_string(),
        is_downloading,
        is_paused,
        is_completed,
        is_failed,
    }
}

/// Framework-agnostic in-memory UI state synchronized with [`ManagerEvent`] updates.
#[derive(Debug, Default)]
pub struct UiState {
    downloads: Vec<DownloadItemState>,
    active_tab: DownloadTab,
    selected_id: Option<u64>,
    dirty: bool,
}

impl UiState {
    /// Creates a new [`UiState`] seeded with initial database records.
    pub fn new(initial_records: Vec<DownloadRecord>) -> Self {
        Self {
            downloads: initial_records
                .into_iter()
                .map(DownloadItemState::from)
                .collect(),
            active_tab: DownloadTab::All,
            selected_id: None,
            dirty: true,
        }
    }

    /// Returns the currently active tab.
    pub fn active_tab(&self) -> DownloadTab {
        self.active_tab
    }

    /// Updates the active tab and marks the state dirty.
    pub fn set_active_tab(&mut self, tab: DownloadTab) {
        self.active_tab = tab;
        self.dirty = true;
    }

    /// Updates the currently selected download ID (used for Detail/Action modal projection).
    pub fn set_selected_id(&mut self, id: Option<u64>) {
        self.selected_id = id;
    }

    /// Returns `true` if state has changed since the last [`UiState::take_snapshot`].
    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Returns a slice of all tracked download items.
    pub fn downloads(&self) -> &[DownloadItemState] {
        &self.downloads
    }

    /// Applies an incoming [`ManagerEvent`], optionally returning a [`UiNotification`].
    pub fn apply_manager_event(
        &mut self,
        event: ManagerEvent,
        added_dest_dir: Option<String>,
    ) -> Option<UiNotification> {
        match event {
            ManagerEvent::Added {
                id,
                uuid,
                filename,
                url,
            } => {
                if !self.downloads.iter().any(|d| d.id == id) {
                    self.downloads.insert(
                        0,
                        DownloadItemState {
                            id,
                            uuid,
                            filename,
                            url,
                            dest_dir: added_dest_dir.unwrap_or_default(),
                            total_bytes: None,
                            downloaded_bytes: 0,
                            speed_bps: 0.0,
                            status: DownloadStatus::Queued,
                            error_message: None,
                        },
                    );
                }
                self.dirty = true;
                None
            }
            ManagerEvent::StatusChanged { id, status } => {
                if let Some(item) = self.downloads.iter_mut().find(|d| d.id == id) {
                    item.status = status;
                    if !status.is_active() {
                        item.speed_bps = 0.0;
                    }
                    self.dirty = true;
                }
                None
            }
            ManagerEvent::Progress {
                id,
                downloaded_bytes,
                total_bytes,
                speed_bytes_per_sec,
            } => {
                if let Some(item) = self.downloads.iter_mut().find(|d| d.id == id) {
                    item.downloaded_bytes = downloaded_bytes;
                    if total_bytes.is_some() {
                        item.total_bytes = total_bytes;
                    }
                    item.speed_bps = speed_bytes_per_sec;
                    if item.status == DownloadStatus::Queued
                        || item.status == DownloadStatus::Probing
                    {
                        item.status = DownloadStatus::Downloading;
                    }
                    self.dirty = true;
                }
                None
            }
            ManagerEvent::Finished {
                id,
                path,
                total_bytes,
            } => {
                let filename = path
                    .file_name()
                    .map(|f| f.to_string_lossy().to_string())
                    .unwrap_or_default();
                if let Some(item) = self.downloads.iter_mut().find(|d| d.id == id) {
                    item.downloaded_bytes = total_bytes;
                    item.total_bytes = Some(total_bytes);
                    item.status = DownloadStatus::Completed;
                    item.speed_bps = 0.0;
                    self.dirty = true;
                }
                Some(UiNotification::DownloadCompleted { id, filename, path })
            }
            ManagerEvent::Failed { id, error } => {
                if let Some(item) = self.downloads.iter_mut().find(|d| d.id == id) {
                    item.status = DownloadStatus::Failed;
                    item.error_message = Some(error);
                    item.speed_bps = 0.0;
                    self.dirty = true;
                }
                None
            }
            ManagerEvent::Paused { id } => {
                if let Some(item) = self.downloads.iter_mut().find(|d| d.id == id) {
                    item.status = DownloadStatus::Paused;
                    item.speed_bps = 0.0;
                    self.dirty = true;
                }
                None
            }
            ManagerEvent::Cancelled { id } => {
                if let Some(item) = self.downloads.iter_mut().find(|d| d.id == id) {
                    item.status = DownloadStatus::Cancelled;
                    item.speed_bps = 0.0;
                    self.dirty = true;
                }
                None
            }
            ManagerEvent::Removed { id } => {
                self.downloads.retain(|d| d.id != id);
                if self.selected_id == Some(id) {
                    self.selected_id = None;
                }
                self.dirty = true;
                None
            }
        }
    }

    /// Builds a clean [`UiSnapshot`] of the current state without clearing `dirty`.
    pub fn snapshot(&self, include_selected: bool) -> UiSnapshot {
        let count_all = self.downloads.len();
        let count_downloading = self
            .downloads
            .iter()
            .filter(|d| DownloadTab::Downloading.matches_status(d.status))
            .count();
        let count_completed = self
            .downloads
            .iter()
            .filter(|d| DownloadTab::Completed.matches_status(d.status))
            .count();

        let active_count = self
            .downloads
            .iter()
            .filter(|d| d.status.is_active())
            .count();
        let total_speed_bps: f64 = self
            .downloads
            .iter()
            .filter(|d| d.status.is_active())
            .map(|d| d.speed_bps)
            .sum();
        let footer_text = format!("{active_count} active · {}", format_speed(total_speed_bps));

        let items: Vec<DownloadItemView> = self
            .downloads
            .iter()
            .filter(|d| self.active_tab.matches_status(d.status))
            .map(map_item_to_view)
            .collect();

        let selected_item = if include_selected {
            self.selected_id
                .and_then(|sel_id| self.downloads.iter().find(|d| d.id == sel_id))
                .map(map_item_to_view)
        } else {
            None
        };

        UiSnapshot {
            active_tab: self.active_tab,
            count_all,
            count_downloading,
            count_completed,
            active_count,
            total_speed_bps,
            footer_text,
            items,
            selected_item,
        }
    }

    /// Returns a clean [`UiSnapshot`] only if `dirty` is `true`, resetting `dirty` to `false`.
    pub fn take_snapshot(&mut self, include_selected: bool) -> Option<UiSnapshot> {
        if !self.dirty {
            return None;
        }
        self.dirty = false;
        Some(self.snapshot(include_selected))
    }

    /// Marks `dirty = false` and always returns a clean [`UiSnapshot`].
    pub fn snapshot_and_clear_dirty(&mut self, include_selected: bool) -> UiSnapshot {
        self.dirty = false;
        self.snapshot(include_selected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_map_item_to_view() {
        let item = DownloadItemState {
            id: 1,
            uuid: "test-uuid".to_string(),
            filename: "file.iso".to_string(),
            url: "https://example.com/file.iso".to_string(),
            dest_dir: "/tmp".to_string(),
            total_bytes: Some(1000),
            downloaded_bytes: 500,
            speed_bps: 100.0,
            status: DownloadStatus::Downloading,
            error_message: None,
        };

        let view = map_item_to_view(&item);
        assert_eq!(view.id, 1);
        assert_eq!(view.filename, "file.iso");
        assert_eq!(view.progress_pct, 0.5);
        assert_eq!(view.progress_text, "50.0%");
        assert!(view.is_downloading);
        assert!(!view.is_completed);
    }

    #[test]
    fn test_ui_state_events_and_snapshot() {
        let mut state = UiState::new(vec![]);
        assert!(state.take_snapshot(false).is_some());
        assert!(state.take_snapshot(false).is_none());

        state.apply_manager_event(
            ManagerEvent::Added {
                id: 1,
                uuid: "u1".to_string(),
                filename: "a.zip".to_string(),
                url: "https://example.com/a.zip".to_string(),
            },
            Some("/downloads".to_string()),
        );
        state.apply_manager_event(
            ManagerEvent::Progress {
                id: 1,
                downloaded_bytes: 512,
                total_bytes: Some(1024),
                speed_bytes_per_sec: 1024.0,
            },
            None,
        );

        state.set_selected_id(Some(1));
        let snap = state.take_snapshot(true).expect("snapshot should be dirty");
        assert_eq!(snap.count_all, 1);
        assert_eq!(snap.count_downloading, 1);
        assert_eq!(snap.count_completed, 0);
        assert_eq!(snap.active_count, 1);
        assert_eq!(snap.footer_text, "1 active · 1.0 KB/s");
        assert_eq!(snap.items.len(), 1);
        assert_eq!(snap.selected_item.as_ref().unwrap().id, 1);

        state.set_active_tab(DownloadTab::Completed);
        let snap_completed = state.take_snapshot(false).unwrap();
        assert_eq!(snap_completed.items.len(), 0);

        let notif = state.apply_manager_event(
            ManagerEvent::Finished {
                id: 1,
                path: PathBuf::from("/downloads/a.zip"),
                total_bytes: 1024,
            },
            None,
        );
        assert!(matches!(
            notif,
            Some(UiNotification::DownloadCompleted { id: 1, .. })
        ));
        let snap_after = state.take_snapshot(false).unwrap();
        assert_eq!(snap_after.count_completed, 1);
        assert_eq!(snap_after.items.len(), 1);
        assert!(snap_after.items[0].is_completed);
    }

    #[test]
    fn test_add_download_input_and_settings_parse() {
        let req = AddDownloadInput {
            url: " https://example.com/file.tar.gz ".to_string(),
            folder: "/tmp/dl".to_string(),
            custom_filename: "custom.tar.gz".to_string(),
            connections: "16".to_string(),
            speed_limit: "2 MB/s".to_string(),
            checksum: "sha256:deadbeef".to_string(),
        }
        .into_request()
        .expect("valid request");

        assert_eq!(req.url, "https://example.com/file.tar.gz");
        assert_eq!(req.output_dir, Some(PathBuf::from("/tmp/dl")));
        assert_eq!(req.filename, Some("custom.tar.gz".to_string()));
        assert_eq!(req.options.connections, Some(16));
        assert_eq!(req.options.limit_rate, Some(2 * 1024 * 1024));
        assert_eq!(
            req.options.expected_checksum.unwrap().hex_digest,
            "deadbeef"
        );

        let empty_req = AddDownloadInput::default().into_request();
        assert!(empty_req.is_none());

        let parsed_settings = SettingsInput {
            default_folder: " /data/dl ".to_string(),
            max_concurrent: " 5 ".to_string(),
            global_speed_limit: "500 KB".to_string(),
        }
        .parse();
        assert_eq!(parsed_settings.default_folder, Some("/data/dl".to_string()));
        assert_eq!(parsed_settings.max_concurrent, Some(5));
        assert_eq!(parsed_settings.global_speed_limit, Some(500 * 1024));
    }

    #[test]
    fn test_clipboard_tracker() {
        let mut tracker = ClipboardTracker::default();
        assert_eq!(tracker.check("hello world"), None);
        assert_eq!(
            tracker.check("  https://example.com/a.zip "),
            Some("https://example.com/a.zip".to_string())
        );
        // Same URL again is ignored
        assert_eq!(tracker.check("https://example.com/a.zip"), None);
        // Different URL is emitted
        assert_eq!(
            tracker.check("http://example.com/b.zip"),
            Some("http://example.com/b.zip".to_string())
        );
    }
}
