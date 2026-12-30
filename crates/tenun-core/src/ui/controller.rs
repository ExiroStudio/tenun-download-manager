//! Framework-agnostic UI controller orchestrating Tokio runtime, `DownloadManager`,
//! event subscription, URL probing, and state synchronization.

use crate::db::Database;
use crate::error::{Result, TenunError};
use crate::manager::{DownloadManager, DownloadManagerConfig, ManagerEvent};
use crate::probe::{build_client, probe, RequestOptions};
use crate::ui::format::{fallback_filename_from_url, format_probe_info, normalize_http_url};
use crate::ui::model::{
    AddDownloadInput, AddUrlPreview, ClipboardTracker, DownloadTab, ParsedSettings, SettingsInput,
    UiNotification, UiSnapshot, UiState,
};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tracing::{error, warn};

struct UiControllerInner {
    manager: DownloadManager,
    rt_handle: tokio::runtime::Handle,
    state: Mutex<UiState>,
    notifications: Mutex<Vec<UiNotification>>,
    clipboard: Mutex<ClipboardTracker>,
    default_download_dir: String,
    default_concurrent: usize,
    _rt_shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

/// Cloneable controller bridging any desktop/GUI frontend with [`DownloadManager`].
///
/// Manages a dedicated background Tokio runtime, keeps an in-memory [`UiState`]
/// synchronized with [`ManagerEvent`]s, and exposes pre-formatted [`UiSnapshot`]s
/// plus non-blocking command methods for the UI thread.
#[derive(Clone)]
pub struct UiController {
    inner: Arc<UiControllerInner>,
}

impl UiController {
    /// Initializes the UI core using default application directories and SQLite database.
    pub fn init_default() -> Result<Self> {
        let config = DownloadManagerConfig::default();
        Self::init_with_factory(DownloadManager::init_default, config)
    }

    /// Initializes the UI core with an explicit [`Database`] and [`DownloadManagerConfig`].
    pub fn with_database_and_config(db: Database, config: DownloadManagerConfig) -> Result<Self> {
        let mgr_config = config.clone();
        Self::init_with_factory(move || DownloadManager::new(db, mgr_config), config)
    }

    fn init_with_factory<F>(factory: F, config: DownloadManagerConfig) -> Result<Self>
    where
        F: FnOnce() -> Result<DownloadManager>,
    {
        let (rt_tx, rt_rx) = std::sync::mpsc::channel();
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        std::thread::Builder::new()
            .name("tenun-ui-tokio".to_string())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .expect("Failed to initialize background Tokio runtime");
                let handle = rt.handle().clone();
                let _ = rt_tx.send(handle);
                rt.block_on(async move {
                    let _ = shutdown_rx.await;
                });
            })
            .map_err(TenunError::Io)?;

        let rt_handle = rt_rx.recv().map_err(|_| {
            TenunError::Platform("Failed to receive background Tokio runtime handle".to_string())
        })?;

        let _rt_guard = rt_handle.enter();
        let manager = factory()?;
        let initial_records = manager.db().list(None, None).unwrap_or_default();

        let inner = Arc::new(UiControllerInner {
            manager: manager.clone(),
            rt_handle: rt_handle.clone(),
            state: Mutex::new(UiState::new(initial_records)),
            notifications: Mutex::new(Vec::new()),
            clipboard: Mutex::new(ClipboardTracker::default()),
            default_download_dir: config.default_download_dir.to_string_lossy().to_string(),
            default_concurrent: config.max_concurrent_downloads,
            _rt_shutdown_tx: Some(shutdown_tx),
        });

        // Subscribe to DownloadManager broadcast events on the background Tokio runtime.
        let weak_inner = Arc::downgrade(&inner);
        let db = manager.db().clone();
        let mut event_rx = manager.subscribe();

        rt_handle.spawn(async move {
            loop {
                match event_rx.recv().await {
                    Ok(event) => {
                        let Some(ctrl) = weak_inner.upgrade() else {
                            break;
                        };
                        let added_dest_dir = match &event {
                            ManagerEvent::Added { id, .. } => {
                                db.get(*id).ok().flatten().map(|r| r.dest_dir)
                            }
                            _ => None,
                        };
                        let notification = {
                            let mut state = ctrl.state.lock().unwrap();
                            state.apply_manager_event(event, added_dest_dir)
                        };
                        if let Some(notif) = notification {
                            ctrl.notifications.lock().unwrap().push(notif);
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                        warn!("UI event subscriber lagged by {skipped} events");
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });

        Ok(Self { inner })
    }

    /// Returns the default download directory path as a displayable string.
    pub fn default_download_dir(&self) -> &str {
        &self.inner.default_download_dir
    }

    /// Returns the default maximum concurrent downloads formatted as a string.
    pub fn default_concurrent_str(&self) -> String {
        self.inner.default_concurrent.to_string()
    }

    /// Returns a direct reference to the underlying [`DownloadManager`].
    pub fn manager(&self) -> &DownloadManager {
        &self.inner.manager
    }

    /// Builds and returns a clean [`UiSnapshot`] immediately, clearing the `dirty` flag.
    pub fn snapshot(&self, include_selected: bool) -> UiSnapshot {
        let mut state = self.inner.state.lock().unwrap();
        state.snapshot_and_clear_dirty(include_selected)
    }

    /// Returns a clean [`UiSnapshot`] only if state changed since the last snapshot.
    ///
    /// Designed to be called from a periodic UI refresh timer (e.g. 10 Hz / 100 ms).
    pub fn poll_snapshot(&self, include_selected: bool) -> Option<UiSnapshot> {
        let mut state = self.inner.state.lock().unwrap();
        state.take_snapshot(include_selected)
    }

    /// Drains all pending [`UiNotification`]s (such as download completion events).
    pub fn drain_notifications(&self) -> Vec<UiNotification> {
        let mut queue = self.inner.notifications.lock().unwrap();
        std::mem::take(&mut *queue)
    }

    /// Switches the active tab filter and immediately returns the updated [`UiSnapshot`].
    pub fn set_active_tab(&self, tab: DownloadTab, include_selected: bool) -> UiSnapshot {
        let mut state = self.inner.state.lock().unwrap();
        state.set_active_tab(tab);
        state.snapshot_and_clear_dirty(include_selected)
    }

    /// Sets the currently selected download ID for detail/action modal projection.
    pub fn set_selected_id(&self, id: Option<u64>) {
        let mut state = self.inner.state.lock().unwrap();
        state.set_selected_id(id);
    }

    /// Validates a clipboard string and returns `Some(url)` if it is a new HTTP/HTTPS URL.
    pub fn check_clipboard_text(&self, raw_text: &str) -> Option<String> {
        self.inner.clipboard.lock().unwrap().check(raw_text)
    }

    /// Prepares initial preview data for the Add Download dialog before probing completes.
    ///
    /// Returns `None` if `raw_url` is empty after trimming.
    pub fn prepare_add_url(&self, raw_url: &str) -> Option<AddUrlPreview> {
        let url = raw_url.trim().to_string();
        if url.is_empty() {
            return None;
        }
        let filename = fallback_filename_from_url(&url);
        Some(AddUrlPreview {
            url,
            filename: Some(filename),
            info_text: "Connecting...".to_string(),
            is_loading: true,
            error: None,
        })
    }

    /// Probes a remote URL asynchronously on the background runtime and invokes `on_result`
    /// with a clean [`AddUrlPreview`].
    ///
    /// Non-HTTP(S) URLs are ignored without spawning a probe task.
    pub fn probe_url(
        &self,
        raw_url: &str,
        emit_error: bool,
        on_result: impl FnOnce(AddUrlPreview) + Send + 'static,
    ) {
        let Some(url_str) = normalize_http_url(raw_url) else {
            return;
        };

        self.inner.rt_handle.spawn(async move {
            let opts = RequestOptions::default();
            let client = build_client(&opts).unwrap_or_default();
            match probe(&client, &url_str, &opts).await {
                Ok(info) => {
                    let info_text = format_probe_info(&info);
                    on_result(AddUrlPreview {
                        url: url_str,
                        filename: Some(info.filename),
                        info_text,
                        is_loading: false,
                        error: None,
                    });
                }
                Err(e) if emit_error => {
                    let msg = e.to_string();
                    on_result(AddUrlPreview {
                        url: url_str,
                        filename: None,
                        info_text: format!("Probe error: {msg}"),
                        is_loading: false,
                        error: Some(msg),
                    });
                }
                Err(_) => {}
            }
        });
    }

    /// Parses [`AddDownloadInput`] and enqueues the download on the background runtime.
    pub fn submit_add_download(&self, input: AddDownloadInput) {
        let Some(req) = input.into_request() else {
            return;
        };
        let mgr = self.inner.manager.clone();
        self.inner.rt_handle.spawn(async move {
            if let Err(e) = mgr.add(req).await {
                error!("Failed to submit download: {e}");
            }
        });
    }

    /// Pauses a download asynchronously.
    pub fn pause_download(&self, id: u64) {
        let mgr = self.inner.manager.clone();
        self.inner.rt_handle.spawn(async move {
            let _ = mgr.pause(id).await;
        });
    }

    /// Resumes a paused or queued download asynchronously.
    pub fn resume_download(&self, id: u64) {
        let mgr = self.inner.manager.clone();
        self.inner.rt_handle.spawn(async move {
            let _ = mgr.resume(id).await;
        });
    }

    /// Retries a failed or interrupted download asynchronously.
    pub fn retry_download(&self, id: u64) {
        self.resume_download(id);
    }

    /// Cancels an active or queued download asynchronously.
    pub fn cancel_download(&self, id: u64) {
        let mgr = self.inner.manager.clone();
        self.inner.rt_handle.spawn(async move {
            let _ = mgr.cancel(id).await;
        });
    }

    /// Removes a download from the list and database, optionally deleting the file on disk.
    pub fn delete_download(&self, id: u64, delete_file: bool) {
        let mgr = self.inner.manager.clone();
        self.inner.rt_handle.spawn(async move {
            let _ = mgr.remove(id, delete_file).await;
        });
    }

    /// Resolves the full output file path (`dest_dir/filename`) for a download ID.
    pub fn resolve_download_file_path(&self, id: u64) -> Option<PathBuf> {
        self.inner
            .manager
            .get(id)
            .ok()
            .flatten()
            .map(|rec| PathBuf::from(&rec.dest_dir).join(&rec.filename))
    }

    /// Resolves the destination folder path (`dest_dir`) for a download ID.
    pub fn resolve_download_folder_path(&self, id: u64) -> Option<PathBuf> {
        self.inner
            .manager
            .get(id)
            .ok()
            .flatten()
            .map(|rec| PathBuf::from(&rec.dest_dir))
    }

    /// Parses [`SettingsInput`], applies manager runtime settings asynchronously,
    /// and returns the [`ParsedSettings`] for UI state synchronization.
    pub fn save_settings(&self, input: SettingsInput) -> ParsedSettings {
        let parsed = input.parse();

        if let Some(concur) = parsed.max_concurrent {
            let mgr = self.inner.manager.clone();
            self.inner.rt_handle.spawn(async move {
                let _ = mgr.set_max_concurrent(concur).await;
            });
        }

        let speed_opt = parsed.global_speed_limit;
        let mgr = self.inner.manager.clone();
        self.inner.rt_handle.spawn(async move {
            let _ = mgr.set_global_speed_limit(speed_opt).await;
        });

        parsed
    }

    /// Requests graceful shutdown of the underlying [`DownloadManager`] actor.
    pub fn shutdown(&self) {
        let mgr = self.inner.manager.clone();
        self.inner.rt_handle.spawn(async move {
            mgr.shutdown().await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::category::FileCategory;
    use crate::db::{DownloadStatus, NewDownloadRecord};
    use tempfile::tempdir;

    #[test]
    fn test_ui_controller_lifecycle_and_queries() {
        let dir = tempdir().unwrap();
        let db = Database::in_memory().unwrap();
        let id = db
            .insert(&NewDownloadRecord::new(
                "https://example.com/file.zip",
                "file.zip",
                dir.path().to_string_lossy().as_ref(),
                FileCategory::Compressed,
                DownloadStatus::Paused,
                0,
                RequestOptions::default(),
            ))
            .unwrap();

        let config = DownloadManagerConfig {
            max_concurrent_downloads: 4,
            global_speed_limit: None,
            default_download_dir: dir.path().to_path_buf(),
        };

        let ctrl = UiController::with_database_and_config(db, config).unwrap();
        assert_eq!(ctrl.default_concurrent_str(), "4");
        assert_eq!(
            ctrl.default_download_dir(),
            dir.path().to_string_lossy().as_ref()
        );

        let snap = ctrl.snapshot(false);
        assert_eq!(snap.count_all, 1);
        assert_eq!(snap.items[0].filename, "file.zip");
        assert!(ctrl.poll_snapshot(false).is_none());

        assert_eq!(
            ctrl.resolve_download_file_path(id),
            Some(dir.path().join("file.zip"))
        );
        assert_eq!(
            ctrl.resolve_download_folder_path(id),
            Some(dir.path().to_path_buf())
        );

        let snap_tab = ctrl.set_active_tab(DownloadTab::Completed, false);
        assert_eq!(snap_tab.items.len(), 0);

        let snap_all = ctrl.set_active_tab(DownloadTab::All, false);
        assert_eq!(snap_all.items.len(), 1);
        assert_eq!(
            snap_all.items[0].status_str,
            DownloadStatus::Paused.as_str()
        );

        let preview = ctrl
            .prepare_add_url("  https://example.com/app.tar.gz ")
            .unwrap();
        assert_eq!(preview.url, "https://example.com/app.tar.gz");
        assert_eq!(preview.filename.as_deref(), Some("app.tar.gz"));
        assert!(preview.is_loading);

        let parsed = ctrl.save_settings(SettingsInput {
            default_folder: dir.path().to_string_lossy().to_string(),
            max_concurrent: "2".to_string(),
            global_speed_limit: "1 MB/s".to_string(),
        });
        assert_eq!(parsed.max_concurrent, Some(2));
        assert_eq!(parsed.global_speed_limit, Some(1024 * 1024));

        ctrl.shutdown();
    }
}
