use slint::{SharedString, VecModel};
use tenun_core::ui::{DownloadItemView, UiSnapshot};

use crate::{DownloadItemData, MainWindow};

fn view_to_slint(item: DownloadItemView) -> DownloadItemData {
    DownloadItemData {
        id: item.id as i32,
        filename: SharedString::from(item.filename),
        url: SharedString::from(item.url),
        dest_folder: SharedString::from(item.dest_folder),
        error_msg: SharedString::from(item.error_msg),
        progress_pct: item.progress_pct,
        progress_text: SharedString::from(item.progress_text),
        info_text: SharedString::from(item.info_text),
        status_str: SharedString::from(item.status_str),
        is_downloading: item.is_downloading,
        is_paused: item.is_paused,
        is_completed: item.is_completed,
        is_failed: item.is_failed,
    }
}

pub fn apply_snapshot(_: &MainWindow, model: &VecModel<DownloadItemData>, snapshot: UiSnapshot) {
    let slint_items: Vec<DownloadItemData> =
        snapshot.items.into_iter().map(view_to_slint).collect();
    model.set_vec(slint_items);
}
