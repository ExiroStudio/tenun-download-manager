use slint::{ModelRc, VecModel};
use tenun_core::ui::UiController;

use crate::utils::apply_snapshot;
slint::include_modules!();
mod utils;
fn main() -> Result<(), slint::PlatformError> {
    let app = match MainWindow::new() {
        Ok(win) => win,
        Err(e) => {
            tracing::warn!(
                "Default UI renderer failed ({e}). Attempting software renderer fallback..."
            );
            std::env::set_var("SLINT_BACKEND", "software");
            MainWindow::new()?
        }
    };

    let controller =
        UiController::init_default().expect("Failed to initialize Tenun UI core controller");

    let downloads_model = std::rc::Rc::new(VecModel::<DownloadItemData>::default());
    app.global::<State>()
        .set_downloads(ModelRc::from(downloads_model.clone()));

    apply_snapshot(&app, &downloads_model, controller.snapshot(false));

    if std::env::var("CI").is_err() && std::env::var("TENUN_HEADLESS").is_err() {
        app.run()?;
    }
    Ok(())
}
