use zoom_uploader_agent::credentials;
pub use zoom_uploader_agent::{provider, run_agent_once, UploadRequest};

use zoom_recording_core::destinations::TestConnectionReport;
use zoom_recording_core::discovery::DiscoveryConfig;
use zoom_recording_core::ledger::DestinationConfig;

#[tauri::command]
pub fn store_credential(reference: String, password: String) -> Result<(), String> {
    credentials::store_secret(&reference, &password).map_err(|error| error.to_string())
}

#[tauri::command]
pub fn credential_exists(reference: String) -> Result<bool, String> {
    credentials::secret_exists(&reference).map_err(|error| error.to_string())
}

#[tauri::command]
pub fn delete_credential(reference: String) -> Result<(), String> {
    credentials::delete_secret(&reference).map_err(|error| error.to_string())
}

#[tauri::command]
pub async fn upload_recordings(
    app: tauri::AppHandle,
    mut request: UploadRequest,
) -> Result<zoom_recording_core::RunReport, String> {
    use tauri::Manager;
    let mut ledger_path = app
        .path()
        .app_data_dir()
        .map_err(|error| error.to_string())?;
    std::fs::create_dir_all(&ledger_path).map_err(|error| error.to_string())?;
    ledger_path.push("ledger.sqlite3");
    request.ledger_path = Some(ledger_path);
    run_agent_once(request)
        .await
        .map_err(|error| error.to_string())
}

#[tauri::command]
pub async fn test_destination(
    destination: DestinationConfig,
) -> Result<TestConnectionReport, String> {
    let destination = zoom_uploader_agent::provider::destination_provider(&destination)
        .map_err(|error| error.to_string())?;
    destination
        .test_connection()
        .await
        .map_err(|error| error.to_string())
}

#[tauri::command]
pub async fn scan_recordings(config: DiscoveryConfig) -> Result<serde_json::Value, String> {
    tokio::task::spawn_blocking(move || {
        let recordings =
            zoom_recording_core::discover_recordings(&config).map_err(|error| error.to_string())?;
        serde_json::to_value(recordings).map_err(|error| error.to_string())
    })
    .await
    .map_err(|error| error.to_string())?
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .invoke_handler(tauri::generate_handler![
            scan_recordings,
            test_destination,
            store_credential,
            credential_exists,
            delete_credential,
            upload_recordings
        ])
        .run(tauri::generate_context!())
        .expect("failed to run Zoom Local Recording Uploader");
}
