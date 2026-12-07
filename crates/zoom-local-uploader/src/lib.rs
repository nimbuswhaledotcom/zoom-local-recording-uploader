//! Tauri shell. Every command is a thin wrapper over `zoom_uploader_agent`, where the work
//! (and its tests) lives; blocking keychain, file system and SQLite work is already moved
//! onto the blocking pool there, so these commands never stall the UI.

use tauri::Manager;
use zoom_recording_core::destinations::TestConnectionReport;
use zoom_recording_core::discovery::DiscoveryConfig;
use zoom_recording_core::ledger::DestinationConfig;
use zoom_recording_core::model::MeetingRecord;
use zoom_recording_core::RunReport;
use zoom_uploader_agent::{api, run_agent_once, UploadRequest};

fn message(error: impl std::fmt::Display) -> String {
    error.to_string()
}

#[tauri::command]
async fn scan_recordings(config: DiscoveryConfig) -> Result<Vec<MeetingRecord>, String> {
    api::scan_recordings(config).await.map_err(message)
}

#[tauri::command]
async fn test_destination(destination: DestinationConfig) -> Result<TestConnectionReport, String> {
    api::test_destination(destination).await.map_err(message)
}

/// Store a secret in the keychain. The UI can store, check, and delete secrets but there is
/// deliberately no command that returns one: secrets are only read inside this process.
#[tauri::command]
async fn store_credential(reference: String, password: String) -> Result<(), String> {
    api::store_credential(reference, password)
        .await
        .map_err(message)
}

#[tauri::command]
async fn credential_exists(reference: String) -> Result<bool, String> {
    api::credential_exists(reference).await.map_err(message)
}

#[tauri::command]
async fn delete_credential(reference: String) -> Result<(), String> {
    api::delete_credential(reference).await.map_err(message)
}

#[tauri::command]
async fn upload_recordings(
    app: tauri::AppHandle,
    mut request: UploadRequest,
) -> Result<RunReport, String> {
    // The ledger always lives in the app's own data directory, whatever the UI sent.
    let directory = app.path().app_data_dir().map_err(message)?;
    request.ledger_path = Some(directory.join("ledger.sqlite3"));
    run_agent_once(request).await.map_err(message)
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
