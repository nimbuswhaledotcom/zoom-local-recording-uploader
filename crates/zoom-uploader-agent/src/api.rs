//! Operations a front end (the desktop shell, a service wrapper) needs.
//!
//! Everything that blocks (keychain access, which can wait on a system prompt, file system
//! scans, SQLite) runs on the blocking thread pool, so callers on an async runtime or a UI
//! thread are never stalled.

use zoom_recording_core::destinations::TestConnectionReport;
use zoom_recording_core::discovery::DiscoveryConfig;
use zoom_recording_core::ledger::DestinationConfig;
use zoom_recording_core::model::MeetingRecord;
use zoom_recording_core::{CoreError, Result};

use crate::{credentials, provider};

/// Run blocking work on the blocking pool and flatten its result.
pub(crate) async fn blocking<T, F>(work: F) -> Result<T>
where
    F: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| CoreError::Io(std::io::Error::other(error)))?
}

/// Discover recordings on disk.
pub async fn scan_recordings(config: DiscoveryConfig) -> Result<Vec<MeetingRecord>> {
    blocking(move || zoom_recording_core::discover_recordings(&config)).await
}

/// Write, read back, and delete a temporary object at the destination.
pub async fn test_destination(destination: DestinationConfig) -> Result<TestConnectionReport> {
    // Building the provider resolves keychain references, which blocks.
    let provider = blocking(move || provider::destination_provider(&destination)).await?;
    provider
        .test_connection()
        .await
        .map_err(|error| CoreError::Destination(error.to_string()))
}

/// Save a secret in the OS keychain under this application's namespace.
pub async fn store_credential(reference: String, secret: String) -> Result<()> {
    blocking(move || credentials::store_secret(&reference, &secret)).await
}

/// Whether a secret is stored. The value itself is never returned.
pub async fn credential_exists(reference: String) -> Result<bool> {
    blocking(move || credentials::secret_exists(&reference)).await
}

pub async fn delete_credential(reference: String) -> Result<()> {
    blocking(move || credentials::delete_secret(&reference)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn scan_finds_meeting_folders_without_blocking_the_caller() {
        let temp = tempfile::tempdir().unwrap();
        let folder = temp.path().join("2026-12-05 09.30.00 Planning 123456789");
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("video.mp4"), b"data").unwrap();
        let meetings = scan_recordings(DiscoveryConfig {
            roots: vec![temp.path().to_path_buf()],
            stability_seconds: 0,
            ..DiscoveryConfig::default()
        })
        .await
        .unwrap();
        assert_eq!(meetings.len(), 1);
        assert_eq!(meetings[0].topic, "Planning");
    }

    #[tokio::test]
    async fn connection_test_round_trips_a_temporary_object() {
        let temp = tempfile::tempdir().unwrap();
        let destination = DestinationConfig {
            id: "d".into(),
            name: "d".into(),
            kind: "local".into(),
            concurrency: 1,
            config: serde_json::json!({"root": temp.path()}),
        };
        let report = test_destination(destination).await.unwrap();
        assert!(report.ok, "{report:?}");
        // The probe cleans up after itself.
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn connection_test_refuses_foreign_keychain_references() {
        let destination = DestinationConfig {
            id: "d".into(),
            name: "d".into(),
            kind: "local".into(),
            concurrency: 1,
            config: serde_json::json!({"root": {"$secret": "login/chrome"}}),
        };
        assert!(test_destination(destination).await.is_err());
    }

    #[tokio::test]
    async fn credential_calls_reject_references_outside_the_namespace() {
        assert!(store_credential("login/x".into(), "s".into())
            .await
            .is_err());
        assert!(credential_exists("login/x".into()).await.is_err());
        assert!(delete_credential("login/x".into()).await.is_err());
    }
}
