pub mod credentials;
pub mod provider;

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use zoom_recording_core::discovery::DiscoveryConfig;
use zoom_recording_core::ledger::{DestinationConfig, Ledger};
use zoom_recording_core::queue::{QueueLimits, UploadQueue};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadRequest {
    #[serde(default)]
    pub discovery: DiscoveryConfig,
    pub destination: DestinationConfig,
    #[serde(default)]
    pub selected: Option<Vec<std::path::PathBuf>>,
    #[serde(default)]
    pub limits: Option<QueueLimits>,
    pub ledger_path: Option<std::path::PathBuf>,
}

pub async fn run_agent_once(
    mut request: UploadRequest,
) -> Result<zoom_recording_core::RunReport, zoom_recording_core::CoreError> {
    let limits: QueueLimits = request.limits.take().unwrap_or_default();
    limits.validate()?;
    let ledger_path = request.ledger_path.take().unwrap_or_else(|| {
        std::env::var("ZOOM_UPLOADER_LEDGER")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|_| {
                dirs::data_dir()
                    .unwrap_or_else(std::env::temp_dir)
                    .join("ZoomLocalUploader")
                    .join("ledger.sqlite3")
            })
    });
    let ledger = Arc::new(Ledger::open(&ledger_path)?);
    let provider = provider::destination_provider(&request.destination)?;
    provider
        .ensure_root()
        .await
        .map_err(|error| zoom_recording_core::CoreError::Destination(error.to_string()))?;

    let discovery_config = request.discovery.clone();
    let mut meetings = tokio::task::spawn_blocking(move || {
        zoom_recording_core::discover_recordings(&discovery_config)
    })
    .await
    .map_err(|error| zoom_recording_core::CoreError::Ledger(error.to_string()))??;
    if let Some(selected) = request.selected {
        for meeting in &mut meetings {
            meeting
                .assets
                .retain(|asset| selected.iter().any(|path| path == &asset.path));
        }
    }
    meetings.retain(|meeting| !meeting.assets.is_empty());

    ledger.upsert_destination(&request.destination)?;
    ledger.record_discovery(&meetings)?;
    ledger.enqueue_ready(&request.destination.id)?;

    let destination_concurrency = request.destination.concurrency;
    let queue = UploadQueue::new(
        ledger,
        provider,
        &request.destination.id,
        limits,
        destination_concurrency,
    );
    queue.run_until_idle().await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The request shape documented in the README must deserialize as written.
    #[test]
    fn documented_agent_config_deserializes_with_defaults() {
        let request: UploadRequest = serde_json::from_str(
            r#"{
                "destination": {"id": "primary", "name": "Primary", "kind": "local",
                                "config": {"root": "/archive"}},
                "limits": {"max_attempts": 3, "bytes_per_second": 2000000}
            }"#,
        )
        .expect("minimal agent config should deserialize");
        assert_eq!(request.destination.concurrency, 2);
        assert_eq!(request.discovery.stability_seconds, 15);
        assert!(!request.discovery.roots.is_empty());
        let limits = request.limits.unwrap();
        assert_eq!(limits.max_attempts, 3);
        assert_eq!(limits.chunk_bytes, QueueLimits::default().chunk_bytes);
        assert_eq!(limits.global_concurrency, 4);
        assert!(request.selected.is_none() && request.ledger_path.is_none());
    }

    #[test]
    fn zero_chunk_bytes_is_rejected() {
        let limits: QueueLimits = serde_json::from_str(r#"{"chunk_bytes": 0}"#).unwrap();
        assert!(limits.validate().is_err());
        assert!(QueueLimits::default().validate().is_ok());
    }
}
