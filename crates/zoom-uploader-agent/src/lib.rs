pub mod credentials;
pub mod provider;

use std::collections::HashSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use zoom_recording_core::discovery::DiscoveryConfig;
use zoom_recording_core::ledger::{DestinationConfig, Ledger};
use zoom_recording_core::model::RecordingAsset;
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
    if let Some(selected) = &request.selected {
        let selected: HashSet<&std::path::Path> =
            selected.iter().map(|path| path.as_path()).collect();
        for meeting in &mut meetings {
            meeting
                .assets
                .retain(|asset| selected.contains(asset.path.as_path()));
        }
    }
    meetings.retain(|meeting| !meeting.assets.is_empty());

    ledger.upsert_destination(&request.destination)?;
    ledger.record_discovery(&meetings)?;
    // Queue only what this run discovered and was asked to upload. Assets recorded by
    // earlier runs (or filtered out by `selected`) must not be swept in.
    let assets: Vec<RecordingAsset> = meetings
        .iter()
        .flat_map(|meeting| meeting.assets.iter().cloned())
        .collect();
    ledger.enqueue_assets(&request.destination.id, &assets)?;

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

    fn media_files(root: &std::path::Path) -> Vec<String> {
        fn walk(dir: &std::path::Path, out: &mut Vec<String>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, out);
                } else if path.extension().is_some_and(|ext| ext == "mp4") {
                    out.push(path.file_name().unwrap().to_string_lossy().into_owned());
                }
            }
        }
        let mut found = Vec::new();
        walk(root, &mut found);
        found.sort();
        found
    }

    fn request(
        zoom: &std::path::Path,
        ledger: &std::path::Path,
        destination: &str,
        root: &std::path::Path,
        selected: Option<Vec<std::path::PathBuf>>,
    ) -> UploadRequest {
        UploadRequest {
            discovery: DiscoveryConfig {
                roots: vec![zoom.to_path_buf()],
                stability_seconds: 0,
                ..DiscoveryConfig::default()
            },
            destination: DestinationConfig {
                id: destination.into(),
                name: destination.into(),
                kind: "local".into(),
                concurrency: 2,
                config: serde_json::json!({ "root": root }),
            },
            selected,
            limits: None,
            ledger_path: Some(ledger.to_path_buf()),
        }
    }

    #[tokio::test]
    async fn selected_paths_limit_what_is_queued_for_every_destination() {
        let temp = tempfile::tempdir().unwrap();
        let zoom = temp.path().join("zoom");
        let alpha = zoom.join("2026-12-05 09.30.00 Alpha 111111111");
        let bravo = zoom.join("2026-12-05 10.30.00 Bravo 222222222");
        for (folder, name) in [(&alpha, "alpha.mp4"), (&bravo, "bravo.mp4")] {
            std::fs::create_dir_all(folder).unwrap();
            std::fs::write(folder.join(name), format!("recording {name}")).unwrap();
        }
        let ledger = temp.path().join("ledger.sqlite3");
        let roots: Vec<_> = (1..=3)
            .map(|n| temp.path().join(format!("dest{n}")))
            .collect();

        // Destination 1 receives everything; both assets are now known to the ledger.
        let report = run_agent_once(request(&zoom, &ledger, "d1", &roots[0], None))
            .await
            .unwrap();
        assert_eq!(report.verified, 2);
        assert_eq!(media_files(&roots[0]).len(), 2);

        // Destination 2 is asked for one file. The other asset is already in the ledger
        // but was not selected, so it must not be sent.
        let selected = vec![alpha.join("alpha.mp4")];
        let report = run_agent_once(request(&zoom, &ledger, "d2", &roots[1], Some(selected)))
            .await
            .unwrap();
        assert_eq!(report.verified, 1);
        assert_eq!(media_files(&roots[1]).len(), 1);

        // An empty selection selects nothing.
        let report = run_agent_once(request(&zoom, &ledger, "d3", &roots[2], Some(Vec::new())))
            .await
            .unwrap();
        assert_eq!(report.processed, 0);
        assert!(media_files(&roots[2]).is_empty());

        // Selecting everything later completes destination 2 without re-sending the first file.
        let report = run_agent_once(request(&zoom, &ledger, "d2", &roots[1], None))
            .await
            .unwrap();
        assert_eq!(report.verified, 1);
        assert_eq!(media_files(&roots[1]).len(), 2);
    }
}
