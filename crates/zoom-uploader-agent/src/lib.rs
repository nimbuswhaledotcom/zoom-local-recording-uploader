pub mod api;
pub mod cli;
pub mod credentials;
pub mod provider;

use std::collections::HashSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use zoom_recording_core::discovery::DiscoveryConfig;
use zoom_recording_core::ledger::{DestinationConfig, Ledger};
use zoom_recording_core::model::RecordingAsset;
use zoom_recording_core::queue::{QueueLimits, UploadQueue};
use zoom_recording_core::{CoreError, RunReport};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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

/// Run one complete cycle: discover, queue, upload, verify, and publish metadata.
pub async fn run_agent_once(request: UploadRequest) -> Result<RunReport, CoreError> {
    run_agent_until(request, std::future::pending()).await
}

/// Like [`run_agent_once`], but stops gracefully when `shutdown` completes: transfers in
/// progress are paused (and aborted at the destination where that frees resources), their
/// progress is saved, and the report so far is returned. The next run resumes them.
pub async fn run_agent_until<S>(
    mut request: UploadRequest,
    shutdown: S,
) -> Result<RunReport, CoreError>
where
    S: std::future::Future<Output = ()>,
{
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

    // Opening the ledger and building the provider (which may read the keychain) block.
    let destination = request.destination.clone();
    let (ledger, provider) = api::blocking(move || {
        let ledger = Arc::new(Ledger::open(&ledger_path)?);
        let provider = provider::destination_provider(&destination)?;
        Ok((ledger, provider))
    })
    .await?;
    provider
        .ensure_root()
        .await
        .map_err(|error| CoreError::Destination(error.to_string()))?;

    let mut meetings = api::scan_recordings(request.discovery.clone()).await?;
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

    // Queue only what this run discovered and was asked to upload. Assets recorded by
    // earlier runs (or filtered out by `selected`) must not be swept in.
    let destination = request.destination.clone();
    let queued_ledger = ledger.clone();
    api::blocking(move || {
        queued_ledger.upsert_destination(&destination)?;
        queued_ledger.record_discovery(&meetings)?;
        let assets: Vec<RecordingAsset> = meetings
            .iter()
            .flat_map(|meeting| meeting.assets.iter().cloned())
            .collect();
        queued_ledger.enqueue_assets(&destination.id, &assets)?;
        Ok(())
    })
    .await?;

    let queue = UploadQueue::new(
        ledger,
        provider,
        &request.destination.id,
        limits,
        request.destination.concurrency,
    );
    let run = queue.run_until_idle();
    tokio::pin!(run);
    tokio::select! {
        report = &mut run => report,
        () = shutdown => {
            queue.stop();
            run.await
        }
    }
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
    fn a_misspelled_key_is_an_error_instead_of_silently_using_defaults() {
        let destination = r#""destination": {"id": "p", "name": "P", "kind": "local",
                                              "config": {"root": "/archive"}}"#;
        let parse = |extra: &str| {
            serde_json::from_str::<UploadRequest>(&format!("{{{destination}{extra}}}"))
        };
        assert!(parse("").is_ok());
        // Top level, limits and discovery each reject an unknown key and name it.
        for (extra, key) in [
            (r#", "limit": {"max_attempts": 3}"#, "limit"),
            (r#", "limits": {"max_attempt": 3}"#, "max_attempt"),
            (r#", "limits": {"chunk_byte": 1}"#, "chunk_byte"),
            (
                r#", "discovery": {"stability_second": 1}"#,
                "stability_second",
            ),
        ] {
            let error = parse(extra).unwrap_err().to_string();
            assert!(
                error.contains("unknown field") && error.contains(key),
                "{error}"
            );
        }
        // Every documented key is still accepted.
        assert!(parse(
            r#", "discovery": {"roots": ["/z"], "artifact_patterns": ["x$"], "stability_seconds": 1, "max_depth": 2},
                 "selected": ["/z/a.mp4"], "ledger_path": "/l.sqlite3",
                 "limits": {"max_attempts": 1, "base_retry_seconds": 1, "max_retry_seconds": 2,
                            "chunk_bytes": 1024, "global_concurrency": 1, "bytes_per_second": 100}"#
        )
        .is_ok());
    }

    #[test]
    fn zero_chunk_bytes_is_rejected() {
        let limits: QueueLimits = serde_json::from_str(r#"{"chunk_bytes": 0}"#).unwrap();
        assert!(limits.validate().is_err());
        assert!(QueueLimits::default().validate().is_ok());
        let huge: QueueLimits =
            serde_json::from_str(r#"{"chunk_bytes": 18446744073709551615}"#).unwrap();
        assert!(
            huge.validate().is_err(),
            "an unbounded part buffer is refused"
        );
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

    #[tokio::test]
    async fn an_overlapping_run_on_the_same_ledger_is_refused_without_touching_jobs() {
        let temp = tempfile::tempdir().unwrap();
        let zoom = temp.path().join("zoom");
        let folder = zoom.join("2026-12-05 09.30.00 Busy 111111111");
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("busy.mp4"), b"recording").unwrap();
        let ledger = temp.path().join("ledger.sqlite3");
        let root = temp.path().join("dest");

        // Another process (or an earlier, still running upload) holds the destination.
        let other = Ledger::open(&ledger).unwrap();
        let lock = other.acquire_run_lock("d").unwrap();
        let error = run_agent_once(request(&zoom, &ledger, "d", &root, None))
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("another upload run is active"),
            "{error}"
        );
        assert!(media_files(&root).is_empty());

        // Once it is done the next run proceeds normally.
        drop(lock);
        let report = run_agent_once(request(&zoom, &ledger, "d", &root, None))
            .await
            .unwrap();
        assert_eq!((report.verified, report.manifested), (1, 1));
    }

    #[tokio::test]
    async fn shutdown_pauses_the_upload_and_the_next_run_resumes_it() {
        let temp = tempfile::tempdir().unwrap();
        let zoom = temp.path().join("zoom");
        let folder = zoom.join("2026-12-05 09.30.00 Long recording 111111111");
        std::fs::create_dir_all(&folder).unwrap();
        let data: Vec<u8> = (0..200_000_u32).map(|n| (n % 251) as u8).collect();
        std::fs::write(folder.join("video.mp4"), &data).unwrap();
        let ledger = temp.path().join("ledger.sqlite3");
        let root = temp.path().join("dest");

        // Throttled to ~20 kB/s the 200 kB upload would take ~10 s; stop it after 1 s.
        let mut slow = request(&zoom, &ledger, "d", &root, None);
        slow.limits = Some(QueueLimits {
            bytes_per_second: Some(20_000),
            chunk_bytes: 10_000,
            ..QueueLimits::default()
        });
        let started = std::time::Instant::now();
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(8),
            run_agent_until(slow, tokio::time::sleep(std::time::Duration::from_secs(1))),
        )
        .await
        .expect("a stop request must end the run promptly")
        .unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(6));
        assert_eq!(
            (report.stopped, report.verified, report.manifested),
            (1, 0, 0)
        );
        let jobs = Ledger::open(&ledger).unwrap().jobs("d").unwrap();
        assert_eq!(jobs[0].status, zoom_recording_core::UploadJobStatus::Paused);
        assert!(jobs[0].bytes_uploaded > 0 && jobs[0].bytes_uploaded < 200_000);

        // A normal run picks the paused job up again and finishes it.
        let report = run_agent_once(request(&zoom, &ledger, "d", &root, None))
            .await
            .unwrap();
        assert_eq!(
            (report.verified, report.manifested, report.failed),
            (1, 1, 0)
        );
        let stored: Vec<_> = {
            fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
                for entry in std::fs::read_dir(dir).unwrap().flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        walk(&path, out);
                    } else {
                        out.push(path);
                    }
                }
            }
            let mut files = Vec::new();
            walk(&root, &mut files);
            files
        };
        let media = stored
            .iter()
            .find(|p| p.extension().is_some_and(|e| e == "mp4"))
            .unwrap();
        assert_eq!(std::fs::read(media).unwrap(), data);
        assert!(
            stored
                .iter()
                .all(|p| p.extension().is_none_or(|e| e != "part")),
            "{stored:?}"
        );
    }
}
