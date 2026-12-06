use std::time::{Duration, SystemTime};

use tempfile::TempDir;
use zoom_recording_core::destinations::LocalFolderDestination;
use zoom_recording_core::ledger::{DestinationConfig, Ledger};
use zoom_recording_core::queue::{QueueLimits, UploadQueue};
use zoom_recording_core::DiscoveryConfig;

#[tokio::test]
async fn uploads_verifies_manifest_and_is_idempotent() {
    let fixture = TempDir::new().unwrap();
    let source_root = fixture.path().join("zoom-source");
    let destination_root = fixture.path().join("archive");
    let meeting = source_root.join("2026-12-01 10.30.00 Integration test 1234567890");
    std::fs::create_dir_all(&meeting).unwrap();
    let source = meeting.join("Zoom_0001.mp4");
    let payload: Vec<u8> = (0..24_u32).map(|value| value as u8).collect();
    std::fs::write(&source, &payload).unwrap();
    let older = SystemTime::now() - Duration::from_secs(60);
    std::fs::File::options()
        .write(true)
        .open(&source)
        .unwrap()
        .set_modified(older)
        .unwrap();

    let discovered = zoom_recording_core::discover_recordings(&DiscoveryConfig {
        roots: vec![source_root.clone()],
        stability_seconds: 1,
        ..Default::default()
    })
    .unwrap();
    assert_eq!(discovered.len(), 1);
    assert_eq!(discovered[0].assets.len(), 1);
    assert!(discovered[0].assets[0].ready);

    let ledger = std::sync::Arc::new(Ledger::in_memory().unwrap());
    ledger
        .upsert_destination(&DestinationConfig {
            id: "archive".into(),
            name: "Local archive".into(),
            kind: "local".into(),
            concurrency: 1,
            config: serde_json::json!({ "root": destination_root }),
        })
        .unwrap();
    ledger.record_discovery(&discovered).unwrap();
    assert_eq!(ledger.enqueue_ready("archive").unwrap(), 1);

    let queue = UploadQueue::new(
        ledger.clone(),
        std::sync::Arc::new(LocalFolderDestination::new(&destination_root)),
        "archive",
        QueueLimits {
            chunk_bytes: 8,
            global_concurrency: 2,
            ..Default::default()
        },
        1,
    );
    let report = queue.run_until_idle().await.unwrap();
    assert_eq!(report.verified, 1);
    assert_eq!(report.manifested, 1);
    assert_eq!(report.failed, 0);

    let manifest_dir = destination_root.join("2026/12/01");
    let manifest_path = std::fs::read_dir(&manifest_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        })
        .unwrap();
    let manifest =
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(&manifest_path).unwrap())
            .unwrap();
    let file_record = &manifest["files"][0];
    assert_eq!(file_record["status"], "completed");
    assert_eq!(file_record["sha256"].as_str().unwrap().len(), 64);
    let uploaded = destination_root.join(file_record["destination_key"].as_str().unwrap());
    assert_eq!(std::fs::read(uploaded).unwrap(), payload);
    let index_path = destination_root.join("index.json");
    let index =
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(index_path).unwrap()).unwrap();
    assert_eq!(index["meetings"].as_array().unwrap().len(), 1);
    assert_eq!(
        index["meetings"][0]["files"][0]["sha256"]
            .as_str()
            .unwrap()
            .len(),
        64
    );

    assert_eq!(ledger.enqueue_ready("archive").unwrap(), 0);
    let rerun = queue.run_until_idle().await.unwrap();
    assert_eq!(rerun.processed, 0);
    assert_eq!(rerun.manifested, 0);
}
