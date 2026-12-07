use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sha2::Digest;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::destinations::{DestinationFailure, DestinationProvider};
use crate::integrity::{hash_file, hashes_match};
use crate::ledger::{AttemptRecord, Ledger};
use crate::manifest::{
    merge_manifest, merge_monthly_index, metadata_paths, serialize_document, FileRecord,
    MeetingManifest, MonthlyIndex,
};
use crate::model::UploadJobStatus;
use crate::CoreError;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct QueueLimits {
    pub max_attempts: u32,
    pub base_retry_seconds: u64,
    pub max_retry_seconds: u64,
    pub chunk_bytes: usize,
    pub global_concurrency: usize,
    pub bytes_per_second: Option<u64>,
}

impl Default for QueueLimits {
    fn default() -> Self {
        Self {
            max_attempts: 8,
            base_retry_seconds: 2,
            max_retry_seconds: 300,
            chunk_bytes: 1024 * 1024,
            global_concurrency: 4,
            bytes_per_second: None,
        }
    }
}

impl QueueLimits {
    /// Reject limits that would make the queue spin or send empty parts.
    pub fn validate(&self) -> crate::Result<()> {
        if self.chunk_bytes == 0 {
            return Err(CoreError::InvalidInput("chunk_bytes must be > 0".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct RunReport {
    pub processed: usize,
    pub verified: usize,
    pub manifested: usize,
    pub failed: usize,
    pub stopped: usize,
}

#[derive(Debug)]
struct BandwidthLimiter {
    rate: Option<u64>,
    state: std::sync::Mutex<Option<(Instant, f64)>>,
}

impl BandwidthLimiter {
    fn new(rate: Option<u64>) -> Self {
        Self {
            rate,
            state: std::sync::Mutex::new(None),
        }
    }

    async fn take(&self, bytes: usize) {
        let Some(rate) = self.rate else { return };
        if rate == 0 {
            return;
        }
        let wanted = bytes as f64;
        loop {
            let now = Instant::now();
            let wait = {
                let mut guard = self.state.lock().unwrap();
                let (last_refill, mut tokens) = guard.unwrap_or((now, 0.0));
                let elapsed = now.duration_since(last_refill).as_secs_f64();
                tokens += elapsed * rate as f64;
                let result = if tokens >= wanted {
                    tokens -= wanted;
                    None
                } else {
                    Some((wanted - tokens) / rate as f64)
                };
                *guard = Some((now, tokens));
                result
            };
            match wait {
                None => return,
                Some(seconds) => {
                    tokio::time::sleep(Duration::from_secs_f64(seconds.max(0.01))).await
                }
            }
        }
    }
}

pub struct UploadQueue {
    ledger: Arc<Ledger>,
    provider: Arc<dyn DestinationProvider>,
    destination_id: String,
    limits: QueueLimits,
    paused: Arc<AtomicBool>,
    stopped: Arc<AtomicBool>,
    limiter: Arc<BandwidthLimiter>,
}

impl UploadQueue {
    pub fn new(
        ledger: Arc<Ledger>,
        provider: Arc<dyn DestinationProvider>,
        destination_id: impl Into<String>,
        mut limits: QueueLimits,
        destination_concurrency: usize,
    ) -> Self {
        limits.global_concurrency = limits
            .global_concurrency
            .min(destination_concurrency.max(1));
        let rate = limits.bytes_per_second;
        Self {
            ledger,
            provider,
            destination_id: destination_id.into(),
            limits,
            paused: Arc::new(AtomicBool::new(false)),
            stopped: Arc::new(AtomicBool::new(false)),
            limiter: Arc::new(BandwidthLimiter::new(rate)),
        }
    }

    pub fn pause(&self) {
        self.paused.store(true, Ordering::Relaxed);
    }

    pub fn resume(&self) {
        self.paused.store(false, Ordering::Relaxed);
    }

    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Relaxed);
    }

    pub async fn run_until_idle(&self) -> crate::Result<RunReport> {
        self.limits.validate()?;
        let mut report = RunReport::default();
        loop {
            if self.stopped.load(Ordering::Relaxed) {
                break;
            }
            while self.paused.load(Ordering::Relaxed) && !self.stopped.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let batch = self.ledger.claim_due_jobs(
                &self.destination_id,
                self.limits.global_concurrency.max(1),
                self.limits.max_attempts,
            )?;
            if batch.is_empty() {
                break;
            }
            let futures = batch.iter().map(|item| {
                let item = item.clone();
                self.upload(item)
            });
            for result in futures_util::future::join_all(futures).await {
                report.processed += 1;
                match result {
                    Ok(()) if self.stopped.load(Ordering::Relaxed) => report.stopped += 1,
                    Ok(()) => report.verified += 1,
                    Err(_) => report.failed += 1,
                }
            }
        }
        report.manifested = self.publish_verified().await?;
        Ok(report)
    }

    async fn upload(&self, item: crate::ledger::QueuedAsset) -> crate::Result<()> {
        let job_id = item.job.id.clone();
        let path = item.asset.path.clone();
        let started = chrono::Utc::now();
        let (size, hash) = match hash_file(&path).await {
            Ok(value) => value,
            Err(error) => {
                return self
                    .fail(job_id, &error.to_string(), true, 0, started)
                    .await
            }
        };
        if size == 0 {
            return self.fail(job_id, "file is empty", false, 0, started).await;
        }
        let key = self.media_key(
            &item.asset,
            item.meeting_uuid.as_deref(),
            item.started_at,
            &item.meeting_path,
        );
        let mut offset = self.ledger.job_bytes_uploaded(&job_id)?;
        if offset >= size {
            offset = 0;
        }
        let mut session = match self.provider.begin_upload(&key, size, Some(offset)).await {
            Ok(value) => value,
            Err(error) => {
                let transient = matches!(error, DestinationFailure::Transient(_));
                return self
                    .fail(job_id, &error.to_string(), transient, offset, started)
                    .await;
            }
        };

        let mut file = tokio::fs::File::open(&path).await?;
        file.seek(std::io::SeekFrom::Start(session.next_offset))
            .await?;
        let mut buffer = vec![0_u8; self.limits.chunk_bytes];
        loop {
            if self.stopped.load(Ordering::Relaxed) {
                self.ledger
                    .set_job_status(&job_id, UploadJobStatus::Paused)?;
                return Ok(());
            }
            let read = file.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            self.limiter.take(read).await;
            match self
                .provider
                .put_part(&mut session, bytes::Bytes::copy_from_slice(&buffer[..read]))
                .await
            {
                Ok(_) => {
                    let _ = self.ledger.mark_progress(&job_id, session.next_offset);
                }
                Err(error) => {
                    let transient = matches!(error, DestinationFailure::Transient(_));
                    return self
                        .fail(
                            job_id,
                            &error.to_string(),
                            transient,
                            session.next_offset,
                            started,
                        )
                        .await;
                }
            }
        }

        let completed = match self.provider.complete_upload(session).await {
            Ok(value) => value,
            Err(error) => {
                let transient = matches!(error, DestinationFailure::Transient(_));
                return self
                    .fail(job_id, &error.to_string(), transient, size, started)
                    .await;
            }
        };

        match self.verify(&key, size, &hash).await {
            Ok(()) => {
                self.ledger.mark_verified_with_provider_id(
                    &job_id,
                    &hash,
                    completed.provider_file_id.as_deref(),
                )?;
                self.record(&job_id, "verified", None, None, size, started);
                Ok(())
            }
            Err(error) => {
                self.fail(job_id, &error.to_string(), true, size, started)
                    .await
            }
        }
    }

    async fn verify(&self, key: &str, expected_size: u64, expected: &str) -> crate::Result<()> {
        if !self.provider.object_exists(key).await.unwrap_or(false) {
            return Err(CoreError::Destination(format!(
                "missing remote object: {key}"
            )));
        }
        let mut hasher = sha2::Sha256::new();
        let mut remote_size = 0;
        loop {
            if remote_size >= expected_size {
                break;
            }
            let chunk = self
                .provider
                .read_range(key, remote_size, self.limits.chunk_bytes)
                .await
                .map_err(|error| CoreError::Destination(error.to_string()))?;
            if chunk.is_empty() {
                break;
            }
            hasher.update(&chunk);
            remote_size += chunk.len() as u64;
            if chunk.len() < self.limits.chunk_bytes {
                break;
            }
        }
        let actual = hex::encode(hasher.finalize());
        if remote_size != expected_size {
            return Err(CoreError::Destination(format!(
                "size mismatch: {remote_size}/{expected_size}"
            )));
        }
        if !hashes_match(expected, &actual) {
            return Err(CoreError::HashMismatch {
                path: key.into(),
                expected: expected.into(),
                actual,
            });
        }
        Ok(())
    }

    fn media_key(
        &self,
        asset: &crate::model::RecordingAsset,
        meeting_uuid: Option<&str>,
        started_at: Option<chrono::DateTime<chrono::Utc>>,
        meeting_path: &std::path::Path,
    ) -> String {
        let folder = meeting_path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy();
        let meeting_id = match meeting_uuid {
            Some(id) => id.to_owned(),
            None => format!("local-{}", clean(&folder)),
        };
        let extension = asset
            .path
            .extension()
            .and_then(|value| value.to_str())
            .unwrap_or("bin");
        crate::manifest::media_path(
            &meeting_id,
            &asset.id,
            extension,
            started_at,
            chrono::Utc::now(),
        )
    }

    async fn fail(
        &self,
        job_id: String,
        message: &str,
        retryable: bool,
        bytes: u64,
        started: chrono::DateTime<chrono::Utc>,
    ) -> crate::Result<()> {
        let count = self.ledger.job_attempts(&job_id)?;
        let delay = if retryable && count < self.limits.max_attempts {
            let seconds = self.limits.base_retry_seconds.saturating_pow(count.min(16));
            chrono::Duration::from_std(Duration::from_secs(
                seconds.min(self.limits.max_retry_seconds),
            ))
            .ok()
        } else {
            None
        };
        self.ledger.fail_job(&job_id, message, delay, bytes)?;
        self.record(
            &job_id,
            "failed",
            Some("destination"),
            Some(message),
            bytes,
            started,
        );
        Err(CoreError::Destination(message.to_owned()))
    }

    fn record(
        &self,
        job_id: &str,
        status: &str,
        kind: Option<&str>,
        message: Option<&str>,
        bytes: u64,
        started: chrono::DateTime<chrono::Utc>,
    ) {
        let _ = self.ledger.record_attempt(AttemptRecord {
            id: 0,
            job_id: job_id.into(),
            status: status.into(),
            error_kind: kind.map(str::to_owned),
            message: message.map(str::to_owned),
            bytes_transferred: bytes,
            started_at: started,
            finished_at: Some(chrono::Utc::now()),
        });
    }

    async fn publish_verified(&self) -> crate::Result<usize> {
        let mut count = 0;
        for record in self.ledger.verified_jobs(&self.destination_id, 1000)? {
            let job = record.job;
            let asset = record.asset;
            let folder = record.folder;
            let meeting_started_at = record.started_at;
            let meeting = std::path::Path::new(&folder)
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .to_string();
            let meeting_id = record
                .meeting_uuid
                .unwrap_or_else(|| format!("local-{}", clean(&meeting)));
            let paths = metadata_paths(&meeting_id, record.started_at, chrono::Utc::now());
            let extension = asset
                .path
                .extension()
                .and_then(|value| value.to_str())
                .unwrap_or("bin");
            let relative = crate::manifest::media_path(
                &meeting_id,
                &asset.id,
                extension,
                record.started_at,
                chrono::Utc::now(),
            );
            let record = FileRecord {
                source_file_id: asset.id.clone(),
                file_type: asset.kind.as_str().into(),
                extension: extension.into(),
                relative_path: relative.clone(),
                destination_key: relative,
                provider_file_id: job.provider_file_id.clone(),
                size_bytes: asset.size,
                sha256: job.content_hash.clone().unwrap_or_else(|| "unknown".into()),
                status: "completed".into(),
                exported_at: chrono::Utc::now().to_rfc3339(),
            };
            let manifest = MeetingManifest {
                schema_version: 1,
                meeting_uuid: meeting_id.clone(),
                topic: Some(meeting.clone()),
                start_time: meeting_started_at.map(|value| value.to_rfc3339()),
                end_time: None,
                duration_minutes: None,
                updated_at: chrono::Utc::now().to_rfc3339(),
                files: vec![record.clone()],
            };
            let old_manifest = self
                .read_json::<MeetingManifest>(&paths.manifest_path)
                .await;
            self.write_json(
                &paths.manifest_path,
                &merge_manifest(old_manifest, manifest),
            )
            .await?;
            let old_index = self.read_json::<MonthlyIndex>("index.json").await;
            let indexed = crate::manifest::IndexedMeeting {
                meeting_uuid: meeting_id,
                topic: Some(meeting),
                start_time: meeting_started_at.map(|value| value.to_rfc3339()),
                end_time: None,
                duration_minutes: None,
                manifest_path: paths.manifest_path,
                files: vec![record],
            };
            let month = paths.month;
            let new_index =
                merge_monthly_index(old_index, indexed, month, chrono::Utc::now().to_rfc3339());
            self.write_json("index.json", &new_index).await?;
            self.provider
                .write_small(
                    "README.md",
                    crate::manifest::DESTINATION_README.as_bytes().to_vec(),
                )
                .await
                .map_err(|error| CoreError::Destination(error.to_string()))?;
            self.ledger.mark_manifested(&job.id)?;
            count += 1;
        }
        Ok(count)
    }

    async fn write_json<T: serde::Serialize>(&self, key: &str, value: &T) -> crate::Result<()> {
        self.provider
            .write_small(key, serialize_document(value).into_bytes())
            .await
            .map_err(|error| CoreError::Destination(error.to_string()))?;
        Ok(())
    }

    async fn read_json<T: serde::de::DeserializeOwned>(&self, key: &str) -> Option<T> {
        if !self.provider.object_exists(key).await.ok()? {
            return None;
        }
        let mut bytes = Vec::new();
        let mut offset = 0;
        loop {
            let chunk = self.provider.read_range(key, offset, 65536).await.ok()?;
            if chunk.is_empty() {
                break;
            }
            offset += chunk.len() as u64;
            let chunk_len = chunk.len();
            bytes.extend(chunk);
            if chunk_len < 65536 {
                break;
            }
        }
        serde_json::from_slice(&bytes).ok()
    }
}

fn clean(value: &str) -> String {
    value
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect::<String>()
        .trim_matches('-')
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::destinations::DestinationResult;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn token_bucket_waits_for_accumulated_rate() {
        let limiter = BandwidthLimiter::new(Some(1000));
        limiter.take(1000).await;
        let started = Instant::now();
        limiter.take(600).await;
        assert!(started.elapsed() >= Duration::from_millis(500));
    }

    struct CountingProvider {
        payload: Vec<u8>,
        reads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl DestinationProvider for CountingProvider {
        fn name(&self) -> &'static str {
            "counting"
        }

        async fn test_connection(
            &self,
        ) -> DestinationResult<crate::destinations::TestConnectionReport> {
            unreachable!("not used by verify")
        }

        async fn ensure_root(&self) -> DestinationResult<()> {
            unreachable!("not used by verify")
        }

        async fn object_exists(&self, _key: &str) -> DestinationResult<bool> {
            Ok(true)
        }

        async fn read_range(
            &self,
            _key: &str,
            offset: u64,
            length: usize,
        ) -> DestinationResult<Vec<u8>> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            let start = offset.min(self.payload.len() as u64) as usize;
            let end = (start + length).min(self.payload.len());
            Ok(self.payload[start..end].to_vec())
        }

        async fn write_small_unchecked(
            &self,
            _key: &str,
            _bytes: Vec<u8>,
        ) -> DestinationResult<crate::destinations::PutResult> {
            unreachable!("not used by verify")
        }

        async fn begin_upload(
            &self,
            _key: &str,
            _size: u64,
            _resume_from: Option<u64>,
        ) -> DestinationResult<crate::destinations::UploadSession> {
            unreachable!("not used by verify")
        }

        async fn put_part(
            &self,
            _session: &mut crate::destinations::UploadSession,
            _chunk: bytes::Bytes,
        ) -> DestinationResult<crate::destinations::UploadedPart> {
            unreachable!("not used by verify")
        }

        async fn complete_upload(
            &self,
            _session: crate::destinations::UploadSession,
        ) -> DestinationResult<crate::destinations::PutResult> {
            unreachable!("not used by verify")
        }

        async fn delete(&self, _key: &str) -> DestinationResult<()> {
            unreachable!("not used by verify")
        }
    }

    #[tokio::test]
    async fn verify_stops_at_exact_chunk_boundary() {
        let provider = Arc::new(CountingProvider {
            payload: vec![1, 2, 3, 4, 5, 6, 7, 8],
            reads: AtomicUsize::new(0),
        });
        let ledger = Arc::new(Ledger::in_memory().unwrap());
        let queue = UploadQueue::new(
            ledger,
            provider.clone(),
            "test",
            QueueLimits {
                chunk_bytes: 4,
                ..Default::default()
            },
            1,
        );
        let expected = sha2::Sha256::digest(&provider.payload);
        queue
            .verify("meeting/recording.mp4", 8, &hex::encode(expected))
            .await
            .unwrap();
        assert_eq!(provider.reads.load(Ordering::Relaxed), 2);
    }
}
