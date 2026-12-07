use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

use serde::{Deserialize, Serialize};
use sha2::Digest;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::destinations::{DestinationFailure, DestinationProvider, UploadSession};
use crate::integrity::{hash_file, hashes_match};
use crate::ledger::{AttemptRecord, Ledger, QueuedAsset, VerifiedJob};
use crate::manifest::{
    merge_file, merge_manifest, merge_monthly_index, metadata_paths, serialize_document,
    FileRecord, IndexedMeeting, MeetingManifest, MonthlyIndex,
};
use crate::model::UploadJobStatus;
use crate::CoreError;

/// Verified jobs are published in batches of this many rows.
const PUBLISH_BATCH: usize = 500;

/// Size limit of the single `index.json` document written for a destination.
///
/// The v1 index format lists every meeting and file in one JSON document, so this is a
/// format limit rather than a tuning knob. Other metadata documents keep the destination's
/// own inline limit. See the README for the rough capacity this allows.
pub const INDEX_INLINE_LIMIT: usize = 32 * 1024 * 1024;

/// A destination that keeps reporting an offset at or behind the start of the part just sent
/// is not storing anything. After this many such parts in a row the attempt fails (and is
/// retried with backoff) instead of re-sending the same bytes forever.
const MAX_STALLED_PARTS: u32 = 5;

/// Largest `chunk_bytes` accepted. Each concurrent upload holds one part-sized buffer, so an
/// unbounded value would allocate without limit (and can overflow when rounded to the
/// destination's part alignment).
pub const MAX_CHUNK_BYTES: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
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
    /// Reject limits that would make the queue spin, send empty parts, or allocate absurd
    /// buffers.
    pub fn validate(&self) -> crate::Result<()> {
        if self.chunk_bytes == 0 {
            return Err(CoreError::InvalidInput("chunk_bytes must be > 0".into()));
        }
        if self.chunk_bytes > MAX_CHUNK_BYTES {
            return Err(CoreError::InvalidInput(format!(
                "chunk_bytes must be at most {MAX_CHUNK_BYTES} (256 MiB), got {}",
                self.chunk_bytes
            )));
        }
        Ok(())
    }

    /// `chunk_bytes` rounded up to a multiple of `alignment`, or `None` if that does not
    /// fit in memory sensibly (a nonsensical provider alignment or an overflow).
    fn aligned_part_bytes(&self, alignment: usize) -> Option<usize> {
        let alignment = alignment.max(1);
        if alignment > MAX_CHUNK_BYTES {
            return None;
        }
        self.chunk_bytes.div_ceil(alignment).checked_mul(alignment)
    }
}

/// Outcome counters for one `run_until_idle` call. Counts are per attempt: a job that
/// fails once and then succeeds adds one to `failed` and one to `verified`.
#[derive(Debug, Clone, Serialize, Default)]
pub struct RunReport {
    pub processed: usize,
    pub verified: usize,
    pub manifested: usize,
    pub failed: usize,
    pub stopped: usize,
    /// Jobs still `failed` when the run ended: they ran out of attempts or failed
    /// permanently, and will be tried again by the next run. Zero means nothing is left
    /// that needs attention.
    pub failed_jobs: usize,
}

/// Token bucket. The bucket holds at most one second of traffic, so an idle period never
/// allows a large burst. A request larger than the bucket waits for a full bucket and then
/// leaves it in debt, which delays later requests and keeps the long-run average at `rate`.
#[derive(Debug)]
struct BandwidthLimiter {
    rate: Option<u64>,
    state: std::sync::Mutex<(Instant, f64)>,
}

impl BandwidthLimiter {
    fn new(rate: Option<u64>) -> Self {
        Self {
            rate,
            state: std::sync::Mutex::new((Instant::now(), 0.0)),
        }
    }

    /// Wait until `bytes` may be transferred. Returns `false` if `stopped` was raised first.
    async fn take(&self, bytes: usize, stopped: &AtomicBool) -> bool {
        let Some(rate) = self.rate.filter(|rate| *rate > 0) else {
            return true;
        };
        let rate = rate as f64;
        let capacity = rate;
        let wanted = bytes as f64;
        let needed = wanted.min(capacity);
        loop {
            if stopped.load(Ordering::Relaxed) {
                return false;
            }
            let wait = {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                let now = Instant::now();
                let (last, tokens) = *state;
                let tokens = (tokens + now.duration_since(last).as_secs_f64() * rate).min(capacity);
                if tokens >= needed {
                    *state = (now, tokens - wanted);
                    None
                } else {
                    *state = (now, tokens);
                    Some((needed - tokens) / rate)
                }
            };
            match wait {
                None => return true,
                // Sleep in short slices so a stop request is noticed promptly.
                Some(seconds) => {
                    tokio::time::sleep(Duration::from_secs_f64(seconds.clamp(0.005, 0.1))).await
                }
            }
        }
    }
}

enum UploadOutcome {
    Verified,
    Stopped,
}

#[derive(Debug, PartialEq, Eq)]
enum VerifyOutcome {
    Verified,
    Stopped,
}

#[derive(Debug)]
enum VerifyError {
    Transient(String),
    Permanent(String),
}

impl VerifyError {
    fn retryable(&self) -> bool {
        matches!(self, Self::Transient(_))
    }

    fn message(&self) -> &str {
        match self {
            Self::Transient(message) | Self::Permanent(message) => message,
        }
    }
}

impl From<DestinationFailure> for VerifyError {
    fn from(error: DestinationFailure) -> Self {
        match error {
            DestinationFailure::Transient(message) => Self::Transient(message),
            DestinationFailure::Permanent(message) => Self::Permanent(message),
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

    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Relaxed)
    }

    /// Upload everything queued for this destination, retrying failed jobs when their
    /// backoff elapses, then publish metadata for verified jobs.
    ///
    /// Jobs left `uploading` or `paused` by an interrupted earlier run are recovered once
    /// at the start, and jobs that failed in an earlier run get a fresh attempt budget.
    /// A ledger is assumed to be driven by one queue per destination at a time.
    pub async fn run_until_idle(&self) -> crate::Result<RunReport> {
        self.limits.validate()?;
        // Only one run per destination may touch the jobs: recovering interrupted work below
        // would otherwise steal the uploads of a run that is still going. Held until return.
        let _run_lock = self.ledger.acquire_run_lock(&self.destination_id)?;
        let mut report = RunReport::default();
        self.ledger
            .recover_interrupted(&self.destination_id, chrono::Duration::zero())?;
        // Jobs that failed for good in an earlier run get a fresh budget now, so a network
        // outage or an expired token does not leave them failed forever.
        self.ledger.requeue_failed(&self.destination_id)?;
        loop {
            while self.paused.load(Ordering::Relaxed) && !self.is_stopped() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            if self.is_stopped() {
                break;
            }
            let batch = self.ledger.claim_due_jobs(
                &self.destination_id,
                self.limits.global_concurrency.max(1),
                self.limits.max_attempts,
            )?;
            if batch.is_empty() {
                // Nothing is ready. If failed jobs are waiting out their backoff, wait for
                // the earliest one instead of ending the run with work still pending.
                let Some(at) = self
                    .ledger
                    .next_retry_at(&self.destination_id, self.limits.max_attempts)?
                else {
                    break;
                };
                if !self.wait_until(at).await {
                    break;
                }
                continue;
            }
            let results =
                futures_util::future::join_all(batch.into_iter().map(|item| self.upload(item)))
                    .await;
            for result in results {
                report.processed += 1;
                match result {
                    Ok(UploadOutcome::Verified) => report.verified += 1,
                    Ok(UploadOutcome::Stopped) => report.stopped += 1,
                    Err(_) => report.failed += 1,
                }
            }
        }
        report.manifested = self.publish_verified().await?;
        report.failed_jobs = self
            .ledger
            .count_jobs(&self.destination_id, UploadJobStatus::Failed)?;
        Ok(report)
    }

    /// Sleep until `at`, waking early if the queue is stopped. Returns `false` when stopped.
    async fn wait_until(&self, at: chrono::DateTime<chrono::Utc>) -> bool {
        loop {
            if self.is_stopped() {
                return false;
            }
            let remaining = at - chrono::Utc::now();
            if remaining <= chrono::Duration::zero() {
                return true;
            }
            let slice = remaining
                .to_std()
                .unwrap_or_default()
                .min(Duration::from_millis(100));
            tokio::time::sleep(slice).await;
        }
    }

    async fn upload(&self, item: QueuedAsset) -> crate::Result<UploadOutcome> {
        let job_id = item.job.id.clone();
        let path = item.asset.path.clone();
        let started = chrono::Utc::now();
        let (size, hash) = match hash_file(&path).await {
            Ok(value) => value,
            Err(error) => {
                let retryable = !matches!(&error, CoreError::Io(io) if io.kind() == std::io::ErrorKind::NotFound);
                return self
                    .fail(
                        job_id,
                        &format!("read source file: {error}"),
                        retryable,
                        0,
                        started,
                    )
                    .await;
            }
        };
        if size == 0 {
            return self.fail(job_id, "file is empty", false, 0, started).await;
        }
        let key = match item.job.destination_key.clone() {
            Some(key) => key,
            None => {
                let key = self.media_key(&item);
                self.ledger.set_destination_key(&job_id, &key)?;
                key
            }
        };

        let previous = self.ledger.job_bytes_uploaded(&job_id)?;
        if previous >= size {
            // An earlier attempt finished the transfer but did not finish verifying it
            // (for example it was stopped). Verify what is already stored before paying for
            // another upload.
            match self.verify(&key, size, &hash).await {
                Ok(VerifyOutcome::Verified) => {
                    return self.finish_verified(&job_id, &hash, None, size, started)
                }
                Ok(VerifyOutcome::Stopped) => return self.pause_job(&job_id, size),
                Err(_) => {}
            }
        }
        let offset = if previous >= size { 0 } else { previous };

        let mut session = match self.provider.begin_upload(&key, size, Some(offset)).await {
            Ok(value) => value,
            Err(error) => return self.fail_destination(job_id, error, offset, started).await,
        };
        let Some(part_bytes) = self
            .limits
            .aligned_part_bytes(self.provider.part_alignment())
        else {
            self.abort(session).await;
            return self
                .fail(
                    job_id,
                    &format!(
                        "chunk_bytes {} cannot be aligned to the destination's part size {}",
                        self.limits.chunk_bytes,
                        self.provider.part_alignment()
                    ),
                    false,
                    0,
                    started,
                )
                .await;
        };

        let mut position = session.next_offset;
        if position > size {
            self.abort(session).await;
            return self
                .fail(
                    job_id,
                    "stored partial upload is larger than the source file",
                    true,
                    0,
                    started,
                )
                .await;
        }
        let mut file = match tokio::fs::File::open(&path).await {
            Ok(file) => file,
            Err(error) => {
                return self
                    .fail_source(job_id, "open", error, session, position, started)
                    .await
            }
        };
        if let Err(error) = file.seek(std::io::SeekFrom::Start(position)).await {
            return self
                .fail_source(job_id, "seek", error, session, position, started)
                .await;
        }
        let mut buffer = vec![0_u8; part_bytes];
        let mut stalled_parts = 0_u32;
        while position < size {
            if self.is_stopped() {
                self.abort(session).await;
                return self.pause_job(&job_id, position);
            }
            let want = (size - position).min(part_bytes as u64) as usize;
            // Fill the whole part: a short read in the middle of the file would otherwise
            // produce an undersized, misaligned part.
            let mut filled = 0;
            while filled < want {
                match file.read(&mut buffer[filled..want]).await {
                    Ok(0) => break,
                    Ok(count) => filled += count,
                    Err(error) => {
                        return self
                            .fail_source(job_id, "read", error, session, position, started)
                            .await
                    }
                }
            }
            if filled == 0 {
                self.abort(session).await;
                return self
                    .fail(
                        job_id,
                        "source file is shorter than when it was hashed",
                        true,
                        0,
                        started,
                    )
                    .await;
            }
            if !self.limiter.take(filled, &self.stopped).await {
                self.abort(session).await;
                return self.pause_job(&job_id, position);
            }
            match self
                .provider
                .put_part(
                    &mut session,
                    bytes::Bytes::copy_from_slice(&buffer[..filled]),
                )
                .await
            {
                Ok(_) => {
                    if session.next_offset <= position {
                        stalled_parts += 1;
                        if stalled_parts >= MAX_STALLED_PARTS {
                            let stuck_at = session.next_offset;
                            self.abort(session).await;
                            return self
                                .fail(
                                    job_id,
                                    &format!(
                                        "destination stored nothing from {stuck_at} bytes on \
                                         after {stalled_parts} consecutive parts"
                                    ),
                                    true,
                                    stuck_at,
                                    started,
                                )
                                .await;
                        }
                    } else {
                        stalled_parts = 0;
                    }
                    let expected = position + filled as u64;
                    if session.next_offset != expected {
                        // The destination reports a different committed offset (for example
                        // after a resumable upload rewound): continue from where it says.
                        if session.next_offset > size {
                            self.abort(session).await;
                            return self
                                .fail(
                                    job_id,
                                    "destination reported an offset past the end of the file",
                                    true,
                                    0,
                                    started,
                                )
                                .await;
                        }
                        let target = session.next_offset;
                        if let Err(error) = file.seek(std::io::SeekFrom::Start(target)).await {
                            return self
                                .fail_source(job_id, "seek", error, session, target, started)
                                .await;
                        }
                    }
                    position = session.next_offset;
                    let _ = self.ledger.mark_progress(&job_id, position);
                }
                Err(error) => {
                    let at = session.next_offset;
                    self.abort(session).await;
                    return self.fail_destination(job_id, error, at, started).await;
                }
            }
        }

        let completed = match self.provider.complete_upload(session).await {
            Ok(value) => value,
            Err(error) => return self.fail_destination(job_id, error, size, started).await,
        };
        match self.verify(&key, size, &hash).await {
            Ok(VerifyOutcome::Verified) => self.finish_verified(
                &job_id,
                &hash,
                completed.provider_file_id.as_deref(),
                size,
                started,
            ),
            Ok(VerifyOutcome::Stopped) => self.pause_job(&job_id, size),
            Err(error) => {
                self.fail(job_id, error.message(), error.retryable(), size, started)
                    .await
            }
        }
    }

    fn finish_verified(
        &self,
        job_id: &str,
        hash: &str,
        provider_file_id: Option<&str>,
        size: u64,
        started: chrono::DateTime<chrono::Utc>,
    ) -> crate::Result<UploadOutcome> {
        self.ledger
            .mark_verified_with_provider_id(job_id, hash, provider_file_id)?;
        self.record(job_id, "verified", None, None, size, started);
        Ok(UploadOutcome::Verified)
    }

    fn pause_job(&self, job_id: &str, position: u64) -> crate::Result<UploadOutcome> {
        self.ledger.mark_progress(job_id, position)?;
        self.ledger
            .set_job_status(job_id, UploadJobStatus::Paused)?;
        Ok(UploadOutcome::Stopped)
    }

    async fn abort(&self, session: UploadSession) {
        // Best effort: the upload is already being abandoned, so a failure here must not
        // mask the original error.
        let _ = self.provider.abort_upload(session).await;
    }

    async fn fail_destination<T>(
        &self,
        job_id: String,
        error: DestinationFailure,
        bytes: u64,
        started: chrono::DateTime<chrono::Utc>,
    ) -> crate::Result<T> {
        let retryable = matches!(error, DestinationFailure::Transient(_));
        self.fail(job_id, &error.to_string(), retryable, bytes, started)
            .await
    }

    async fn fail_source<T>(
        &self,
        job_id: String,
        action: &str,
        error: std::io::Error,
        session: UploadSession,
        bytes: u64,
        started: chrono::DateTime<chrono::Utc>,
    ) -> crate::Result<T> {
        self.abort(session).await;
        let retryable = error.kind() != std::io::ErrorKind::NotFound;
        self.fail(
            job_id,
            &format!("{action} source file: {error}"),
            retryable,
            bytes,
            started,
        )
        .await
    }

    /// Read the object back and compare it with the local size and SHA-256.
    ///
    /// Reads continue until the destination returns nothing, so short reads cannot end
    /// verification early, and any bytes beyond `expected_size` are a mismatch.
    async fn verify(
        &self,
        key: &str,
        expected_size: u64,
        expected: &str,
    ) -> Result<VerifyOutcome, VerifyError> {
        if !self.provider.object_exists(key).await? {
            return Err(VerifyError::Transient(format!(
                "missing remote object: {key}"
            )));
        }
        let known_size = self.provider.remote_size(key).await?;
        if let Some(size) = known_size {
            if size != expected_size {
                return Err(VerifyError::Transient(format!(
                    "size mismatch: remote {size} bytes, expected {expected_size}"
                )));
            }
        }
        let chunk_bytes = self
            .limits
            .chunk_bytes
            .max(self.provider.preferred_read_bytes()) as u64;
        // With an unknown remote size, ask for one byte past the end to detect trailing data.
        let probe = if known_size.is_some() { 0 } else { 1 };
        let mut hasher = sha2::Sha256::new();
        let mut position = 0_u64;
        loop {
            if self.is_stopped() {
                return Ok(VerifyOutcome::Stopped);
            }
            let want = (expected_size.saturating_sub(position) + probe).min(chunk_bytes) as usize;
            if want == 0 {
                break;
            }
            let data = self.provider.read_range(key, position, want).await?;
            if data.is_empty() {
                break;
            }
            if !self.limiter.take(data.len(), &self.stopped).await {
                return Ok(VerifyOutcome::Stopped);
            }
            position += data.len() as u64;
            if position > expected_size {
                return Err(VerifyError::Transient(format!(
                    "size mismatch: remote object is larger than the expected {expected_size} bytes"
                )));
            }
            hasher.update(&data);
        }
        if position != expected_size {
            return Err(VerifyError::Transient(format!(
                "size mismatch: read {position} of {expected_size} bytes"
            )));
        }
        let actual = hex::encode(hasher.finalize());
        if !hashes_match(expected, &actual) {
            return Err(VerifyError::Transient(
                CoreError::HashMismatch {
                    path: key.into(),
                    expected: expected.into(),
                    actual,
                }
                .to_string(),
            ));
        }
        Ok(VerifyOutcome::Verified)
    }

    fn media_key(&self, item: &QueuedAsset) -> String {
        let meeting_id = meeting_identifier(item.meeting_uuid.as_deref(), &item.meeting_path);
        let extension = item
            .asset
            .path
            .extension()
            .and_then(|value| value.to_str())
            .unwrap_or("bin");
        crate::manifest::media_path(
            &meeting_id,
            &item.asset.id,
            extension,
            item.started_at,
            item.job.created_at,
        )
    }

    async fn fail<T>(
        &self,
        job_id: String,
        message: &str,
        retryable: bool,
        bytes: u64,
        started: chrono::DateTime<chrono::Utc>,
    ) -> crate::Result<T> {
        let count = self.ledger.job_attempts(&job_id)?;
        let delay = if retryable && count + 1 < self.limits.max_attempts {
            Some(self.backoff(count))
        } else {
            None
        };
        self.ledger.fail_job(&job_id, message, delay, bytes)?;
        self.record(
            &job_id,
            "failed",
            Some(if retryable { "transient" } else { "permanent" }),
            Some(message),
            bytes,
            started,
        );
        Err(CoreError::Destination(message.to_owned()))
    }

    /// Exponential backoff with up to 25% random jitter, capped at `max_retry_seconds`.
    fn backoff(&self, attempts_so_far: u32) -> chrono::Duration {
        let seconds = self
            .limits
            .base_retry_seconds
            .saturating_pow(attempts_so_far.min(16))
            .min(self.limits.max_retry_seconds);
        let jitter = (uuid::Uuid::new_v4().as_u128() % 1000) as f64 / 1000.0 * 0.25;
        chrono::Duration::milliseconds(((seconds as f64) * (1.0 + jitter) * 1000.0) as i64)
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

    /// Write manifests, the root index, and the README for every verified job.
    ///
    /// Jobs become `manifested` only after the index is written, so any failure leaves them
    /// `verified` and the next run repeats the (idempotent) metadata writes without
    /// uploading anything again. A missing `index.json` is rebuilt from every job the ledger
    /// already published, so removing the index never drops older meetings.
    async fn publish_verified(&self) -> crate::Result<usize> {
        let mut index = self.read_index().await?;
        let rebuilt = if index.is_none() {
            index = self.rebuild_index().await?;
            index.is_some()
        } else {
            false
        };
        let mut published = 0;
        loop {
            let batch = self
                .ledger
                .verified_jobs(&self.destination_id, PUBLISH_BATCH)?;
            if batch.is_empty() {
                break;
            }
            published += self.publish_batch(batch, &mut index).await?;
        }
        if rebuilt && published == 0 {
            if let Some(document) = index.as_ref() {
                self.write_json("index.json", document, INDEX_INLINE_LIMIT)
                    .await?;
            }
        }
        if published > 0 || rebuilt {
            self.provider
                .write_small(
                    "README.md",
                    crate::manifest::DESTINATION_README.as_bytes().to_vec(),
                )
                .await
                .map_err(|error| CoreError::Destination(error.to_string()))?;
        }
        Ok(published)
    }

    /// Rebuild the root index from every job whose metadata was already written or is ready
    /// to be written. Only called when `index.json` is confirmed missing; a corrupt or
    /// unreadable index is an error and is never replaced.
    async fn rebuild_index(&self) -> crate::Result<Option<MonthlyIndex>> {
        let jobs = self.ledger.publishable_jobs(&self.destination_id)?;
        let now = chrono::Utc::now();
        let mut index: Option<MonthlyIndex> = None;
        for group in publish_groups(&jobs, now).into_values() {
            let indexed = IndexedMeeting {
                meeting_uuid: group.manifest.meeting_uuid.clone(),
                topic: group.manifest.topic.clone(),
                start_time: group.manifest.start_time.clone(),
                end_time: None,
                duration_minutes: None,
                manifest_path: group.manifest_path,
                files: group.manifest.files.clone(),
            };
            let current = index.take();
            index = Some(merge_monthly_index(
                current,
                indexed,
                group.month,
                now.to_rfc3339(),
            ));
        }
        Ok(index)
    }

    async fn publish_batch(
        &self,
        batch: Vec<VerifiedJob>,
        index: &mut Option<MonthlyIndex>,
    ) -> crate::Result<usize> {
        let now = chrono::Utc::now();
        let job_ids: Vec<String> = batch.iter().map(|record| record.job.id.clone()).collect();
        for group in publish_groups(&batch, now).into_values() {
            let old = self
                .read_json::<MeetingManifest>(&group.manifest_path)
                .await?;
            let merged = merge_manifest(old, group.manifest);
            self.write_json(
                &group.manifest_path,
                &merged,
                self.provider.max_inline_bytes(),
            )
            .await?;
            let indexed = IndexedMeeting {
                meeting_uuid: merged.meeting_uuid.clone(),
                topic: merged.topic.clone(),
                start_time: merged.start_time.clone(),
                end_time: None,
                duration_minutes: None,
                manifest_path: group.manifest_path,
                files: merged.files.clone(),
            };
            let current = index.take();
            *index = Some(merge_monthly_index(
                current,
                indexed,
                group.month,
                now.to_rfc3339(),
            ));
        }
        if let Some(document) = index.as_ref() {
            self.write_json("index.json", document, INDEX_INLINE_LIMIT)
                .await?;
        }
        for job_id in &job_ids {
            self.ledger.mark_manifested(job_id)?;
        }
        Ok(job_ids.len())
    }

    /// Write a metadata document, refusing anything larger than `limit` before touching the
    /// destination, so an unreadable or oversized document is never replaced by a partial
    /// one.
    async fn write_json<T: serde::Serialize>(
        &self,
        key: &str,
        value: &T,
        limit: usize,
    ) -> crate::Result<()> {
        let bytes = serialize_document(value).into_bytes();
        if bytes.len() > limit {
            let detail = format!(
                "{key} is {} bytes, over the {limit}-byte limit",
                bytes.len()
            );
            let detail = if key == "index.json" {
                format!(
                    "{detail}. The v1 index format keeps every meeting in one JSON document of \
                     at most {INDEX_INLINE_LIMIT} bytes (32 MiB); nothing was written and the \
                     existing index.json is unchanged"
                )
            } else {
                detail
            };
            return Err(CoreError::InvalidInput(detail));
        }
        self.provider
            .write_small_unchecked(key, bytes)
            .await
            .map_err(|error| CoreError::Destination(error.to_string()))?;
        Ok(())
    }

    /// Read `index.json` with the v1 format's own limit. Errors name the file and explain
    /// the limit; a corrupt or oversized index is never treated as an empty one, and the
    /// publish step leaves it untouched.
    async fn read_index(&self) -> crate::Result<Option<MonthlyIndex>> {
        self.read_json_limited::<MonthlyIndex>("index.json", INDEX_INLINE_LIMIT)
            .await
            .map_err(|error| match error {
                CoreError::InvalidInput(detail) => CoreError::InvalidInput(format!(
                    "index.json: {detail}. The v1 index format keeps every meeting in one \
                     JSON document of at most {INDEX_INLINE_LIMIT} bytes (32 MiB), roughly \
                     60,000 files or 15,000 four-file meetings. Fix index.json, or remove it \
                     so the next run rebuilds it from every published meeting in the ledger; \
                     nothing else was changed"
                )),
                other => other,
            })
    }

    /// Read a JSON document. `Ok(None)` means the object is confirmed missing; any read
    /// failure, oversized body, or corrupt content is an error so that a caller never
    /// treats "could not read it" as "it is empty" and overwrites good metadata.
    async fn read_json<T: serde::de::DeserializeOwned>(
        &self,
        key: &str,
    ) -> crate::Result<Option<T>> {
        self.read_json_limited(key, self.provider.max_inline_bytes())
            .await
    }

    /// Like [`UploadQueue::read_json`] with an explicit size limit.
    async fn read_json_limited<T: serde::de::DeserializeOwned>(
        &self,
        key: &str,
        limit: usize,
    ) -> crate::Result<Option<T>> {
        let exists = self
            .provider
            .object_exists(key)
            .await
            .map_err(|error| CoreError::Destination(error.to_string()))?;
        if !exists {
            return Ok(None);
        }
        let mut bytes = Vec::new();
        loop {
            let want = 65536.min(limit + 1 - bytes.len());
            let chunk = self
                .provider
                .read_range(key, bytes.len() as u64, want)
                .await
                .map_err(|error| CoreError::Destination(error.to_string()))?;
            if chunk.is_empty() {
                break;
            }
            bytes.extend_from_slice(&chunk);
            if bytes.len() > limit {
                return Err(CoreError::InvalidInput(format!(
                    "remote document {key} is larger than the {limit}-byte metadata limit"
                )));
            }
        }
        serde_json::from_slice(&bytes).map(Some).map_err(|error| {
            CoreError::InvalidInput(format!(
                "remote document {key} is not valid JSON ({error}); repair or remove it before publishing"
            ))
        })
    }
}

struct PublishGroup {
    manifest: MeetingManifest,
    month: String,
    manifest_path: String,
}

/// Group jobs into one manifest per meeting, using the destination key and topic persisted
/// with each job. Shared by normal publishing and by rebuilding a deleted root index.
fn publish_groups(
    records: &[VerifiedJob],
    now: chrono::DateTime<chrono::Utc>,
) -> BTreeMap<String, PublishGroup> {
    let mut groups: BTreeMap<String, PublishGroup> = BTreeMap::new();
    for record in records {
        let meeting_id = meeting_identifier(record.meeting_uuid.as_deref(), &record.folder);
        let extension = record
            .asset
            .path
            .extension()
            .and_then(|value| value.to_str())
            .unwrap_or("bin");
        let key = record.job.destination_key.clone().unwrap_or_else(|| {
            crate::manifest::media_path(
                &meeting_id,
                &record.asset.id,
                extension,
                record.started_at,
                record.job.created_at,
            )
        });
        let paths = metadata_paths(&meeting_id, record.started_at, record.job.created_at);
        let file = FileRecord {
            source_file_id: record.asset.id.clone(),
            file_type: record.asset.kind.as_str().into(),
            extension: extension.into(),
            relative_path: key.clone(),
            destination_key: key,
            provider_file_id: record.job.provider_file_id.clone(),
            size_bytes: record.asset.size,
            sha256: record
                .job
                .content_hash
                .clone()
                .unwrap_or_else(|| "unknown".into()),
            status: "completed".into(),
            exported_at: now.to_rfc3339(),
        };
        let group = groups
            .entry(paths.manifest_path.clone())
            .or_insert_with(|| PublishGroup {
                manifest: MeetingManifest {
                    schema_version: 1,
                    meeting_uuid: meeting_id.clone(),
                    topic: Some(record.topic.clone()),
                    start_time: record.started_at.map(|value| value.to_rfc3339()),
                    end_time: None,
                    duration_minutes: None,
                    updated_at: now.to_rfc3339(),
                    files: Vec::new(),
                },
                month: paths.month.clone(),
                manifest_path: paths.manifest_path.clone(),
            });
        match group
            .manifest
            .files
            .iter()
            .position(|current| current.source_file_id == file.source_file_id)
        {
            Some(position) => {
                let current = group.manifest.files.remove(position);
                group
                    .manifest
                    .files
                    .insert(position, merge_file(Some(current), file));
            }
            None => group.manifest.files.push(file),
        }
    }
    for group in groups.values_mut() {
        group
            .manifest
            .files
            .sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    }
    groups
}

fn meeting_identifier(meeting_uuid: Option<&str>, folder: &std::path::Path) -> String {
    match meeting_uuid {
        Some(id) => id.to_owned(),
        None => format!(
            "local-{}",
            clean(&folder.file_name().unwrap_or_default().to_string_lossy())
        ),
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
    use crate::manifest::{IndexedMeeting, MonthlyIndex};
    use crate::model::RecordingAsset;
    use crate::testing::MemoryProvider;

    struct Fixture {
        harness: crate::testing::Harness,
        ledger: Arc<Ledger>,
        provider: Arc<MemoryProvider>,
    }

    impl Fixture {
        fn new() -> Self {
            let harness = crate::testing::Harness::new();
            Self {
                ledger: harness.ledger.clone(),
                harness,
                provider: Arc::new(MemoryProvider::new()),
            }
        }

        fn on_disk() -> Self {
            let harness = crate::testing::Harness::on_disk();
            Self {
                ledger: harness.ledger.clone(),
                harness,
                provider: Arc::new(MemoryProvider::new()),
            }
        }

        fn add_meeting(
            &self,
            folder: &str,
            zoom_id: Option<&str>,
            topic: &str,
            files: &[(&str, &[u8])],
        ) -> Vec<RecordingAsset> {
            self.harness.add_meeting(folder, zoom_id, topic, files)
        }

        fn queue(&self, limits: QueueLimits) -> UploadQueue {
            self.harness.queue(self.provider.clone(), limits)
        }

        fn jobs(&self) -> Vec<crate::model::UploadJob> {
            self.harness.jobs()
        }

        fn ledger_path(&self) -> std::path::PathBuf {
            self.harness.dir.path().join("state").join("ledger.sqlite3")
        }
    }

    /// Retries happen immediately so tests never sleep through a backoff.
    fn fast() -> QueueLimits {
        QueueLimits {
            max_attempts: 5,
            base_retry_seconds: 0,
            max_retry_seconds: 0,
            chunk_bytes: 16,
            ..Default::default()
        }
    }

    fn sha(bytes: &[u8]) -> String {
        hex::encode(sha2::Sha256::digest(bytes))
    }

    // ---- bandwidth limiter ------------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn token_bucket_waits_for_accumulated_rate() {
        let stopped = AtomicBool::new(false);
        let limiter = BandwidthLimiter::new(Some(1000));
        assert!(limiter.take(1000, &stopped).await);
        let started = Instant::now();
        assert!(limiter.take(600, &stopped).await);
        assert!(started.elapsed() >= Duration::from_millis(500));
    }

    #[tokio::test(start_paused = true)]
    async fn token_bucket_caps_burst_after_idle() {
        let stopped = AtomicBool::new(false);
        let limiter = BandwidthLimiter::new(Some(1000));
        tokio::time::sleep(Duration::from_secs(60)).await;
        // A minute of idle time buys one second of burst, not sixty.
        let started = Instant::now();
        assert!(limiter.take(1000, &stopped).await);
        assert!(started.elapsed() < Duration::from_millis(100));
        assert!(limiter.take(1000, &stopped).await);
        assert!(started.elapsed() >= Duration::from_millis(900));
    }

    #[tokio::test(start_paused = true)]
    async fn token_bucket_handles_chunks_larger_than_the_rate() {
        let stopped = AtomicBool::new(false);
        let limiter = BandwidthLimiter::new(Some(100));
        let started = Instant::now();
        // 1000 bytes at 100 B/s must finish (not wait forever for 1000 tokens), then the
        // debt delays the next request so the long-run rate stays at 100 B/s.
        assert!(limiter.take(1000, &stopped).await);
        assert!(started.elapsed() <= Duration::from_secs(2));
        assert!(limiter.take(100, &stopped).await);
        assert!(started.elapsed() >= Duration::from_secs(10));
    }

    #[tokio::test]
    async fn token_bucket_stops_waiting_when_stopped() {
        let stopped = AtomicBool::new(true);
        let limiter = BandwidthLimiter::new(Some(1));
        assert!(!limiter.take(1_000_000, &stopped).await);
        let unlimited = BandwidthLimiter::new(None);
        assert!(unlimited.take(1_000_000, &stopped).await);
    }

    // ---- verify -----------------------------------------------------------------------

    #[tokio::test]
    async fn verify_stops_at_exact_chunk_boundary() {
        let fixture = Fixture::new();
        let payload = [1_u8, 2, 3, 4, 5, 6, 7, 8];
        fixture.provider.put_object("k", &payload);
        let queue = fixture.queue(QueueLimits {
            chunk_bytes: 4,
            ..Default::default()
        });
        fixture.provider.read_bytes.store(4, Ordering::Relaxed);

        // Size known: exactly two reads, never a read starting at the end of the object.
        fixture.provider.report_size.store(true, Ordering::Relaxed);
        assert_eq!(
            queue.verify("k", 8, &sha(&payload)).await.unwrap(),
            VerifyOutcome::Verified
        );
        assert_eq!(fixture.provider.read_calls.load(Ordering::Relaxed), 2);

        // Size unknown: the extra read past the end must come back empty and is fine.
        fixture.provider.read_calls.store(0, Ordering::Relaxed);
        fixture.provider.report_size.store(false, Ordering::Relaxed);
        assert_eq!(
            queue.verify("k", 8, &sha(&payload)).await.unwrap(),
            VerifyOutcome::Verified
        );
        assert_eq!(fixture.provider.read_calls.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn verify_keeps_reading_through_short_reads() {
        let fixture = Fixture::new();
        let payload: Vec<u8> = (0..=99).collect();
        fixture.provider.put_object("k", &payload);
        // The destination never returns more than 7 bytes per call, far below chunk size.
        fixture.provider.max_read.store(7, Ordering::Relaxed);
        let queue = fixture.queue(QueueLimits {
            chunk_bytes: 32,
            ..Default::default()
        });
        assert_eq!(
            queue.verify("k", 100, &sha(&payload)).await.unwrap(),
            VerifyOutcome::Verified
        );
    }

    #[tokio::test]
    async fn verify_catches_trailing_remote_bytes_and_corruption() {
        let fixture = Fixture::new();
        let payload = b"0123456789".to_vec();
        let queue = fixture.queue(QueueLimits {
            chunk_bytes: 4,
            ..Default::default()
        });
        let mut longer = payload.clone();
        longer.extend_from_slice(b"EXTRA");
        fixture.provider.put_object("longer", &longer);
        for report_size in [true, false] {
            fixture
                .provider
                .report_size
                .store(report_size, Ordering::Relaxed);
            let error = queue
                .verify("longer", 10, &sha(&payload))
                .await
                .unwrap_err();
            assert!(error.message().contains("size mismatch"), "{error:?}");
        }
        // Shorter than expected.
        fixture.provider.put_object("shorter", b"0123");
        let error = queue
            .verify("shorter", 10, &sha(&payload))
            .await
            .unwrap_err();
        assert!(error.message().contains("size mismatch"), "{error:?}");
        // Same size, different content.
        fixture.provider.put_object("flipped", b"012345678X");
        let error = queue
            .verify("flipped", 10, &sha(&payload))
            .await
            .unwrap_err();
        assert!(
            error.message().contains("integrity check failed"),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn verify_reports_missing_and_unreadable_objects_as_retryable() {
        let fixture = Fixture::new();
        let queue = fixture.queue(fast());
        let error = queue.verify("absent", 1, "00").await.unwrap_err();
        assert!(error.retryable() && error.message().contains("missing remote object"));
        fixture.provider.fail_exists.store(true, Ordering::Relaxed);
        assert!(queue
            .verify("absent", 1, "00")
            .await
            .unwrap_err()
            .retryable());
    }

    #[tokio::test]
    async fn verify_honors_stop() {
        let fixture = Fixture::new();
        fixture.provider.put_object("k", b"abcdefgh");
        let queue = fixture.queue(fast());
        queue.stop();
        assert_eq!(
            queue.verify("k", 8, &sha(b"abcdefgh")).await.unwrap(),
            VerifyOutcome::Stopped
        );
        assert_eq!(fixture.provider.read_calls.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn verify_honors_the_bandwidth_limit() {
        let fixture = Fixture::new();
        let payload = vec![7_u8; 200];
        fixture.provider.put_object("k", &payload);
        fixture.provider.read_bytes.store(100, Ordering::Relaxed);
        fixture.provider.report_size.store(true, Ordering::Relaxed);
        let queue = fixture.queue(QueueLimits {
            chunk_bytes: 100,
            bytes_per_second: Some(100),
            ..Default::default()
        });
        let started = Instant::now();
        queue.verify("k", 200, &sha(&payload)).await.unwrap();
        // 200 bytes at 100 B/s: reading back is throttled like uploading is.
        assert!(
            started.elapsed() >= Duration::from_millis(1900),
            "{:?}",
            started.elapsed()
        );
    }

    // ---- uploads, I/O errors, abort, retries -------------------------------------------

    #[tokio::test]
    async fn upload_verifies_and_publishes_metadata_with_the_real_topic() {
        let fixture = Fixture::new();
        let data = vec![9_u8; 100];
        let assets = fixture.add_meeting(
            "2026-12-05 10.00.00 Weekly sync 123456789",
            Some("123456789"),
            "Weekly sync",
            &[("video.mp4", &data), ("audio.m4a", b"audio-bytes")],
        );
        fixture.add_meeting(
            "2026-12-06 09.00.00 Other",
            Some("987654321"),
            "Other meeting",
            &[("video.mp4", b"other-bytes")],
        );
        let report = fixture.queue(fast()).run_until_idle().await.unwrap();
        assert_eq!(
            (report.verified, report.manifested, report.failed),
            (3, 3, 0)
        );

        let jobs = fixture.jobs();
        assert!(jobs
            .iter()
            .all(|job| job.status == crate::model::UploadJobStatus::Manifested));
        let video = jobs
            .iter()
            .find(|job| job.asset_id == assets[0].id)
            .unwrap();
        let key = video.destination_key.clone().unwrap();
        assert!(key.starts_with("2026/12/05/123456789-"), "{key}");
        assert_eq!(fixture.provider.object(&key).unwrap(), data);

        let manifest: crate::manifest::MeetingManifest = serde_json::from_slice(
            &fixture
                .provider
                .object("2026/12/05/123456789.json")
                .unwrap(),
        )
        .unwrap();
        assert_eq!(manifest.topic.as_deref(), Some("Weekly sync"));
        assert_eq!(manifest.files.len(), 2);
        for file in &manifest.files {
            // The manifest points at the key the bytes were actually written to.
            assert_eq!(file.relative_path, file.destination_key);
            assert!(fixture.provider.object(&file.destination_key).is_some());
        }
        let index: MonthlyIndex =
            serde_json::from_slice(&fixture.provider.object("index.json").unwrap()).unwrap();
        assert_eq!(index.meetings.len(), 2);
        assert!(index
            .meetings
            .iter()
            .any(|m| m.topic.as_deref() == Some("Other meeting")));
        // README.md is written once per run, however many meetings were published.
        let writes = fixture.provider.writes.lock().unwrap();
        assert_eq!(writes.iter().filter(|key| *key == "README.md").count(), 1);
        assert_eq!(writes.iter().filter(|key| *key == "index.json").count(), 1);
    }

    #[tokio::test]
    async fn media_key_is_persisted_and_survives_a_changed_start_time() {
        let fixture = Fixture::new();
        fixture.add_meeting("m", None, "No id", &[("a.mp4", b"abcdefghij")]);
        fixture.queue(fast()).run_until_idle().await.unwrap();
        let job = fixture.jobs().remove(0);
        let key = job
            .destination_key
            .clone()
            .expect("destination key is stored");
        assert_eq!(
            fixture.provider.object(&key).as_deref(),
            Some(&b"abcdefghij"[..])
        );
        let manifest_path = fixture
            .provider
            .writes
            .lock()
            .unwrap()
            .iter()
            .find(|key| key.ends_with(".json") && key.as_str() != "index.json")
            .cloned()
            .unwrap();
        let manifest: crate::manifest::MeetingManifest =
            serde_json::from_slice(&fixture.provider.object(&manifest_path).unwrap()).unwrap();
        assert_eq!(manifest.files[0].destination_key, key);
    }

    #[tokio::test]
    async fn verified_jobs_resume_at_metadata_without_uploading_again() {
        let fixture = Fixture::new();
        // More verified jobs than one publish batch, to prove none are skipped.
        let count = PUBLISH_BATCH + 20;
        let names: Vec<String> = (0..count).map(|n| format!("f{n}.mp4")).collect();
        let files: Vec<(&str, &[u8])> = names
            .iter()
            .map(|name| (name.as_str(), &b"x"[..]))
            .collect();
        fixture.add_meeting("bulk", Some("555000111"), "Bulk", &files);
        for item in fixture.ledger.claim_due_jobs("dest", count, 8).unwrap() {
            fixture
                .ledger
                .mark_verified(&item.job.id, "unknown")
                .unwrap();
        }
        let report = fixture.queue(fast()).run_until_idle().await.unwrap();
        assert_eq!(report.manifested, count);
        assert_eq!(fixture.provider.begin_calls.load(Ordering::Relaxed), 0);
        assert!(fixture.ledger.verified_jobs("dest", 10).unwrap().is_empty());
        let manifest: crate::manifest::MeetingManifest = serde_json::from_slice(
            &fixture
                .provider
                .object("2026/12/05/555000111.json")
                .unwrap(),
        )
        .unwrap();
        assert_eq!(manifest.files.len(), count);
    }

    #[tokio::test]
    async fn vanished_source_file_fails_the_job_instead_of_looping() {
        let fixture = Fixture::new();
        let assets = fixture.add_meeting("m", Some("111222333"), "T", &[("a.mp4", b"0123456789")]);
        let path = assets[0].path.clone();
        // The file disappears after it was hashed but before it is opened for upload.
        *fixture.provider.on_begin.lock().unwrap() = Some(Box::new(move |_| {
            std::fs::remove_file(&path).unwrap();
        }));
        let report = tokio::time::timeout(
            Duration::from_secs(10),
            fixture.queue(fast()).run_until_idle(),
        )
        .await
        .expect("run must terminate")
        .unwrap();
        assert_eq!(report.failed, 1);
        let job = fixture.jobs().remove(0);
        assert_eq!(job.status, crate::model::UploadJobStatus::Failed);
        assert_eq!(job.attempts, 1);
        assert!(
            job.next_attempt_at.is_none(),
            "a missing source is not retried"
        );
        assert!(job.last_error.unwrap().contains("source file"));
        // The destination upload that was started is released.
        assert_eq!(fixture.provider.abort_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn permanent_destination_errors_abort_and_are_not_retried() {
        let fixture = Fixture::new();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", b"0123456789")]);
        fixture
            .provider
            .fail_next_parts(usize::MAX, false, "forbidden");
        let report = fixture.queue(fast()).run_until_idle().await.unwrap();
        assert_eq!((report.failed, report.verified), (1, 0));
        assert_eq!(fixture.provider.part_calls.load(Ordering::Relaxed), 1);
        assert_eq!(fixture.provider.abort_calls.load(Ordering::Relaxed), 1);
        let job = fixture.jobs().remove(0);
        assert_eq!(job.attempts, 1);
        assert!(job.next_attempt_at.is_none());
    }

    #[tokio::test]
    async fn transient_errors_are_retried_within_the_run_until_they_succeed() {
        let fixture = Fixture::new();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", b"0123456789")]);
        fixture
            .provider
            .fail_next_parts(2, true, "connection reset");
        let report = fixture.queue(fast()).run_until_idle().await.unwrap();
        assert_eq!(
            (report.failed, report.verified, report.manifested),
            (2, 1, 1)
        );
        let job = fixture.jobs().remove(0);
        assert_eq!(job.status, crate::model::UploadJobStatus::Manifested);
        assert_eq!(job.attempts, 2);
        assert_eq!(fixture.provider.abort_calls.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn retries_stop_at_max_attempts() {
        let fixture = Fixture::new();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", b"0123456789")]);
        fixture
            .provider
            .fail_next_parts(usize::MAX, true, "still down");
        let limits = QueueLimits {
            max_attempts: 3,
            ..fast()
        };
        let report = tokio::time::timeout(
            Duration::from_secs(10),
            fixture.queue(limits).run_until_idle(),
        )
        .await
        .expect("bounded retries")
        .unwrap();
        assert_eq!((report.failed, report.verified), (3, 0));
        assert_eq!(fixture.jobs()[0].attempts, 3);
    }

    #[tokio::test]
    async fn a_job_that_exhausted_its_retries_succeeds_in_a_later_run_once_the_destination_recovers(
    ) {
        let fixture = Fixture::new();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", b"0123456789")]);
        fixture
            .provider
            .fail_next_parts(usize::MAX, true, "network is down");
        let limits = QueueLimits {
            max_attempts: 3,
            ..fast()
        };
        let report = fixture
            .queue(limits.clone())
            .run_until_idle()
            .await
            .unwrap();
        assert_eq!((report.failed, report.verified), (3, 0));
        assert_eq!(
            report.failed_jobs, 1,
            "the job is left failed for the caller to see"
        );
        assert_eq!(
            fixture.jobs()[0].status,
            crate::model::UploadJobStatus::Failed
        );
        assert!(fixture.jobs()[0].next_attempt_at.is_none());

        // The next scheduled run finds the destination healthy again.
        fixture
            .provider
            .put_part_failures
            .store(0, Ordering::Relaxed);
        let report = fixture.queue(limits).run_until_idle().await.unwrap();
        assert_eq!(
            (
                report.processed,
                report.verified,
                report.manifested,
                report.failed
            ),
            (1, 1, 1, 0)
        );
        assert_eq!(report.failed_jobs, 0);
        let job = fixture.jobs().remove(0);
        assert_eq!(job.status, crate::model::UploadJobStatus::Manifested);
        assert_eq!(job.attempts, 0, "attempts count the current run only");
    }

    #[tokio::test]
    async fn a_permanent_failure_is_retried_once_per_run_not_in_a_loop() {
        let fixture = Fixture::new();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", b"0123456789")]);
        fixture
            .provider
            .fail_next_parts(usize::MAX, false, "forbidden");
        let parts = || fixture.provider.part_calls.load(Ordering::Relaxed);
        for run in 1..=3 {
            let report = fixture.queue(fast()).run_until_idle().await.unwrap();
            assert_eq!((report.processed, report.failed), (1, 1), "run {run}");
            assert_eq!(parts(), run, "one attempt per run");
        }
        let job = fixture.jobs().remove(0);
        assert_eq!(job.attempts, 1);
        assert!(job.next_attempt_at.is_none());
    }

    #[test]
    fn chunk_bytes_is_capped_and_alignment_cannot_overflow() {
        let limits = |chunk_bytes| QueueLimits {
            chunk_bytes,
            ..Default::default()
        };
        assert!(limits(MAX_CHUNK_BYTES).validate().is_ok());
        assert!(limits(MAX_CHUNK_BYTES + 1).validate().is_err());
        let error = limits(usize::MAX).validate().unwrap_err().to_string();
        assert!(error.contains("chunk_bytes"), "{error}");
        // Rounding to the alignment uses checked arithmetic and refuses absurd alignments.
        assert_eq!(limits(100).aligned_part_bytes(64), Some(128));
        assert_eq!(limits(100).aligned_part_bytes(0), Some(100));
        assert_eq!(limits(100).aligned_part_bytes(1 << 62), None);
        assert_eq!(limits(100).aligned_part_bytes(usize::MAX), None);
        assert_eq!(
            limits(MAX_CHUNK_BYTES).aligned_part_bytes(MAX_CHUNK_BYTES),
            Some(MAX_CHUNK_BYTES)
        );
    }

    #[tokio::test]
    async fn a_nonsensical_part_alignment_fails_the_job_instead_of_allocating() {
        let fixture = Fixture::new();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", b"0123456789")]);
        fixture.provider.alignment.store(1 << 62, Ordering::Relaxed);
        let report = fixture.queue(fast()).run_until_idle().await.unwrap();
        assert_eq!((report.failed, report.verified), (1, 0));
        let job = fixture.jobs().remove(0);
        assert!(job.last_error.unwrap().contains("cannot be aligned"));
        assert!(job.next_attempt_at.is_none(), "a permanent failure");
        assert_eq!(fixture.provider.part_calls.load(Ordering::Relaxed), 0);
        assert_eq!(fixture.provider.abort_calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_second_run_is_refused_while_the_first_holds_the_lock() {
        let fixture = Fixture::on_disk();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", b"0123456789")]);
        // A first run is mid-transfer: its job is `uploading` and it holds the lock.
        let live = fixture.ledger.claim_due_jobs("dest", 1, 5).unwrap();
        assert_eq!(live.len(), 1);
        let lock = fixture.ledger.acquire_run_lock("dest").unwrap();
        assert!(lock.path().is_some());

        // Even through a second ledger handle (as another process would have), a new run
        // must refuse to start and must leave the live job alone.
        let other = Arc::new(Ledger::open(fixture.ledger_path()).unwrap());
        let queue = UploadQueue::new(other, fixture.provider.clone(), "dest", fast(), 4);
        let error = queue.run_until_idle().await.unwrap_err();
        assert!(matches!(error, CoreError::Busy(_)), "{error}");
        assert!(error.to_string().contains("another upload run is active"));
        assert_eq!(
            fixture.jobs()[0].status,
            crate::model::UploadJobStatus::Uploading,
            "a refused run must not re-queue the live job"
        );
        assert_eq!(fixture.provider.begin_calls.load(Ordering::Relaxed), 0);
        drop(lock);
    }

    #[tokio::test]
    async fn the_run_lock_is_released_after_a_normal_end_and_after_a_stop() {
        let fixture = Fixture::on_disk();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", b"0123456789")]);
        // After a stop (graceful shutdown) ...
        let queue = fixture.queue(fast());
        let stopped = queue.stopped.clone();
        *fixture.provider.on_begin.lock().unwrap() = Some(Box::new(move |_| {
            stopped.store(true, Ordering::Relaxed);
        }));
        let report = queue.run_until_idle().await.unwrap();
        assert_eq!(report.stopped, 1);
        drop(
            fixture
                .ledger
                .acquire_run_lock("dest")
                .expect("free after a stop"),
        );
        // ... and after a normal end.
        *fixture.provider.on_begin.lock().unwrap() = None;
        let report = fixture.queue(fast()).run_until_idle().await.unwrap();
        assert_eq!(report.manifested, 1);
        drop(
            fixture
                .ledger
                .acquire_run_lock("dest")
                .expect("free after a run"),
        );
    }

    #[tokio::test]
    async fn locks_are_per_destination() {
        let fixture = Fixture::on_disk();
        let _a = fixture.ledger.acquire_run_lock("a").unwrap();
        let _b = fixture.ledger.acquire_run_lock("b").unwrap();
        assert!(fixture.ledger.acquire_run_lock("a").is_err());
    }

    #[tokio::test]
    async fn waiting_for_a_backoff_can_be_cancelled() {
        let fixture = Fixture::new();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", b"0123456789")]);
        fixture.provider.fail_next_parts(usize::MAX, true, "down");
        let queue = Arc::new(fixture.queue(QueueLimits {
            base_retry_seconds: 60,
            max_retry_seconds: 300,
            ..fast()
        }));
        let runner = {
            let queue = queue.clone();
            tokio::spawn(async move { queue.run_until_idle().await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        queue.stop();
        let report = tokio::time::timeout(Duration::from_secs(5), runner)
            .await
            .expect("stop must interrupt the backoff wait")
            .unwrap()
            .unwrap();
        assert_eq!(report.failed, 1);
        let job = fixture.jobs().remove(0);
        assert_eq!(job.status, crate::model::UploadJobStatus::Failed);
        assert!(job.next_attempt_at.unwrap() > chrono::Utc::now());
    }

    #[tokio::test]
    async fn backoff_delay_grows_is_capped_and_jittered() {
        let fixture = Fixture::new();
        let queue = fixture.queue(QueueLimits {
            base_retry_seconds: 2,
            max_retry_seconds: 10,
            ..Default::default()
        });
        let ms = |attempts| queue.backoff(attempts).num_milliseconds();
        assert!((1_000..=1_250).contains(&ms(0)), "{}", ms(0));
        assert!((4_000..=5_000).contains(&ms(2)), "{}", ms(2));
        assert!((10_000..=12_500).contains(&ms(10)), "{}", ms(10));
        let samples: std::collections::HashSet<i64> = (0..50).map(|_| ms(2)).collect();
        assert!(samples.len() > 1, "jitter should vary the delay");
    }

    #[tokio::test]
    async fn stop_pauses_and_aborts_and_the_next_run_resumes() {
        let fixture = Fixture::new();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", b"0123456789")]);
        let queue = fixture.queue(fast());
        let stopped = queue.stopped.clone();
        *fixture.provider.on_begin.lock().unwrap() = Some(Box::new(move |_| {
            stopped.store(true, Ordering::Relaxed);
        }));
        let report = queue.run_until_idle().await.unwrap();
        assert_eq!((report.stopped, report.verified, report.failed), (1, 0, 0));
        assert_eq!(
            fixture.jobs()[0].status,
            crate::model::UploadJobStatus::Paused
        );
        assert_eq!(fixture.provider.abort_calls.load(Ordering::Relaxed), 1);

        *fixture.provider.on_begin.lock().unwrap() = None;
        let report = fixture.queue(fast()).run_until_idle().await.unwrap();
        assert_eq!((report.verified, report.manifested), (1, 1));
        assert_eq!(
            fixture.jobs()[0].status,
            crate::model::UploadJobStatus::Manifested
        );
    }

    #[tokio::test]
    async fn a_destination_that_stores_nothing_is_given_up_on_per_attempt() {
        let fixture = Fixture::new();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", &[7_u8; 400])]);
        fixture.provider.forget_parts.store(true, Ordering::Relaxed);
        let limits = QueueLimits {
            max_attempts: 2,
            ..fast()
        };
        let report = tokio::time::timeout(
            Duration::from_secs(10),
            fixture.queue(limits).run_until_idle(),
        )
        .await
        .expect("the queue must not re-send the same part forever")
        .unwrap();
        assert_eq!((report.verified, report.failed), (0, 2));
        let parts = fixture.provider.part_calls.load(Ordering::Relaxed);
        assert_eq!(parts, 10, "five stalled parts per attempt, two attempts");
        assert_eq!(fixture.provider.abort_calls.load(Ordering::Relaxed), 2);
        let job = fixture.jobs().remove(0);
        assert!(job.last_error.unwrap().contains("stored nothing"));
    }

    #[tokio::test]
    async fn parts_are_filled_and_aligned_to_the_destination() {
        let fixture = Fixture::new();
        let data: Vec<u8> = (0..700_u32).map(|n| (n % 251) as u8).collect();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", &data)]);
        fixture.provider.alignment.store(64, Ordering::Relaxed);
        let queue = fixture.queue(QueueLimits {
            chunk_bytes: 100,
            ..fast()
        });
        queue.run_until_idle().await.unwrap();
        let sizes = fixture.provider.part_sizes.lock().unwrap().clone();
        // 100 rounds up to 128; every part but the last is full and aligned.
        assert_eq!(sizes, vec![128, 128, 128, 128, 128, 60]);
        let key = fixture.jobs()[0].destination_key.clone().unwrap();
        assert_eq!(fixture.provider.object(&key).unwrap(), data);
    }

    #[tokio::test]
    async fn upload_resumes_from_the_offset_the_destination_reports() {
        let fixture = Fixture::new();
        let data: Vec<u8> = (0..300_u32).map(|n| (n % 251) as u8).collect();
        fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", &data)]);
        // The destination keeps only 40 bytes of the first 100-byte part; the queue must
        // re-read the rest from the source instead of sending later bytes at the wrong place.
        *fixture.provider.keep_once.lock().unwrap() = Some(40);
        let queue = fixture.queue(QueueLimits {
            chunk_bytes: 100,
            ..fast()
        });
        let report = queue.run_until_idle().await.unwrap();
        assert_eq!((report.verified, report.failed), (1, 0));
        let key = fixture.jobs()[0].destination_key.clone().unwrap();
        assert_eq!(fixture.provider.object(&key).unwrap(), data);
    }

    // ---- reading metadata back ---------------------------------------------------------

    fn index_with_topic(topic: String) -> MonthlyIndex {
        MonthlyIndex {
            schema_version: 1,
            month: Some("2026-12".into()),
            updated_at: "now".into(),
            meetings: vec![IndexedMeeting {
                meeting_uuid: "m".into(),
                topic: Some(topic),
                start_time: None,
                end_time: None,
                duration_minutes: None,
                manifest_path: "2026/12/05/m.json".into(),
                files: Vec::new(),
            }],
        }
    }

    #[tokio::test]
    async fn an_index_just_under_the_v1_limit_is_read() {
        let fixture = Fixture::new();
        let queue = fixture.queue(fast());
        // 20 MiB: larger than the old 5 MiB inline cap, well under the 32 MiB v1 limit.
        let index = index_with_topic("x".repeat(20 * 1024 * 1024));
        let document = crate::manifest::serialize_document(&index);
        assert!(
            document.len() < INDEX_INLINE_LIMIT && document.len() > 5 * 1024 * 1024,
            "the fixture must fit only the raised cap: {}",
            document.len()
        );
        fixture
            .provider
            .put_object("index.json", document.as_bytes());
        let read = queue.read_index().await.unwrap().unwrap();
        assert_eq!(read.meetings.len(), 1);
        assert_eq!(read.meetings[0].meeting_uuid, "m");
    }

    #[tokio::test]
    async fn an_oversized_index_names_the_file_and_limit_and_is_left_untouched() {
        let fixture = Fixture::new();
        let queue = fixture.queue(fast());
        let index = index_with_topic("x".repeat(INDEX_INLINE_LIMIT));
        let document = crate::manifest::serialize_document(&index);
        assert!(document.len() > INDEX_INLINE_LIMIT);
        fixture
            .provider
            .put_object("index.json", document.as_bytes());
        let error = queue.read_index().await.unwrap_err().to_string();
        for needle in [
            "index.json",
            "v1 index format",
            "33554432",
            "nothing else was changed",
        ] {
            assert!(error.contains(needle), "{needle} missing from: {error}");
        }
        assert_eq!(
            fixture.provider.object("index.json").unwrap(),
            document.as_bytes(),
            "an unreadable index must not be replaced"
        );
    }

    #[tokio::test]
    async fn a_corrupt_index_names_the_file_and_parse_error_and_is_left_untouched() {
        let fixture = Fixture::new();
        let queue = fixture.queue(fast());
        fixture.provider.put_object("index.json", b"{ not json");
        let error = queue.read_index().await.unwrap_err().to_string();
        for needle in ["index.json", "not valid JSON", "v1 index format"] {
            assert!(error.contains(needle), "{needle} missing from: {error}");
        }
        assert_eq!(
            fixture.provider.object("index.json").unwrap(),
            b"{ not json"
        );
    }

    #[tokio::test]
    async fn an_oversized_index_is_not_written_and_the_existing_one_survives() {
        let fixture = Fixture::new();
        let queue = fixture.queue(fast());
        fixture.provider.put_object("index.json", b"{}");
        let index = index_with_topic("x".repeat(INDEX_INLINE_LIMIT));
        let error = queue
            .write_json("index.json", &index, INDEX_INLINE_LIMIT)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("index.json") && error.contains("nothing was written"),
            "{error}"
        );
        assert_eq!(fixture.provider.object("index.json").unwrap(), b"{}");
        // Manifests keep the destination's own (smaller) inline limit.
        let manifest = crate::manifest::MeetingManifest {
            schema_version: 1,
            meeting_uuid: "m".into(),
            topic: Some("t".into()),
            start_time: None,
            end_time: None,
            duration_minutes: None,
            updated_at: "now".into(),
            files: Vec::new(),
        };
        fixture.provider.inline_limit.store(16, Ordering::Relaxed);
        assert!(queue
            .write_json("m.json", &manifest, fixture.provider.max_inline_bytes())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn read_json_distinguishes_missing_from_unreadable_and_corrupt() {
        let fixture = Fixture::new();
        let queue = fixture.queue(fast());
        // Confirmed missing: the only case that yields an empty result.
        assert!(queue
            .read_json::<MonthlyIndex>("index.json")
            .await
            .unwrap()
            .is_none());

        // A good document is read across several short reads.
        let document = crate::manifest::serialize_document(&MonthlyIndex {
            schema_version: 1,
            month: Some("2026-12".into()),
            updated_at: "now".into(),
            meetings: Vec::new(),
        });
        fixture
            .provider
            .put_object("index.json", document.as_bytes());
        fixture.provider.max_read.store(9, Ordering::Relaxed);
        assert!(queue
            .read_json::<MonthlyIndex>("index.json")
            .await
            .unwrap()
            .is_some());

        // The existence check fails transiently: not "missing".
        fixture.provider.fail_exists.store(true, Ordering::Relaxed);
        assert!(queue.read_json::<MonthlyIndex>("index.json").await.is_err());
        fixture.provider.fail_exists.store(false, Ordering::Relaxed);

        // The reader dies part-way through the document.
        fixture.provider.fail_read.store(true, Ordering::Relaxed);
        fixture.provider.read_calls.store(0, Ordering::Relaxed);
        fixture
            .provider
            .fail_read_after_calls
            .store(1, Ordering::Relaxed);
        assert!(queue.read_json::<MonthlyIndex>("index.json").await.is_err());
        fixture.provider.fail_read.store(false, Ordering::Relaxed);

        // Corrupt content is an error, not an empty index.
        fixture.provider.put_object("index.json", b"{ not json");
        let error = queue
            .read_json::<MonthlyIndex>("index.json")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("not valid JSON"), "{error}");

        // Documents beyond the metadata size limit are refused rather than buffered.
        fixture.provider.inline_limit.store(16, Ordering::Relaxed);
        fixture
            .provider
            .put_object("index.json", document.as_bytes());
        assert!(queue.read_json::<MonthlyIndex>("index.json").await.is_err());
    }

    #[tokio::test]
    async fn publishing_never_overwrites_an_index_it_could_not_read() {
        for failure in ["exists", "read", "corrupt"] {
            let fixture = Fixture::new();
            fixture.add_meeting("m", Some("1"), "T", &[("a.mp4", b"0123456789")]);
            let good = crate::manifest::serialize_document(&MonthlyIndex {
                schema_version: 1,
                month: Some("2026-11".into()),
                updated_at: "then".into(),
                meetings: vec![crate::manifest::IndexedMeeting {
                    meeting_uuid: "earlier".into(),
                    topic: Some("Earlier meeting".into()),
                    start_time: None,
                    end_time: None,
                    duration_minutes: None,
                    manifest_path: "2026/11/01/earlier.json".into(),
                    files: Vec::new(),
                }],
            });
            fixture.provider.put_object("index.json", good.as_bytes());
            let original = match failure {
                "corrupt" => {
                    fixture.provider.put_object("index.json", b"\x00garbage");
                    b"\x00garbage".to_vec()
                }
                _ => good.clone().into_bytes(),
            };
            // Upload first with healthy reads, then break the reader for the publish step.
            let queue = fixture.queue(fast());
            for item in fixture.ledger.claim_due_jobs("dest", 10, 8).unwrap() {
                fixture
                    .ledger
                    .mark_verified(&item.job.id, "unknown")
                    .unwrap();
            }
            match failure {
                "exists" => fixture.provider.fail_exists.store(true, Ordering::Relaxed),
                "read" => fixture.provider.fail_read.store(true, Ordering::Relaxed),
                _ => {}
            }
            let result = queue.run_until_idle().await;
            assert!(
                result.is_err(),
                "{failure}: publish must fail, not overwrite"
            );
            assert_eq!(
                fixture.provider.object("index.json").unwrap(),
                original,
                "{failure}: the existing index must be untouched"
            );
            assert_eq!(
                fixture.ledger.verified_jobs("dest", 10).unwrap().len(),
                1,
                "{failure}: the job stays verified so the next run can retry"
            );
        }
    }

    #[tokio::test]
    async fn a_deleted_index_is_rebuilt_from_every_published_meeting() {
        let fixture = Fixture::new();
        fixture.add_meeting(
            "first",
            Some("111000111"),
            "First meeting",
            &[("a.mp4", b"first bytes")],
        );
        fixture.add_meeting(
            "second",
            Some("222000222"),
            "Second meeting",
            &[("b.mp4", b"second bytes")],
        );
        let report = fixture.queue(fast()).run_until_idle().await.unwrap();
        assert_eq!(report.manifested, 2);
        let index: MonthlyIndex =
            serde_json::from_slice(&fixture.provider.object("index.json").unwrap()).unwrap();
        assert_eq!(index.meetings.len(), 2);
        let stored_keys: std::collections::BTreeSet<String> = fixture
            .jobs()
            .into_iter()
            .filter_map(|job| job.destination_key)
            .collect();
        assert_eq!(stored_keys.len(), 2);

        // The index disappears, as it would if an operator removed an oversized one.
        fixture
            .provider
            .objects
            .lock()
            .unwrap()
            .remove("index.json");
        fixture.add_meeting(
            "third",
            Some("333000333"),
            "Third meeting",
            &[("c.mp4", b"third bytes")],
        );
        let report = fixture.queue(fast()).run_until_idle().await.unwrap();
        assert_eq!(report.manifested, 1);

        let rebuilt: MonthlyIndex =
            serde_json::from_slice(&fixture.provider.object("index.json").unwrap()).unwrap();
        let topics: std::collections::BTreeSet<String> = rebuilt
            .meetings
            .iter()
            .filter_map(|meeting| meeting.topic.clone())
            .collect();
        let expected: std::collections::BTreeSet<String> =
            ["First meeting", "Second meeting", "Third meeting"]
                .into_iter()
                .map(str::to_owned)
                .collect();
        assert_eq!(topics, expected);
        let indexed_keys: std::collections::BTreeSet<String> = rebuilt
            .meetings
            .iter()
            .flat_map(|meeting| meeting.files.iter())
            .map(|file| file.destination_key.clone())
            .collect();
        assert_eq!(indexed_keys.len(), 3);
        assert!(stored_keys.is_subset(&indexed_keys));
        assert_eq!(
            fixture.provider.object("README.md").unwrap(),
            crate::manifest::DESTINATION_README.as_bytes()
        );

        // A run with nothing new still restores a deleted index from the ledger.
        fixture
            .provider
            .objects
            .lock()
            .unwrap()
            .remove("index.json");
        let report = fixture.queue(fast()).run_until_idle().await.unwrap();
        assert_eq!(report.manifested, 0);
        let restored: MonthlyIndex =
            serde_json::from_slice(&fixture.provider.object("index.json").unwrap()).unwrap();
        assert_eq!(restored.meetings.len(), 3);
    }

    #[tokio::test]
    async fn a_corrupt_index_is_not_rebuilt_from_scratch() {
        let fixture = Fixture::new();
        fixture.add_meeting(
            "first",
            Some("111000111"),
            "First meeting",
            &[("a.mp4", b"first bytes")],
        );
        fixture.queue(fast()).run_until_idle().await.unwrap();

        let garbage = b"{ not json".to_vec();
        fixture.provider.put_object("index.json", &garbage);
        fixture.add_meeting(
            "second",
            Some("222000222"),
            "Second meeting",
            &[("b.mp4", b"second bytes")],
        );
        let error = fixture.queue(fast()).run_until_idle().await.unwrap_err();
        for needle in ["index.json", "not valid JSON"] {
            assert!(error.to_string().contains(needle), "{needle}: {error}");
        }
        assert_eq!(fixture.provider.object("index.json").unwrap(), garbage);
        let statuses: Vec<crate::model::UploadJobStatus> =
            fixture.jobs().into_iter().map(|job| job.status).collect();
        assert_eq!(
            statuses
                .iter()
                .filter(|status| **status == crate::model::UploadJobStatus::Manifested)
                .count(),
            1
        );
        assert_eq!(
            statuses
                .iter()
                .filter(|status| **status == crate::model::UploadJobStatus::Verified)
                .count(),
            1
        );
    }
}
