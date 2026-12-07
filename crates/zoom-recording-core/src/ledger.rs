use chrono::{Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::model::{RecordingAsset, UploadJob, UploadJobStatus};
use crate::{CoreError, Result};

pub const MAX_ATTEMPTS_RETAINED_PER_JOB: usize = 50;

/// How long a statement waits for another connection's lock before failing.
const BUSY_TIMEOUT_SECONDS: u64 = 5;

#[derive(Clone, Serialize, Deserialize)]
pub struct DestinationConfig {
    pub id: String,
    pub name: String,
    pub kind: String,
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
    #[serde(default)]
    pub config: serde_json::Value,
}

fn default_concurrency() -> usize {
    2
}

impl std::fmt::Debug for DestinationConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DestinationConfig")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("concurrency", &self.concurrency)
            .field("config", &crate::redact::redact_config(&self.config))
            .finish()
    }
}

#[derive(Debug, Clone)]
pub struct QueuedAsset {
    pub job: UploadJob,
    pub asset: RecordingAsset,
    pub meeting_path: PathBuf,
    pub meeting_uuid: Option<String>,
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Topic recorded for the meeting at discovery time.
    pub topic: String,
}

#[derive(Debug, Clone)]
pub struct VerifiedJob {
    pub job: UploadJob,
    pub asset: RecordingAsset,
    pub folder: PathBuf,
    pub meeting_uuid: Option<String>,
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Topic recorded for the meeting at discovery time.
    pub topic: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct AttemptRecord {
    pub id: i64,
    pub job_id: String,
    pub status: String,
    pub error_kind: Option<String>,
    pub message: Option<String>,
    pub bytes_transferred: u64,
    pub started_at: chrono::DateTime<chrono::Utc>,
    pub finished_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// SQLite ledger. All public methods serialize database access; long uploads happen outside.
pub struct Ledger {
    connection: Mutex<Connection>,
    /// Database file, used to place the run lock next to it. `None` for in-memory ledgers.
    path: Option<PathBuf>,
}

fn connection_error(error: rusqlite::Error) -> CoreError {
    CoreError::Ledger(error.to_string())
}

impl Ledger {
    /// Open (creating if needed) the ledger at `path`.
    ///
    /// On Unix the ledger directory is created readable only by the current user (0700) and
    /// the database file is restricted to 0600, since it holds file names and meeting topics.
    /// Pre-existing parent directories are left alone.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                create_private_dir(parent)?;
            }
        }
        restrict_file(path)?;
        let connection = Connection::open(path).map_err(connection_error)?;
        connection
            .busy_timeout(std::time::Duration::from_secs(BUSY_TIMEOUT_SECONDS))
            .map_err(connection_error)?;
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(connection_error)?;
        connection
            .pragma_update(None, "foreign_keys", "ON")
            .map_err(connection_error)?;
        let ledger = Self {
            connection: Mutex::new(connection),
            path: Some(path.to_path_buf()),
        };
        ledger.migrate()?;
        restrict_file(path)?;
        Ok(ledger)
    }

    pub fn in_memory() -> Result<Self> {
        let connection = Connection::open_in_memory().map_err(connection_error)?;
        connection
            .pragma_update(None, "foreign_keys", "ON")
            .map_err(connection_error)?;
        let ledger = Self {
            connection: Mutex::new(connection),
            path: None,
        };
        ledger.migrate()?;
        Ok(ledger)
    }

    /// Path of the advisory lock file that guards runs of `destination_id`, next to the
    /// database. `None` for in-memory ledgers.
    pub fn run_lock_path(&self, destination_id: &str) -> Option<PathBuf> {
        use sha2::Digest;
        let path = self.path.as_ref()?;
        let tag = hex::encode(sha2::Sha256::digest(destination_id.as_bytes()));
        let mut name = path.file_name()?.to_os_string();
        name.push(format!(".{}.lock", &tag[..16]));
        Some(path.with_file_name(name))
    }

    /// Take the exclusive run lock for `destination_id`, or fail with [`CoreError::Busy`] if
    /// another run (in this or any other process using the same ledger) holds it.
    ///
    /// The queue takes this itself for the whole of `run_until_idle`; it is public so that
    /// other programs sharing the ledger can serialize their own maintenance work with runs.
    /// The OS releases the lock if the holder crashes.
    pub fn acquire_run_lock(&self, destination_id: &str) -> Result<crate::lock::RunLock> {
        match self.run_lock_path(destination_id) {
            Some(path) => crate::lock::RunLock::acquire(path),
            None => Ok(crate::lock::RunLock::unshared()),
        }
    }

    fn migrate(&self) -> Result<()> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        connection.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS destinations (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                kind TEXT NOT NULL,
                concurrency INTEGER NOT NULL DEFAULT 2 CHECK (concurrency > 0),
                config_json TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS meetings (
                id TEXT PRIMARY KEY,
                zoom_meeting_id TEXT,
                topic TEXT NOT NULL,
                started_at TEXT,
                folder TEXT NOT NULL UNIQUE
            );
            CREATE TABLE IF NOT EXISTS assets (
                id TEXT PRIMARY KEY,
                meeting_id TEXT NOT NULL REFERENCES meetings(id) ON DELETE CASCADE,
                path TEXT NOT NULL,
                file_name TEXT NOT NULL,
                kind TEXT NOT NULL,
                size INTEGER NOT NULL,
                modified_at TEXT,
                fingerprint TEXT NOT NULL,
                ready INTEGER NOT NULL DEFAULT 0,
                UNIQUE(path, fingerprint)
            );
            CREATE INDEX IF NOT EXISTS assets_meeting_idx ON assets(meeting_id);
            CREATE TABLE IF NOT EXISTS upload_jobs (
                id TEXT PRIMARY KEY,
                destination_id TEXT NOT NULL REFERENCES destinations(id) ON DELETE CASCADE,
                asset_id TEXT NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
                fingerprint TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                bytes_uploaded INTEGER NOT NULL DEFAULT 0,
                content_hash TEXT,
                provider_file_id TEXT,
                destination_key TEXT,
                last_error TEXT,
                next_attempt_at TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(destination_id, fingerprint)
            );
            CREATE INDEX IF NOT EXISTS upload_jobs_status_idx ON upload_jobs(status, next_attempt_at);
            CREATE TABLE IF NOT EXISTS attempts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id TEXT NOT NULL REFERENCES upload_jobs(id) ON DELETE CASCADE,
                status TEXT NOT NULL,
                error_kind TEXT,
                message TEXT,
                bytes_transferred INTEGER NOT NULL DEFAULT 0,
                started_at TEXT NOT NULL,
                finished_at TEXT
            );
            CREATE INDEX IF NOT EXISTS attempts_job_idx ON attempts(job_id, id);
            "#,
        )?;
        // Ledgers created before `destination_key` existed need the column added.
        let has_key = {
            let mut statement = connection.prepare("PRAGMA table_info(upload_jobs)")?;
            let names = statement.query_map([], |row| row.get::<_, String>(1))?;
            let mut found = false;
            for name in names {
                found |= name? == "destination_key";
            }
            found
        };
        if !has_key {
            connection.execute(
                "ALTER TABLE upload_jobs ADD COLUMN destination_key TEXT",
                [],
            )?;
        }
        Ok(())
    }

    pub fn upsert_destination(&self, destination: &DestinationConfig) -> Result<()> {
        if destination.concurrency == 0 {
            return Err(CoreError::InvalidInput(
                "destination concurrency must be > 0".into(),
            ));
        }
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        connection
            .execute(
                r#"INSERT INTO destinations(id,name,kind,concurrency,config_json,created_at)
                   VALUES(?1,?2,?3,?4,?5,?6)
                   ON CONFLICT(id) DO UPDATE SET
                     name=excluded.name, kind=excluded.kind,
                     concurrency=excluded.concurrency, config_json=excluded.config_json"#,
                params![
                    destination.id,
                    destination.name,
                    destination.kind,
                    destination.concurrency as i64,
                    // Secrets must never reach the ledger file; credentials are resolved
                    // from the keychain again whenever a destination is used.
                    crate::redact::redact_config(&destination.config).to_string(),
                    Utc::now().to_rfc3339()
                ],
            )
            .map_err(connection_error)?;
        Ok(())
    }

    pub fn destinations(&self) -> Result<Vec<(String, String, usize, serde_json::Value)>> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        let mut statement = connection
            .prepare("SELECT id,kind,concurrency,config_json FROM destinations ORDER BY name")
            .map_err(connection_error)?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)? as usize,
                    serde_json::from_str(&row.get::<_, String>(3)?)
                        .unwrap_or(serde_json::Value::Null),
                ))
            })
            .map_err(connection_error)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(connection_error)
    }

    pub fn record_discovery(&self, meetings: &[crate::model::MeetingRecord]) -> Result<()> {
        let mut connection = self.connection.lock().map_err(|_| poisoned())?;
        let transaction = connection.transaction().map_err(connection_error)?;
        for meeting in meetings {
            transaction
                .execute(
                    r#"INSERT INTO meetings(id,zoom_meeting_id,topic,started_at,folder)
                       VALUES(?1,?2,?3,?4,?5)
                       ON CONFLICT(folder) DO UPDATE SET
                         zoom_meeting_id=excluded.zoom_meeting_id,
                         topic=excluded.topic,
                         started_at=excluded.started_at"#,
                    params![
                        meeting.id,
                        meeting.meeting_id,
                        meeting.topic,
                        meeting.started_at.map(|value| value.to_rfc3339()),
                        meeting.folder.to_string_lossy()
                    ],
                )
                .map_err(connection_error)?;
            let meeting_row_id: Option<String> = transaction
                .query_row(
                    "SELECT id FROM meetings WHERE folder=?1",
                    params![meeting.folder.to_string_lossy()],
                    |row| row.get(0),
                )
                .optional()
                .map_err(connection_error)?;
            let Some(meeting_row_id) = meeting_row_id else {
                continue;
            };
            for asset in &meeting.assets {
                transaction
                    .execute(
                        r#"INSERT INTO assets(
                             id,meeting_id,path,file_name,kind,size,modified_at,fingerprint,ready)
                           VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
                           ON CONFLICT(path,fingerprint) DO UPDATE SET
                             meeting_id=excluded.meeting_id,
                             file_name=excluded.file_name,
                             kind=excluded.kind,
                             size=excluded.size,
                             modified_at=excluded.modified_at,
                             ready=excluded.ready"#,
                        params![
                            asset.id,
                            meeting_row_id,
                            asset.path.to_string_lossy(),
                            asset.file_name,
                            asset.kind.as_str(),
                            asset.size as i64,
                            asset.modified_at.map(|value| value.to_rfc3339()),
                            asset.fingerprint,
                            asset.ready
                        ],
                    )
                    .map_err(connection_error)?;
            }
        }
        transaction.commit().map_err(connection_error)?;
        Ok(())
    }

    pub fn enqueue_ready(&self, destination_id: &str) -> Result<usize> {
        let mut connection = self.connection.lock().map_err(|_| poisoned())?;
        let transaction = connection.transaction().map_err(connection_error)?;
        let now = Utc::now().to_rfc3339();
        let count = transaction
            .execute(
                r#"INSERT OR IGNORE INTO upload_jobs(
                     id,destination_id,asset_id,fingerprint,status,attempts,bytes_uploaded,
                     content_hash,last_error,next_attempt_at,created_at,updated_at)
                   SELECT
                     lower(hex(randomblob(16))),?1,a.id,a.fingerprint,'queued',0,0,NULL,NULL,NULL,?2,?2
                   FROM assets a
                   WHERE a.ready=1
                     AND NOT EXISTS (
                       SELECT 1 FROM upload_jobs j
                       WHERE j.destination_id=?1 AND j.asset_id=a.id
                     )"#,
                params![destination_id, now],
            )
            .map_err(connection_error)?;
        transaction.commit().map_err(connection_error)?;
        Ok(count)
    }

    /// Queue the given discovered assets (matched by path and fingerprint) for a destination.
    ///
    /// Only assets that are ready and have no job for this destination yet are queued, so
    /// re-running with the same assets never creates duplicates.
    pub fn enqueue_assets(&self, destination_id: &str, assets: &[RecordingAsset]) -> Result<usize> {
        let mut connection = self.connection.lock().map_err(|_| poisoned())?;
        let transaction = connection.transaction().map_err(connection_error)?;
        let now = Utc::now().to_rfc3339();
        let mut count = 0;
        for asset in assets {
            count += transaction
                .execute(
                    r#"INSERT OR IGNORE INTO upload_jobs(
                         id,destination_id,asset_id,fingerprint,status,attempts,bytes_uploaded,
                         content_hash,last_error,next_attempt_at,created_at,updated_at)
                       SELECT
                         lower(hex(randomblob(16))),?1,a.id,a.fingerprint,'queued',0,0,NULL,NULL,NULL,?2,?2
                       FROM assets a
                       WHERE a.ready=1 AND a.path=?3 AND a.fingerprint=?4
                         AND NOT EXISTS (
                           SELECT 1 FROM upload_jobs j
                           WHERE j.destination_id=?1 AND j.asset_id=a.id
                         )"#,
                    params![
                        destination_id,
                        now,
                        asset.path.to_string_lossy(),
                        asset.fingerprint
                    ],
                )
                .map_err(connection_error)?;
        }
        transaction.commit().map_err(connection_error)?;
        Ok(count)
    }

    /// Return jobs left `uploading` or `paused` by an interrupted run to the queue.
    ///
    /// Call this once when a queue starts, not on every claim, so jobs another worker is
    /// actively transferring are never taken over. `stale_after` limits recovery to jobs
    /// untouched for that long; pass `Duration::zero()` when this is the only process using
    /// the ledger.
    pub fn recover_interrupted(
        &self,
        destination_id: &str,
        stale_after: Duration,
    ) -> Result<usize> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        let now = Utc::now();
        let cutoff = (now - stale_after).to_rfc3339();
        connection
            .execute(
                "UPDATE upload_jobs SET status='queued',updated_at=?1
                 WHERE destination_id=?2 AND status IN ('uploading','paused') AND updated_at<=?3",
                params![now.to_rfc3339(), destination_id, cutoff],
            )
            .map_err(connection_error)
    }

    /// Give every failed job of a destination a fresh attempt budget for a new run.
    ///
    /// A job that exhausted its retries (or failed permanently) in an earlier run is not
    /// abandoned: the cause may be gone by now (network back, credentials fixed). `attempts`
    /// therefore counts the attempts made in the current run; the `attempts` table keeps the
    /// full history. Within a run the queue still never retries a permanent failure.
    pub fn requeue_failed(&self, destination_id: &str) -> Result<usize> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        connection
            .execute(
                "UPDATE upload_jobs SET status='queued',attempts=0,next_attempt_at=NULL,updated_at=?1
                 WHERE destination_id=?2 AND status='failed'",
                params![Utc::now().to_rfc3339(), destination_id],
            )
            .map_err(connection_error)
    }

    /// Number of jobs for a destination currently in `status`.
    pub fn count_jobs(&self, destination_id: &str, status: UploadJobStatus) -> Result<usize> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        let count: i64 = connection
            .query_row(
                "SELECT count(*) FROM upload_jobs WHERE destination_id=?1 AND status=?2",
                params![destination_id, status.as_str()],
                |row| row.get(0),
            )
            .map_err(connection_error)?;
        Ok(count.max(0) as usize)
    }

    /// Earliest time a failed job becomes eligible for another attempt, if any.
    pub fn next_retry_at(
        &self,
        destination_id: &str,
        max_attempts: u32,
    ) -> Result<Option<chrono::DateTime<Utc>>> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        let next: Option<String> = connection
            .query_row(
                "SELECT min(next_attempt_at) FROM upload_jobs
                 WHERE destination_id=?1 AND status='failed' AND attempts<?2
                   AND next_attempt_at IS NOT NULL",
                params![destination_id, max_attempts as i64],
                |row| row.get(0),
            )
            .map_err(connection_error)?;
        Ok(next
            .and_then(|value| chrono::DateTime::parse_from_rfc3339(&value).ok())
            .map(|value| value.with_timezone(&Utc)))
    }

    /// Remember where a job's bytes are stored so metadata always matches the real object.
    pub fn set_destination_key(&self, job_id: &str, key: &str) -> Result<()> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        connection
            .execute(
                "UPDATE upload_jobs SET destination_key=?1 WHERE id=?2",
                params![key, job_id],
            )
            .map_err(connection_error)?;
        Ok(())
    }

    pub fn claim_due_jobs(
        &self,
        destination_id: &str,
        limit: usize,
        max_attempts: u32,
    ) -> Result<Vec<QueuedAsset>> {
        let mut connection = self.connection.lock().map_err(|_| poisoned())?;
        let transaction = connection.transaction().map_err(connection_error)?;
        let now = Utc::now().to_rfc3339();
        transaction
            .execute(
                r#"UPDATE upload_jobs SET status='queued',updated_at=?1
                   WHERE destination_id=?3
                     AND status='failed'
                     AND attempts < ?2
                     AND next_attempt_at IS NOT NULL
                     AND next_attempt_at <= ?1"#,
                params![now, max_attempts as i64, destination_id],
            )
            .map_err(connection_error)?;
        let mut jobs = {
            let mut statement = transaction
                .prepare(&format!(
                    "{JOB_SELECT} WHERE j.status='queued' AND j.destination_id=?2
                     ORDER BY j.created_at LIMIT ?1"
                ))
                .map_err(connection_error)?;
            let rows = statement
                .query_map(params![limit as i64, destination_id], map_job_row)
                .map_err(connection_error)?;
            rows.collect::<std::result::Result<Vec<_>, _>>()
                .map_err(connection_error)?
        };
        for job in &mut jobs {
            job.job.status = UploadJobStatus::Uploading;
            transaction
                .execute(
                    "UPDATE upload_jobs SET status='uploading',updated_at=?1 WHERE id=?2",
                    params![Utc::now().to_rfc3339(), job.job.id],
                )
                .map_err(connection_error)?;
        }
        transaction.commit().map_err(connection_error)?;
        Ok(jobs
            .into_iter()
            .map(|row| QueuedAsset {
                job: row.job,
                asset: row.asset,
                meeting_path: row.folder,
                meeting_uuid: row.zoom_meeting_id,
                started_at: row.started_at,
                topic: row.topic,
            })
            .collect())
    }

    /// Every job for a destination, oldest first.
    pub fn jobs(&self, destination_id: &str) -> Result<Vec<UploadJob>> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        let mut statement = connection
            .prepare(&format!(
                "{JOB_SELECT} WHERE j.destination_id=?1 ORDER BY j.created_at, j.id"
            ))
            .map_err(connection_error)?;
        let rows = statement
            .query_map(params![destination_id], map_job_row)
            .map_err(connection_error)?;
        let rows = rows
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(connection_error)?;
        Ok(rows.into_iter().map(|row| row.job).collect())
    }

    pub fn job_bytes_uploaded(&self, job_id: &str) -> Result<u64> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        let bytes: Option<i64> = connection
            .query_row(
                "SELECT bytes_uploaded FROM upload_jobs WHERE id=?1",
                params![job_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(connection_error)?;
        Ok(bytes.unwrap_or(0).max(0) as u64)
    }

    pub fn job_attempts(&self, job_id: &str) -> Result<u32> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        let attempts: Option<i64> = connection
            .query_row(
                "SELECT attempts FROM upload_jobs WHERE id=?1",
                params![job_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(connection_error)?;
        Ok(attempts.unwrap_or(0).max(0) as u32)
    }

    pub fn set_job_status(&self, job_id: &str, status: UploadJobStatus) -> Result<()> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        connection
            .execute(
                "UPDATE upload_jobs SET status=?1,updated_at=?2 WHERE id=?3",
                params![status.as_str(), Utc::now().to_rfc3339(), job_id],
            )
            .map_err(connection_error)?;
        Ok(())
    }

    pub fn mark_progress(&self, job_id: &str, bytes_uploaded: u64) -> Result<()> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        connection
            .execute(
                "UPDATE upload_jobs SET bytes_uploaded=?1,updated_at=?2 WHERE id=?3",
                params![bytes_uploaded as i64, Utc::now().to_rfc3339(), job_id],
            )
            .map_err(connection_error)?;
        Ok(())
    }

    pub fn mark_verified(&self, job_id: &str, content_hash: &str) -> Result<()> {
        self.mark_verified_with_provider_id(job_id, content_hash, None)
    }

    pub fn mark_verified_with_provider_id(
        &self,
        job_id: &str,
        content_hash: &str,
        provider_file_id: Option<&str>,
    ) -> Result<()> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        connection
            .execute(
                r#"UPDATE upload_jobs
                   SET status='verified',content_hash=?1,provider_file_id=?2,bytes_uploaded=(
                     SELECT size FROM assets WHERE id=upload_jobs.asset_id
                   ),updated_at=?3
                   WHERE id=?4"#,
                params![
                    content_hash,
                    provider_file_id,
                    Utc::now().to_rfc3339(),
                    job_id
                ],
            )
            .map_err(connection_error)?;
        Ok(())
    }

    pub fn mark_manifested(&self, job_id: &str) -> Result<()> {
        self.set_job_status(job_id, UploadJobStatus::Manifested)
    }

    pub fn fail_job(
        &self,
        job_id: &str,
        message: &str,
        retry_in: Option<Duration>,
        bytes_uploaded: u64,
    ) -> Result<()> {
        let next = retry_in.map(|duration| Utc::now() + duration);
        let message = crate::redact::sanitize_message(message);
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        connection
            .execute(
                r#"UPDATE upload_jobs
                   SET status='failed',attempts=attempts+1,
                       last_error=?1,next_attempt_at=?2,bytes_uploaded=?3,updated_at=?4
                   WHERE id=?5"#,
                params![
                    &message,
                    next.map(|value| value.to_rfc3339()),
                    bytes_uploaded as i64,
                    Utc::now().to_rfc3339(),
                    job_id
                ],
            )
            .map_err(connection_error)?;
        Ok(())
    }

    pub fn record_attempt(&self, attempt: AttemptRecord) -> Result<()> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        connection
            .execute(
                r#"INSERT INTO attempts(
                     job_id,status,error_kind,message,bytes_transferred,started_at,finished_at)
                   VALUES(?1,?2,?3,?4,?5,?6,?7)"#,
                params![
                    attempt.job_id,
                    attempt.status,
                    attempt.error_kind,
                    attempt
                        .message
                        .as_deref()
                        .map(crate::redact::sanitize_message),
                    attempt.bytes_transferred as i64,
                    attempt.started_at.to_rfc3339(),
                    attempt.finished_at.map(|value| value.to_rfc3339()),
                ],
            )
            .map_err(connection_error)?;
        connection
            .execute(
                r#"DELETE FROM attempts
                   WHERE job_id=?1 AND id NOT IN (
                     SELECT id FROM attempts WHERE job_id=?1 ORDER BY id DESC LIMIT ?2
                   )"#,
                params![attempt.job_id, MAX_ATTEMPTS_RETAINED_PER_JOB as i64],
            )
            .map_err(connection_error)?;
        Ok(())
    }

    pub fn verified_jobs(&self, destination_id: &str, limit: usize) -> Result<Vec<VerifiedJob>> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        let mut statement = connection
            .prepare(&format!(
                "{JOB_SELECT} WHERE j.status='verified' AND j.destination_id=?1
                 ORDER BY j.created_at LIMIT ?2"
            ))
            .map_err(connection_error)?;
        let rows = statement
            .query_map(params![destination_id, limit as i64], map_job_row)
            .map_err(connection_error)?;
        let rows = rows
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(connection_error)?;
        Ok(rows
            .into_iter()
            .map(|row| VerifiedJob {
                job: row.job,
                asset: row.asset,
                folder: row.folder,
                meeting_uuid: row.zoom_meeting_id,
                started_at: row.started_at,
                topic: row.topic,
            })
            .collect())
    }

    /// Every job for a destination whose metadata was already written (`manifested`) or is
    /// ready to be (`verified`), oldest first. Used to rebuild a deleted `index.json` without
    /// losing meetings that left the verified queue in an earlier run.
    pub fn publishable_jobs(&self, destination_id: &str) -> Result<Vec<VerifiedJob>> {
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        let mut statement = connection
            .prepare(&format!(
                "{JOB_SELECT} WHERE j.status IN ('verified','manifested','uploaded')
                 AND j.destination_id=?1 ORDER BY j.created_at, j.id"
            ))
            .map_err(connection_error)?;
        let rows = statement
            .query_map(params![destination_id], map_job_row)
            .map_err(connection_error)?;
        let rows = rows
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(connection_error)?;
        Ok(rows
            .into_iter()
            .map(|row| VerifiedJob {
                job: row.job,
                asset: row.asset,
                folder: row.folder,
                meeting_uuid: row.zoom_meeting_id,
                started_at: row.started_at,
                topic: row.topic,
            })
            .collect())
    }
}

/// Columns shared by every query that loads a job together with its asset and meeting.
const JOB_SELECT: &str = r#"SELECT
    j.id,j.destination_id,j.asset_id,j.fingerprint,j.status,j.attempts,
    j.bytes_uploaded,j.content_hash,j.provider_file_id,j.last_error,
    j.next_attempt_at,j.created_at,j.updated_at,j.destination_key,
    a.id,a.meeting_id,a.path,a.file_name,a.kind,a.size,a.modified_at,a.fingerprint,a.ready,
    m.folder,m.zoom_meeting_id,m.started_at,m.topic
  FROM upload_jobs j
  JOIN assets a ON a.id=j.asset_id
  JOIN meetings m ON m.id=a.meeting_id"#;

struct JobRow {
    job: UploadJob,
    asset: RecordingAsset,
    folder: PathBuf,
    zoom_meeting_id: Option<String>,
    started_at: Option<chrono::DateTime<Utc>>,
    topic: String,
}

fn parse_time(value: Option<String>) -> Option<chrono::DateTime<Utc>> {
    value
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(&value).ok())
        .map(|value| value.with_timezone(&Utc))
}

fn map_job_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<JobRow> {
    let job = UploadJob {
        id: row.get(0)?,
        destination_id: row.get(1)?,
        asset_id: row.get(2)?,
        fingerprint: row.get(3)?,
        status: parse_status(&row.get::<_, String>(4)?),
        attempts: row.get::<_, i64>(5)? as u32,
        bytes_uploaded: row.get::<_, i64>(6)? as u64,
        content_hash: row.get(7)?,
        provider_file_id: row.get(8)?,
        last_error: row.get(9)?,
        next_attempt_at: parse_time(row.get(10)?),
        created_at: parse_time(Some(row.get(11)?)).unwrap_or_else(Utc::now),
        updated_at: parse_time(Some(row.get(12)?)).unwrap_or_else(Utc::now),
        destination_key: row.get(13)?,
    };
    let asset = RecordingAsset {
        id: row.get(14)?,
        meeting_id: row.get(15)?,
        path: PathBuf::from(row.get::<_, String>(16)?),
        file_name: row.get(17)?,
        kind: parse_kind(&row.get::<_, String>(18)?),
        size: row.get::<_, i64>(19)? as u64,
        modified_at: parse_time(row.get(20)?),
        fingerprint: row.get(21)?,
        ready: row.get::<_, i64>(22)? == 1,
    };
    Ok(JobRow {
        job,
        asset,
        folder: PathBuf::from(row.get::<_, String>(23)?),
        zoom_meeting_id: row.get(24)?,
        started_at: parse_time(row.get(25)?),
        topic: row.get(26)?,
    })
}

/// Create `dir` (and missing parents) owner-only on Unix; existing directories are untouched.
fn create_private_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(dir)?;
    Ok(())
}

/// Make the database file owner-only on Unix, creating it first so it is never briefly
/// readable by others. SQLite gives the `-wal` and `-shm` files the same mode.
fn restrict_file(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        if path.exists() {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        } else {
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .mode(0o600)
                .open(path)?;
        }
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn parse_status(value: &str) -> UploadJobStatus {
    match value {
        "discovered" => UploadJobStatus::Discovered,
        "queued" => UploadJobStatus::Queued,
        "uploading" => UploadJobStatus::Uploading,
        "paused" => UploadJobStatus::Paused,
        "failed" => UploadJobStatus::Failed,
        "verified" => UploadJobStatus::Verified,
        "manifested" | "uploaded" => UploadJobStatus::Manifested,
        _ => UploadJobStatus::Discovered,
    }
}

fn parse_kind(value: &str) -> crate::model::AssetKind {
    match value {
        "video" => crate::model::AssetKind::Video,
        "audio" => crate::model::AssetKind::Audio,
        "transcript" => crate::model::AssetKind::Transcript,
        "chat" => crate::model::AssetKind::Chat,
        "caption" => crate::model::AssetKind::Caption,
        _ => crate::model::AssetKind::Other,
    }
}

fn poisoned() -> CoreError {
    CoreError::Ledger("ledger mutex poisoned".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::MeetingRecord;

    fn asset(meeting_id: &str) -> RecordingAsset {
        RecordingAsset {
            id: uuid::Uuid::new_v4().to_string(),
            meeting_id: meeting_id.to_owned(),
            path: PathBuf::from("/tmp/example.mp4"),
            file_name: "example.mp4".into(),
            kind: crate::model::AssetKind::Video,
            size: 10,
            modified_at: Some(Utc::now()),
            fingerprint: "abcdef".into(),
            ready: true,
        }
    }

    #[test]
    fn enqueues_and_caps_attempts() -> Result<()> {
        let ledger = Ledger::in_memory()?;
        ledger.upsert_destination(&DestinationConfig {
            id: "dest".into(),
            name: "Local".into(),
            kind: "local".into(),
            concurrency: 2,
            config: serde_json::json!({"root": "/tmp"}),
        })?;
        let meeting = MeetingRecord {
            id: uuid::Uuid::new_v4().to_string(),
            meeting_id: Some("123".into()),
            topic: "Test meeting".into(),
            started_at: Some(Utc::now()),
            folder: PathBuf::from("/tmp/meeting"),
            assets: Vec::new(),
        };
        let mut meeting = meeting;
        meeting.assets.push(asset(&meeting.id));
        ledger.record_discovery(&[meeting])?;
        assert_eq!(ledger.enqueue_ready("dest")?, 1);
        let claimed = ledger.claim_due_jobs("dest", 10, 8)?;
        assert_eq!(claimed.len(), 1);
        for _ in 0..60 {
            ledger.record_attempt(AttemptRecord {
                id: 0,
                job_id: claimed[0].job.id.clone(),
                status: "failed".into(),
                error_kind: Some("test".into()),
                message: None,
                bytes_transferred: 1,
                started_at: Utc::now(),
                finished_at: Some(Utc::now()),
            })?;
        }
        let connection = ledger.connection.lock().unwrap();
        let count: i64 = connection
            .query_row("SELECT count(*) FROM attempts", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 50);
        Ok(())
    }

    #[test]
    fn claim_filters_by_destination_and_honors_retry_time() -> Result<()> {
        let ledger = Ledger::in_memory()?;
        for id in ["one", "two"] {
            ledger.upsert_destination(&DestinationConfig {
                id: id.into(),
                name: id.into(),
                kind: "local".into(),
                concurrency: 1,
                config: serde_json::json!({ "root": "/tmp" }),
            })?;
            let mut recording = asset(id);
            recording.path = PathBuf::from(format!("/tmp/{id}.mp4"));
            recording.fingerprint = format!("fingerprint-{id}");
            let meeting = MeetingRecord {
                id: uuid::Uuid::new_v4().to_string(),
                meeting_id: None,
                topic: id.into(),
                started_at: None,
                folder: PathBuf::from(format!("/tmp/{id}")),
                assets: vec![recording],
            };
            ledger.record_discovery(&[meeting])?;
            let expected = if id == "one" { 1 } else { 2 };
            assert_eq!(ledger.enqueue_ready(id)?, expected);
        }

        let first = ledger.claim_due_jobs("one", 10, 8)?;
        assert_eq!(first.len(), 1);
        assert!(first.iter().all(|item| item.job.destination_id == "one"));
        let claimed = ledger.claim_due_jobs("two", 10, 8)?;
        assert_eq!(claimed.len(), 2);
        assert!(claimed.iter().all(|item| item.job.destination_id == "two"));
        let permanent_job = claimed[0].job.id.clone();
        let retry_job = claimed[1].job.id.clone();

        ledger.fail_job(&permanent_job, "permanent", None, 0)?;
        ledger.fail_job(
            &retry_job,
            "transient",
            Some(chrono::Duration::seconds(60)),
            0,
        )?;
        assert!(ledger.claim_due_jobs("two", 10, 8)?.is_empty());

        let due = Utc::now() - chrono::Duration::seconds(1);
        connection_execute(
            &ledger,
            &format!(
                "UPDATE upload_jobs SET next_attempt_at='{}' WHERE id='{}'",
                due.to_rfc3339(),
                retry_job
            ),
        )?;
        let retried = ledger.claim_due_jobs("two", 10, 8)?;
        assert_eq!(retried.len(), 1);
        assert_eq!(retried[0].job.id, retry_job);
        Ok(())
    }

    fn two_asset_meeting(ledger: &Ledger, destination: &str) -> Vec<RecordingAsset> {
        let meeting_id = uuid::Uuid::new_v4().to_string();
        let assets: Vec<RecordingAsset> = ["a", "b"]
            .iter()
            .map(|name| {
                let mut recording = asset(&meeting_id);
                recording.path = PathBuf::from(format!("/tmp/{name}.mp4"));
                recording.fingerprint = format!("fp-{name}");
                recording
            })
            .collect();
        ledger
            .upsert_destination(&DestinationConfig {
                id: destination.into(),
                name: destination.into(),
                kind: "local".into(),
                concurrency: 1,
                config: serde_json::json!({}),
            })
            .unwrap();
        ledger
            .record_discovery(&[MeetingRecord {
                id: meeting_id,
                meeting_id: Some("42".into()),
                topic: "Planning".into(),
                started_at: None,
                folder: PathBuf::from("/tmp/planning"),
                assets: assets.clone(),
            }])
            .unwrap();
        assets
    }

    #[test]
    fn enqueue_assets_queues_only_the_given_ready_assets_once() -> Result<()> {
        let ledger = Ledger::in_memory()?;
        let assets = two_asset_meeting(&ledger, "dest");
        // Only the first asset is selected; the second was discovered but not chosen.
        assert_eq!(ledger.enqueue_assets("dest", &assets[..1])?, 1);
        assert_eq!(
            ledger.enqueue_assets("dest", &assets[..1])?,
            0,
            "no duplicate job"
        );
        let jobs = ledger.jobs("dest")?;
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].fingerprint, "fp-a");
        // A different destination gets its own job for the same asset.
        two_asset_meeting_destination(&ledger, "other");
        assert_eq!(ledger.enqueue_assets("other", &assets[..1])?, 1);
        assert_eq!(ledger.jobs("dest")?.len(), 1);
        Ok(())
    }

    fn two_asset_meeting_destination(ledger: &Ledger, id: &str) {
        ledger
            .upsert_destination(&DestinationConfig {
                id: id.into(),
                name: id.into(),
                kind: "local".into(),
                concurrency: 1,
                config: serde_json::json!({}),
            })
            .unwrap();
    }

    #[test]
    fn claiming_never_takes_over_jobs_that_are_already_uploading() -> Result<()> {
        let ledger = Ledger::in_memory()?;
        let assets = two_asset_meeting(&ledger, "dest");
        ledger.enqueue_assets("dest", &assets)?;
        assert_eq!(ledger.claim_due_jobs("dest", 10, 8)?.len(), 2);
        // Both are now in flight; a second claim (as a concurrent worker would make) is empty.
        assert!(ledger.claim_due_jobs("dest", 10, 8)?.is_empty());
        Ok(())
    }

    #[test]
    fn recover_interrupted_requeues_uploading_and_paused_jobs_per_destination() -> Result<()> {
        let ledger = Ledger::in_memory()?;
        let assets = two_asset_meeting(&ledger, "dest");
        two_asset_meeting_destination(&ledger, "other");
        ledger.enqueue_assets("dest", &assets)?;
        ledger.enqueue_assets("other", &assets)?;
        let claimed = ledger.claim_due_jobs("dest", 10, 8)?;
        ledger.set_job_status(&claimed[1].job.id, UploadJobStatus::Paused)?;
        ledger.claim_due_jobs("other", 10, 8)?;

        // A job touched moments ago is not stale yet.
        assert_eq!(ledger.recover_interrupted("dest", Duration::hours(1))?, 0);
        assert_eq!(ledger.recover_interrupted("dest", Duration::zero())?, 2);
        // The other destination's in-flight jobs were left alone.
        assert!(ledger.claim_due_jobs("other", 10, 8)?.is_empty());
        assert_eq!(ledger.claim_due_jobs("dest", 10, 8)?.len(), 2);
        Ok(())
    }

    #[test]
    fn next_retry_at_reports_only_jobs_that_can_still_retry() -> Result<()> {
        let ledger = Ledger::in_memory()?;
        let assets = two_asset_meeting(&ledger, "dest");
        ledger.enqueue_assets("dest", &assets)?;
        let claimed = ledger.claim_due_jobs("dest", 10, 8)?;
        assert!(ledger.next_retry_at("dest", 8)?.is_none());
        ledger.fail_job(&claimed[0].job.id, "permanent", None, 0)?;
        assert!(ledger.next_retry_at("dest", 8)?.is_none());
        ledger.fail_job(&claimed[1].job.id, "later", Some(Duration::seconds(90)), 0)?;
        let at = ledger.next_retry_at("dest", 8)?.unwrap();
        assert!(at > Utc::now() + Duration::seconds(60));
        // Once the attempt budget is spent the job no longer counts as pending.
        assert!(ledger.next_retry_at("dest", 1)?.is_none());
        Ok(())
    }

    #[test]
    fn destination_key_and_topic_round_trip() -> Result<()> {
        let ledger = Ledger::in_memory()?;
        let assets = two_asset_meeting(&ledger, "dest");
        ledger.enqueue_assets("dest", &assets[..1])?;
        let claimed = ledger.claim_due_jobs("dest", 10, 8)?;
        assert_eq!(claimed[0].topic, "Planning");
        assert!(claimed[0].job.destination_key.is_none());
        ledger.set_destination_key(&claimed[0].job.id, "2026/12/05/42-abc.mp4")?;
        ledger.mark_verified(&claimed[0].job.id, "hash")?;
        let verified = ledger.verified_jobs("dest", 10)?;
        assert_eq!(verified[0].topic, "Planning");
        assert_eq!(
            verified[0].job.destination_key.as_deref(),
            Some("2026/12/05/42-abc.mp4")
        );
        Ok(())
    }

    #[test]
    fn ledger_created_before_destination_keys_is_upgraded_in_place() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("ledger.sqlite3");
        {
            // The job table as it was before `destination_key` existed.
            let connection = Connection::open(&path).unwrap();
            connection
                .execute_batch(
                    r#"CREATE TABLE upload_jobs (
                         id TEXT PRIMARY KEY, destination_id TEXT NOT NULL, asset_id TEXT NOT NULL,
                         fingerprint TEXT NOT NULL, status TEXT NOT NULL,
                         attempts INTEGER NOT NULL DEFAULT 0, bytes_uploaded INTEGER NOT NULL DEFAULT 0,
                         content_hash TEXT, provider_file_id TEXT, last_error TEXT, next_attempt_at TEXT,
                         created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
                         UNIQUE(destination_id, fingerprint));
                       INSERT INTO upload_jobs VALUES
                         ('old','d','a','fp','manifested',1,5,'h',NULL,NULL,NULL,'t','t');"#,
                )
                .unwrap();
        }
        let ledger = Ledger::open(&path).unwrap();
        ledger.set_destination_key("old", "k").unwrap();
        let connection = ledger.connection.lock().unwrap();
        let key: String = connection
            .query_row(
                "SELECT destination_key FROM upload_jobs WHERE id='old'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(key, "k");
        drop(connection);
        // Reopening an already upgraded ledger must not try to add the column again.
        drop(ledger);
        Ledger::open(&path).unwrap();
    }

    #[test]
    fn open_waits_for_locks_instead_of_failing_immediately() {
        let directory = tempfile::tempdir().unwrap();
        let ledger = Ledger::open(directory.path().join("ledger.sqlite3")).unwrap();
        let connection = ledger.connection.lock().unwrap();
        let timeout: i64 = connection
            .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
            .unwrap();
        assert_eq!(timeout, (BUSY_TIMEOUT_SECONDS * 1000) as i64);
    }

    fn connection_execute(ledger: &Ledger, sql: &str) -> Result<()> {
        let connection = ledger.connection.lock().unwrap();
        connection.execute(sql, [])?;
        Ok(())
    }

    #[test]
    fn secrets_are_never_written_to_the_ledger_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("ledger.sqlite3");
        let ledger = Ledger::open(&path).unwrap();
        let destination = DestinationConfig {
            id: "d".into(),
            name: "Direct credentials".into(),
            kind: "s3".into(),
            concurrency: 2,
            config: serde_json::json!({
                "bucket": "recordings",
                "access_key_id": "AKIDVISIBLE",
                "secret_access_key": "super-secret-value",
                "session_token": "session-token-value",
                "client_secret": {"$secret": "ZoomLocalUploader/d/client_secret"},
            }),
        };
        ledger.upsert_destination(&destination).unwrap();
        let stored = ledger.destinations().unwrap().remove(0).3;
        assert_eq!(stored["bucket"], "recordings");
        assert_eq!(stored["access_key_id"], "AKIDVISIBLE");
        assert_eq!(stored["secret_access_key"], "<redacted>");
        assert_eq!(
            stored["client_secret"]["$secret"],
            "ZoomLocalUploader/d/client_secret"
        );
        // Not even in the raw bytes of the database or its write-ahead log.
        drop(ledger);
        for entry in std::fs::read_dir(directory.path()).unwrap().flatten() {
            let bytes = std::fs::read(entry.path()).unwrap();
            for secret in ["super-secret-value", "session-token-value"] {
                assert!(
                    !bytes
                        .windows(secret.len())
                        .any(|window| window == secret.as_bytes()),
                    "{secret} found in {:?}",
                    entry.path()
                );
            }
        }
    }

    #[test]
    fn debug_output_of_a_destination_hides_secrets() {
        let destination = DestinationConfig {
            id: "d".into(),
            name: "n".into(),
            kind: "s3".into(),
            concurrency: 1,
            config: serde_json::json!({"secret_access_key": "super-secret-value", "bucket": "b"}),
        };
        let shown = format!("{destination:?}");
        assert!(
            shown.contains("bucket") && !shown.contains("super-secret-value"),
            "{shown}"
        );
    }

    #[test]
    fn stored_errors_and_attempt_messages_are_sanitized() -> Result<()> {
        let ledger = Ledger::in_memory()?;
        let assets = two_asset_meeting(&ledger, "dest");
        ledger.enqueue_assets("dest", &assets[..1])?;
        let job = ledger.claim_due_jobs("dest", 1, 8)?.remove(0).job;
        let leaky = "PUT https://up.example.com/session?upload_id=SESSIONTOKEN failed: \
                     {\"access_token\":\"LEAKEDTOKEN\"} Bearer abc.def.ghi";
        ledger.fail_job(&job.id, leaky, None, 0)?;
        ledger.record_attempt(AttemptRecord {
            id: 0,
            job_id: job.id.clone(),
            status: "failed".into(),
            error_kind: Some("destination".into()),
            message: Some(leaky.into()),
            bytes_transferred: 0,
            started_at: Utc::now(),
            finished_at: None,
        })?;
        let connection = ledger.connection.lock().unwrap();
        let last_error: String = connection
            .query_row(
                "SELECT last_error FROM upload_jobs WHERE id=?1",
                params![job.id],
                |r| r.get(0),
            )
            .unwrap();
        let message: String = connection
            .query_row(
                "SELECT message FROM attempts WHERE job_id=?1",
                params![job.id],
                |r| r.get(0),
            )
            .unwrap();
        for text in [last_error, message] {
            for leaked in ["SESSIONTOKEN", "LEAKEDTOKEN", "abc.def.ghi"] {
                assert!(!text.contains(leaked), "{leaked} leaked: {text}");
            }
            assert!(text.contains("up.example.com/session"));
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn ledger_directory_and_file_are_private_on_unix() {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        let root = tempfile::tempdir().unwrap();

        // A directory the ledger creates is owner-only, and so is the database.
        let created = root.path().join("data/uploader");
        let path = created.join("ledger.sqlite3");
        drop(Ledger::open(&path).unwrap());
        assert_eq!(mode(&created), 0o700);
        assert_eq!(mode(&path), 0o600);
        for sidecar in ["ledger.sqlite3-wal", "ledger.sqlite3-shm"] {
            let sidecar = created.join(sidecar);
            if sidecar.exists() {
                assert_eq!(mode(&sidecar) & 0o077, 0, "{sidecar:?}");
            }
        }

        // A loose existing file is tightened...
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        drop(Ledger::open(&path).unwrap());
        assert_eq!(mode(&path), 0o600);

        // ...but a directory that already existed is never chmodded.
        let shared = root.path().join("shared");
        std::fs::create_dir(&shared).unwrap();
        std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();
        drop(Ledger::open(shared.join("ledger.sqlite3")).unwrap());
        assert_eq!(mode(&shared), 0o755);
    }
}
