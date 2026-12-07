use chrono::{Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::model::{RecordingAsset, UploadJob, UploadJobStatus};
use crate::{CoreError, Result};

pub const MAX_ATTEMPTS_RETAINED_PER_JOB: usize = 50;

#[derive(Debug, Clone, Serialize, Deserialize)]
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

#[derive(Debug, Clone)]
pub struct QueuedAsset {
    pub job: UploadJob,
    pub asset: RecordingAsset,
    pub meeting_path: PathBuf,
    pub meeting_uuid: Option<String>,
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Clone)]
pub struct VerifiedJob {
    pub job: UploadJob,
    pub asset: RecordingAsset,
    pub folder: PathBuf,
    pub meeting_uuid: Option<String>,
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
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
}

fn connection_error(error: rusqlite::Error) -> CoreError {
    CoreError::Ledger(error.to_string())
}

impl Ledger {
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let connection = Connection::open(path).map_err(connection_error)?;
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(connection_error)?;
        connection
            .pragma_update(None, "foreign_keys", "ON")
            .map_err(connection_error)?;
        let ledger = Self {
            connection: Mutex::new(connection),
        };
        ledger.migrate()?;
        Ok(ledger)
    }

    pub fn in_memory() -> Result<Self> {
        let connection = Connection::open_in_memory().map_err(connection_error)?;
        connection
            .pragma_update(None, "foreign_keys", "ON")
            .map_err(connection_error)?;
        let ledger = Self {
            connection: Mutex::new(connection),
        };
        ledger.migrate()?;
        Ok(ledger)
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
                    destination.config.to_string(),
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
                "UPDATE upload_jobs SET status='queued',updated_at=?1
                 WHERE destination_id=?2 AND status='uploading'",
                params![now, destination_id],
            )
            .map_err(connection_error)?;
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
        struct RawJob(
            UploadJob,
            RecordingAsset,
            String,
            Option<String>,
            Option<String>,
        );
        let mut jobs = {
            let mut statement = transaction
                .prepare(
                    r#"SELECT
                     j.id,j.destination_id,j.asset_id,j.fingerprint,j.status,j.attempts,
                     j.bytes_uploaded,j.content_hash,j.provider_file_id,j.last_error,
                     j.next_attempt_at,j.created_at,j.updated_at,
                     a.id,a.meeting_id,a.path,a.file_name,a.kind,a.size,a.modified_at,a.fingerprint,a.ready,
                     m.folder,m.zoom_meeting_id,m.started_at
                   FROM upload_jobs j
                   JOIN assets a ON a.id=j.asset_id
                   JOIN meetings m ON m.id=a.meeting_id
                   WHERE j.status='queued' AND j.destination_id=?2
                   ORDER BY j.created_at
                    LIMIT ?1"#,
                )
                .map_err(connection_error)?;
            let rows = statement
                .query_map(params![limit as i64, destination_id], |row| {
                    let next_attempt: Option<String> = row.get(10)?;
                    Ok(RawJob(
                        UploadJob {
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
                            next_attempt_at: next_attempt
                                .and_then(|value| chrono::DateTime::parse_from_rfc3339(&value).ok())
                                .map(|value| value.with_timezone(&Utc)),
                            created_at: chrono::DateTime::parse_from_rfc3339(
                                &row.get::<_, String>(11)?,
                            )
                            .map_err(|error| {
                                rusqlite::Error::InvalidParameterName(error.to_string())
                            })?
                            .with_timezone(&Utc),
                            updated_at: chrono::DateTime::parse_from_rfc3339(
                                &row.get::<_, String>(12)?,
                            )
                            .map_err(|error| {
                                rusqlite::Error::InvalidParameterName(error.to_string())
                            })?
                            .with_timezone(&Utc),
                        },
                        RecordingAsset {
                            id: row.get(13)?,
                            meeting_id: row.get(14)?,
                            path: PathBuf::from(row.get::<_, String>(15)?),
                            file_name: row.get(16)?,
                            kind: parse_kind(&row.get::<_, String>(17)?),
                            size: row.get::<_, i64>(18)? as u64,
                            modified_at: row
                                .get::<_, Option<String>>(19)?
                                .and_then(|value| chrono::DateTime::parse_from_rfc3339(&value).ok())
                                .map(|value| value.with_timezone(&Utc)),
                            fingerprint: row.get(20)?,
                            ready: row.get::<_, i64>(21)? == 1,
                        },
                        row.get::<_, String>(22)?,
                        row.get(23)?,
                        row.get(24)?,
                    ))
                })
                .map_err(connection_error)?;
            rows.collect::<std::result::Result<Vec<_>, _>>()
                .map_err(connection_error)?
        };
        for job in &mut jobs {
            job.0.status = UploadJobStatus::Uploading;
            transaction
                .execute(
                    "UPDATE upload_jobs SET status='uploading',updated_at=?1 WHERE id=?2",
                    params![Utc::now().to_rfc3339(), job.0.id],
                )
                .map_err(connection_error)?;
        }
        transaction.commit().map_err(connection_error)?;
        Ok(jobs
            .into_iter()
            .map(
                |RawJob(job, asset, meeting_path, meeting_uuid, started_at)| {
                    let started_at = started_at
                        .and_then(|value| chrono::DateTime::parse_from_rfc3339(&value).ok())
                        .map(|value| value.with_timezone(&Utc));
                    QueuedAsset {
                        job,
                        asset,
                        meeting_path: PathBuf::from(meeting_path),
                        meeting_uuid,
                        started_at,
                    }
                },
            )
            .collect())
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
        let connection = self.connection.lock().map_err(|_| poisoned())?;
        connection
            .execute(
                r#"UPDATE upload_jobs
                   SET status='failed',attempts=attempts+1,
                       last_error=?1,next_attempt_at=?2,bytes_uploaded=?3,updated_at=?4
                   WHERE id=?5"#,
                params![
                    message,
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
                    attempt.message,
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
            .prepare(
                r#"SELECT j.id,j.destination_id,j.asset_id,j.fingerprint,j.status,j.attempts,
                          j.bytes_uploaded,j.content_hash,j.provider_file_id,j.last_error,
                          j.next_attempt_at,j.created_at,j.updated_at,
                          a.id,a.meeting_id,a.path,a.file_name,a.kind,a.size,a.modified_at,a.fingerprint,a.ready,
                          m.folder,m.zoom_meeting_id,m.started_at
                   FROM upload_jobs j
                   JOIN assets a ON a.id=j.asset_id
                   JOIN meetings m ON m.id=a.meeting_id
                   WHERE j.status='verified' AND j.destination_id=?1
                   LIMIT ?2"#,
            )
            .map_err(connection_error)?;
        let rows = statement
            .query_map(params![destination_id, limit as i64], |row| {
                let next_attempt: Option<String> = row.get(10)?;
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
                    next_attempt_at: next_attempt
                        .and_then(|value| chrono::DateTime::parse_from_rfc3339(&value).ok())
                        .map(|value| value.with_timezone(&Utc)),
                    created_at: chrono::DateTime::parse_from_rfc3339(&row.get::<_, String>(11)?)
                        .unwrap_or_else(|_| Utc::now().into())
                        .with_timezone(&Utc),
                    updated_at: chrono::DateTime::parse_from_rfc3339(&row.get::<_, String>(12)?)
                        .unwrap_or_else(|_| Utc::now().into())
                        .with_timezone(&Utc),
                };
                let asset = RecordingAsset {
                    id: row.get(13)?,
                    meeting_id: row.get(14)?,
                    path: PathBuf::from(row.get::<_, String>(15)?),
                    file_name: row.get(16)?,
                    kind: parse_kind(&row.get::<_, String>(17)?),
                    size: row.get::<_, i64>(18)? as u64,
                    modified_at: row
                        .get::<_, Option<String>>(19)?
                        .and_then(|value| chrono::DateTime::parse_from_rfc3339(&value).ok())
                        .map(|value| value.with_timezone(&Utc)),
                    fingerprint: row.get(20)?,
                    ready: row.get::<_, i64>(21)? == 1,
                };
                let meeting_uuid: Option<String> = row.get(23)?;
                let started_at: Option<String> = row.get(24)?;
                Ok(VerifiedJob {
                    job,
                    asset,
                    folder: PathBuf::from(row.get::<_, String>(22)?),
                    meeting_uuid,
                    started_at: started_at
                        .and_then(|value| chrono::DateTime::parse_from_rfc3339(&value).ok())
                        .map(|value| value.with_timezone(&Utc)),
                })
            })
            .map_err(connection_error)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(connection_error)
    }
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

    fn connection_execute(ledger: &Ledger, sql: &str) -> Result<()> {
        let connection = ledger.connection.lock().unwrap();
        connection.execute(sql, [])?;
        Ok(())
    }
}
