use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssetKind {
    Video,
    Audio,
    Transcript,
    Chat,
    Caption,
    Other,
}

impl AssetKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Video => "video",
            Self::Audio => "audio",
            Self::Transcript => "transcript",
            Self::Chat => "chat",
            Self::Caption => "caption",
            Self::Other => "other",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeetingRecord {
    pub id: String,
    pub meeting_id: Option<String>,
    pub topic: String,
    pub started_at: Option<DateTime<Utc>>,
    pub folder: PathBuf,
    pub assets: Vec<RecordingAsset>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordingAsset {
    pub id: String,
    pub meeting_id: String,
    pub path: PathBuf,
    pub file_name: String,
    pub kind: AssetKind,
    pub size: u64,
    pub modified_at: Option<DateTime<Utc>>,
    pub fingerprint: String,
    pub ready: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadJobStatus {
    Discovered,
    Queued,
    Uploading,
    Paused,
    Failed,
    Verified,
    Manifested,
}

impl UploadJobStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Discovered => "discovered",
            Self::Queued => "queued",
            Self::Uploading => "uploading",
            Self::Paused => "paused",
            Self::Failed => "failed",
            Self::Verified => "verified",
            Self::Manifested => "manifested",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadJob {
    pub id: String,
    pub destination_id: String,
    pub asset_id: String,
    pub fingerprint: String,
    pub status: UploadJobStatus,
    pub attempts: u32,
    pub bytes_uploaded: u64,
    pub content_hash: Option<String>,
    pub provider_file_id: Option<String>,
    /// Remote key the bytes were written to, fixed when the upload first starts.
    #[serde(default)]
    pub destination_key: Option<String>,
    pub last_error: Option<String>,
    pub next_attempt_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}
