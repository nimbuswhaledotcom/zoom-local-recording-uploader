use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const SCHEMA_VERSION: i64 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FileRecord {
    pub source_file_id: String,
    #[serde(rename = "file_type")]
    pub file_type: String,
    pub extension: String,
    pub relative_path: String,
    pub destination_key: String,
    #[serde(default)]
    pub provider_file_id: Option<String>,
    pub size_bytes: u64,
    pub sha256: String,
    pub status: String,
    pub exported_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MeetingManifest {
    pub schema_version: i64,
    pub meeting_uuid: String,
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub start_time: Option<String>,
    #[serde(default)]
    pub end_time: Option<String>,
    #[serde(default)]
    pub duration_minutes: Option<i64>,
    pub updated_at: String,
    pub files: Vec<FileRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct IndexedMeeting {
    pub meeting_uuid: String,
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub start_time: Option<String>,
    #[serde(default)]
    pub end_time: Option<String>,
    #[serde(default)]
    pub duration_minutes: Option<i64>,
    pub manifest_path: String,
    pub files: Vec<FileRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MonthlyIndex {
    pub schema_version: i64,
    #[serde(default)]
    pub month: Option<String>,
    pub updated_at: String,
    pub meetings: Vec<IndexedMeeting>,
}

pub fn safe_path_part(value: &str, fallback: &str) -> String {
    let cleaned: String = value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-') {
                character
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches('-');
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        fallback.to_owned()
    } else {
        trimmed.chars().take(120).collect()
    }
}

pub fn date_parts(
    value: Option<DateTime<Utc>>,
    fallback: DateTime<Utc>,
) -> (String, String, String, String) {
    let date = value.unwrap_or(fallback);
    let year = date.format("%Y").to_string();
    let month = date.format("%m").to_string();
    let day = date.format("%d").to_string();
    let month_key = format!("{year}-{month}");
    (year, month, day, month_key)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataPaths {
    pub month: String,
    pub index_path: String,
    pub manifest_path: String,
}

pub fn metadata_paths(
    meeting_id: &str,
    start_time: Option<DateTime<Utc>>,
    fallback: DateTime<Utc>,
) -> MetadataPaths {
    let (year, month, day, month_key) = date_parts(start_time, fallback);
    let safe_id = safe_path_part(meeting_id, "meeting");
    MetadataPaths {
        month: month_key,
        index_path: "index.json".to_owned(),
        manifest_path: format!("{year}/{month}/{day}/{safe_id}.json"),
    }
}

pub fn media_path(
    meeting_id: &str,
    file_id: &str,
    extension: &str,
    start_time: Option<DateTime<Utc>>,
    fallback: DateTime<Utc>,
) -> String {
    let (year, month, day, _) = date_parts(start_time, fallback);
    let extension = extension.trim_start_matches('.');
    format!(
        "{year}/{month}/{day}/{}-{}.{}",
        safe_path_part(meeting_id, "meeting"),
        safe_path_part(file_id, "asset"),
        safe_path_part(extension, "bin")
    )
}

pub fn merge_file(existing: Option<FileRecord>, next: FileRecord) -> FileRecord {
    match existing {
        Some(mut current) => {
            current.extension = next.extension;
            current.relative_path = next.relative_path;
            current.destination_key = next.destination_key;
            current.provider_file_id = next.provider_file_id.or(current.provider_file_id);
            current.size_bytes = next.size_bytes;
            current.sha256 = next.sha256;
            current.status = next.status;
            current.exported_at = next.exported_at;
            current
        }
        None => next,
    }
}

pub fn merge_manifest(
    existing: Option<MeetingManifest>,
    record: MeetingManifest,
) -> MeetingManifest {
    let mut manifest = existing.unwrap_or(MeetingManifest {
        schema_version: SCHEMA_VERSION,
        meeting_uuid: record.meeting_uuid.clone(),
        topic: None,
        start_time: None,
        end_time: None,
        duration_minutes: None,
        updated_at: record.updated_at.clone(),
        files: Vec::new(),
    });
    manifest.schema_version = SCHEMA_VERSION;
    manifest.meeting_uuid = record.meeting_uuid;
    manifest.topic = record.topic.or(manifest.topic);
    manifest.start_time = record.start_time.or(manifest.start_time);
    manifest.end_time = record.end_time.or(manifest.end_time);
    manifest.duration_minutes = record.duration_minutes.or(manifest.duration_minutes);
    manifest.updated_at = record.updated_at;
    for file in record.files {
        let position = manifest
            .files
            .iter()
            .position(|current| current.source_file_id == file.source_file_id);
        match position {
            Some(index) => {
                let current = manifest.files.remove(index);
                let merged = merge_file(Some(current), file);
                manifest.files.insert(index, merged);
            }
            None => manifest.files.push(file),
        }
    }
    manifest
        .files
        .sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    manifest
}

pub fn merge_monthly_index(
    existing: Option<MonthlyIndex>,
    meeting: IndexedMeeting,
    month: String,
    updated_at: String,
) -> MonthlyIndex {
    let mut index = existing.unwrap_or(
        MeetingIndexEmpty {
            month: month.clone(),
            updated_at: updated_at.clone(),
        }
        .into_index(),
    );
    index.schema_version = SCHEMA_VERSION;
    index.month = Some(month);
    index.updated_at = updated_at;
    let position = index
        .meetings
        .iter()
        .position(|current| current.meeting_uuid == meeting.meeting_uuid);
    match position {
        Some(indexed) => {
            let current = index.meetings.get(indexed).cloned().unwrap();
            let mut merged = current;
            merged.topic = meeting.topic.or(merged.topic);
            merged.start_time = meeting.start_time.or(merged.start_time);
            merged.end_time = meeting.end_time.or(merged.end_time);
            merged.duration_minutes = meeting.duration_minutes.or(merged.duration_minutes);
            merged.manifest_path = meeting.manifest_path;
            for file in meeting.files {
                let file_index = merged
                    .files
                    .iter()
                    .position(|current| current.source_file_id == file.source_file_id);
                let merged_file = match file_index {
                    Some(file_index) => {
                        let current = merged.files.remove(file_index);
                        merge_file(Some(current), file)
                    }
                    None => file,
                };
                merged
                    .files
                    .insert(file_index.unwrap_or(merged.files.len()), merged_file);
            }

            merged
                .files
                .sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
            index.meetings[indexed] = merged;
        }
        None => index.meetings.push(meeting),
    }
    index.meetings.sort_by(|left, right| {
        left.start_time
            .cmp(&right.start_time)
            .then_with(|| left.meeting_uuid.cmp(&right.meeting_uuid))
    });
    index
}

pub fn serialize_document<T: serde::Serialize>(value: &T) -> String {
    let mut document = serde_json::to_string_pretty(value).unwrap_or_else(|_| "{}".to_owned());
    document.push('\n');
    document
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

pub const DESTINATION_README: &str = r#"# Zoom recording archive

This folder is managed by Zoom Local Recording Uploader.

## Layout

```text
YYYY/MM/DD/<meeting-id>-<asset-id>.<ext>
YYYY/MM/DD/<meeting-id>.json
index.json
README.md
```

The root `index.json` is organized by meeting UTC start month. The dated meeting JSON is
idempotent by stable source asset ID and records the relative path, provider object ID,
size, SHA-256, source file type, and completed status.

Use `source_file_id` and `sha256` for duplicate-safe imports. Treat a file as complete only
when its record status is `completed`.
"#;

struct MeetingIndexEmpty {
    month: String,
    updated_at: String,
}

impl MeetingIndexEmpty {
    fn into_index(self) -> MonthlyIndex {
        MonthlyIndex {
            schema_version: SCHEMA_VERSION,
            month: Some(self.month),
            updated_at: self.updated_at,
            meetings: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn paths_are_stable_and_safe() {
        let time = Utc.with_ymd_and_hms(2026, 12, 5, 1, 2, 3).unwrap();
        let paths = metadata_paths("meeting/odd id", Some(time), time);
        assert_eq!(paths.index_path, "index.json");
        assert_eq!(paths.manifest_path, "2026/12/05/meeting-odd-id.json");
        assert_eq!(safe_path_part("..", "meeting"), "meeting");
        assert_eq!(safe_path_part(".", "asset"), "asset");
    }
}
