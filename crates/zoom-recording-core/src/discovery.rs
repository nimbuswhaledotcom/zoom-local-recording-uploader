use chrono::{NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Utc};
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use walkdir::WalkDir;

use crate::model::{AssetKind, MeetingRecord, RecordingAsset};
use crate::Result;

/// Data-driven artifacts meaning a recording is still being written or converted.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveryConfig {
    #[serde(default = "default_roots")]
    pub roots: Vec<PathBuf>,
    #[serde(default = "default_artifact_patterns")]
    pub artifact_patterns: Vec<String>,
    #[serde(default = "default_stability_seconds")]
    pub stability_seconds: u64,
    #[serde(default = "default_max_depth")]
    pub max_depth: usize,
}

fn default_artifact_patterns() -> Vec<String> {
    vec![
        r"\.tmp$".to_owned(),
        r"\.temp$".to_owned(),
        r"\.part$".to_owned(),
        r"\.partial$".to_owned(),
        r"\.download$".to_owned(),
        r"\.crdownload$".to_owned(),
        r"\.zoom".to_owned(),
        r"(?i)lock$".to_owned(),
    ]
}

fn default_stability_seconds() -> u64 {
    15
}

fn default_max_depth() -> usize {
    5
}

impl Default for DiscoveryConfig {
    fn default() -> Self {
        Self {
            roots: default_roots(),
            artifact_patterns: default_artifact_patterns(),
            stability_seconds: default_stability_seconds(),
            max_depth: default_max_depth(),
        }
    }
}

pub fn default_roots() -> Vec<PathBuf> {
    std::env::var("USERPROFILE")
        .or_else(|_| std::env::var("HOME"))
        .map(|home| PathBuf::from(home).join("Documents").join("Zoom"))
        .into_iter()
        .collect::<Vec<_>>()
}

#[derive(Debug)]
struct ParsedFolder {
    meeting_id: Option<String>,
    topic: String,
    started_at: Option<chrono::DateTime<chrono::Utc>>,
}

fn parse_folder(name: &str) -> Option<ParsedFolder> {
    let pattern = Regex::new(
        r"^(?P<y>\d{4})-(?P<m>\d{2})-(?P<d>\d{2})[ T](?P<h>\d{1,2})\.(?P<minute>\d{2})(?:\.(?P<second>\d{2}))?\s*(?P<rest>.*)$",
    )
    .ok()?;
    let captures = pattern.captures(name)?;
    let date = NaiveDate::from_ymd_opt(
        captures["y"].parse().ok()?,
        captures["m"].parse().ok()?,
        captures["d"].parse().ok()?,
    )?;
    let time = NaiveTime::from_hms_opt(
        captures["h"].parse().unwrap_or(0),
        captures["minute"].parse().unwrap_or(0),
        captures
            .name("second")
            .and_then(|value| value.as_str().parse().ok())
            .unwrap_or(0),
    )?;
    let naive = NaiveDateTime::new(date, time);
    let rest = captures["rest"].trim();
    let words: Vec<&str> = rest.split_whitespace().collect();
    let mut meeting_id = None;
    if let Some(last) = words.last() {
        if last.len() >= 8 && last.chars().all(|character| character.is_ascii_digit()) {
            meeting_id = Some((*last).to_owned());
        }
    }
    let topic_words = if meeting_id.is_some() && words.len() > 1 {
        &words[..words.len() - 1]
    } else {
        &words[..]
    };
    let topic = if topic_words.is_empty() {
        "Zoom recording".to_owned()
    } else {
        topic_words.join(" ")
    };
    Some(ParsedFolder {
        meeting_id,
        topic,
        started_at: Some(Utc.from_utc_datetime(&naive)),
    })
}

fn classify(path: &Path) -> AssetKind {
    let extension = path
        .extension()
        .and_then(|value| value.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let name = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    match extension.as_str() {
        "mp4" | "mov" | "m4v" | "webm" | "mkv" | "avi" => AssetKind::Video,
        "m4a" | "mp3" | "wav" | "aac" | "ogg" => AssetKind::Audio,
        "txt" if name.contains("chat") => AssetKind::Chat,
        "vtt" | "srt" | "cc" => AssetKind::Caption,
        "txt" => AssetKind::Transcript,
        _ => AssetKind::Other,
    }
}

fn stable_fingerprint(path: &Path, size: u64, modified_seconds: i64) -> String {
    let mut hasher = Sha256::new();
    hasher.update(path.to_string_lossy().as_bytes());
    hasher.update(b"|");
    hasher.update(size.to_le_bytes());
    hasher.update(b"|");
    hasher.update(modified_seconds.to_le_bytes());
    hex::encode(hasher.finalize())
}

fn compile_patterns(patterns: &[String]) -> Result<Vec<Regex>> {
    patterns
        .iter()
        .map(|pattern| Ok(Regex::new(pattern)?))
        .collect()
}

fn has_active_artifact(folder: &Path, patterns: &[Regex]) -> bool {
    let Ok(entries) = std::fs::read_dir(folder) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let name = entry.file_name().to_string_lossy().to_string();
        patterns.iter().any(|pattern| pattern.is_match(&name))
    })
}

pub fn discover_recordings(config: &DiscoveryConfig) -> Result<Vec<MeetingRecord>> {
    let patterns = compile_patterns(&config.artifact_patterns)?;
    let now = Utc::now();
    let mut meetings: Vec<MeetingRecord> = Vec::new();
    let mut seen_folders: HashSet<PathBuf> = HashSet::new();

    for root in &config.roots {
        if !root.exists() {
            continue;
        }
        for entry in WalkDir::new(root)
            .max_depth(config.max_depth)
            .into_iter()
            .filter_map(Result::ok)
        {
            if !entry.file_type().is_dir() {
                continue;
            }
            let folder_name = entry.file_name().to_string_lossy();
            let Some(parsed) = parse_folder(&folder_name) else {
                continue;
            };
            let folder = entry.into_path();
            if !seen_folders.insert(folder.clone()) {
                continue;
            }
            let active = has_active_artifact(&folder, &patterns);
            let internal_id = uuid::Uuid::new_v4().to_string();
            meetings.push(MeetingRecord {
                id: internal_id.clone(),
                meeting_id: parsed.meeting_id,
                topic: parsed.topic,
                started_at: parsed.started_at,
                folder: folder.clone(),
                assets: Vec::new(),
            });

            let entries = match std::fs::read_dir(&folder) {
                Ok(entries) => entries,
                Err(_) => continue,
            };
            for file in entries.flatten() {
                let path = file.path();
                if !path.is_file() {
                    continue;
                }
                let Ok(metadata) = std::fs::metadata(&path) else {
                    continue;
                };
                let modified = metadata.modified().ok().map(chrono::DateTime::<Utc>::from);
                let modified_seconds = modified.map(|value| value.timestamp()).unwrap_or_default();
                let age_seconds = now
                    .signed_duration_since(modified.unwrap_or(now))
                    .num_seconds()
                    .max(0) as u64;
                let fingerprint = stable_fingerprint(&path, metadata.len(), modified_seconds);
                meetings.last_mut().unwrap().assets.push(RecordingAsset {
                    id: uuid::Uuid::new_v4().to_string(),
                    meeting_id: internal_id.clone(),
                    path: path.clone(),
                    file_name: file.file_name().to_string_lossy().to_string(),
                    kind: classify(&path),
                    size: metadata.len(),
                    modified_at: modified,
                    fingerprint,
                    ready: age_seconds >= config.stability_seconds && !active,
                });
            }
        }
    }

    meetings.sort_by_key(|meeting| meeting.started_at.unwrap_or(now));
    Ok(meetings)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_zoom_folder_names() {
        let parsed = parse_folder("2026-12-05 09.30.00 Product sync 1234567890").unwrap();
        assert_eq!(parsed.topic, "Product sync");
        assert_eq!(parsed.meeting_id.as_deref(), Some("1234567890"));
        assert!(parsed.started_at.is_some());
    }

    #[test]
    fn classifies_common_assets() {
        assert_eq!(classify(Path::new("meeting.mp4")), AssetKind::Video);
        assert_eq!(classify(Path::new("audio.mp4.m4a")), AssetKind::Audio);
        assert_eq!(classify(Path::new("chat.txt")), AssetKind::Chat);
    }

    #[test]
    fn ui_discovery_config_defaults_omitted_roots() {
        let config: DiscoveryConfig =
            serde_json::from_str(r#"{"stability_seconds":15,"max_depth":5}"#)
                .expect("UI discovery config should deserialize");

        assert_eq!(config.roots, default_roots());
        assert_eq!(config.stability_seconds, 15);
        assert_eq!(config.max_depth, 5);
        assert_eq!(config.artifact_patterns, default_artifact_patterns());
    }
}
