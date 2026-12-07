use chrono::{NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Utc};
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use walkdir::WalkDir;

use crate::model::{AssetKind, MeetingRecord, RecordingAsset};
use crate::Result;

/// Data-driven artifacts meaning a recording is still being written or converted.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
        r"\.zoom$".to_owned(),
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

/// Zoom's default recording folder: `Zoom` inside the user's Documents folder, wherever
/// the platform keeps it (including a Documents folder redirected to OneDrive).
pub fn default_roots() -> Vec<PathBuf> {
    dirs::document_dir()
        .or_else(|| dirs::home_dir().map(|home| home.join("Documents")))
        .map(|documents| documents.join("Zoom"))
        .into_iter()
        .collect()
}

#[derive(Debug)]
struct ParsedFolder {
    meeting_id: Option<String>,
    topic: String,
    started_at: Option<chrono::DateTime<chrono::Utc>>,
}

fn folder_pattern() -> &'static Regex {
    static PATTERN: OnceLock<Regex> = OnceLock::new();
    PATTERN.get_or_init(|| {
        Regex::new(
            r"^(?P<y>\d{4})-(?P<m>\d{2})-(?P<d>\d{2})[ T](?P<h>\d{1,2})\.(?P<minute>\d{2})(?:\.(?P<second>\d{2}))?\s*(?P<rest>.*)$",
        )
        .expect("folder name pattern is valid")
    })
}

/// Parse a Zoom meeting folder name. Zoom writes the meeting start in the computer's local
/// time, so it is converted from the local time zone to UTC.
fn parse_folder(name: &str) -> Option<ParsedFolder> {
    parse_folder_in(name, &chrono::Local)
}

fn parse_folder_in<Tz: TimeZone>(name: &str, zone: &Tz) -> Option<ParsedFolder> {
    let captures = folder_pattern().captures(name)?;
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
    // An ambiguous local time (clocks going back) takes the earlier instant; a time that
    // never existed (clocks going forward) falls back to reading it as UTC.
    let started_at = zone
        .from_local_datetime(&naive)
        .earliest()
        .map(|local| local.with_timezone(&Utc))
        .unwrap_or_else(|| Utc.from_utc_datetime(&naive));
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
        started_at: Some(started_at),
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

/// Files the operating system or Zoom drop into recording folders that are not recordings.
fn is_os_junk(name: &str) -> bool {
    ["desktop.ini", "thumbs.db", ".ds_store", "recording.conf"]
        .iter()
        .any(|junk| name.eq_ignore_ascii_case(junk))
}

/// The files of a meeting folder: those directly inside it plus those in its `Audio Record`
/// subfolder, where Zoom keeps per-participant audio.
fn meeting_files(folder: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let Ok(entries) = std::fs::read_dir(folder) else {
        return files;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file() {
            files.push(path);
        } else if path.is_dir()
            && entry
                .file_name()
                .to_string_lossy()
                .eq_ignore_ascii_case("Audio Record")
        {
            if let Ok(inner) = std::fs::read_dir(&path) {
                files.extend(inner.flatten().map(|e| e.path()).filter(|p| p.is_file()));
            }
        }
    }
    files.sort();
    files
}

fn has_active_artifact(files: &[PathBuf], patterns: &[Regex]) -> bool {
    files.iter().any(|path| {
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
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
            let files = meeting_files(&folder);
            let active = has_active_artifact(&files, &patterns);
            let internal_id = uuid::Uuid::new_v4().to_string();
            meetings.push(MeetingRecord {
                id: internal_id.clone(),
                meeting_id: parsed.meeting_id,
                topic: parsed.topic,
                started_at: parsed.started_at,
                folder: folder.clone(),
                assets: Vec::new(),
            });

            for path in files {
                let name = path
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default();
                if is_os_junk(&name) {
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
                    file_name: name,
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

    fn scan(root: &Path) -> Vec<MeetingRecord> {
        discover_recordings(&DiscoveryConfig {
            roots: vec![root.to_path_buf()],
            stability_seconds: 0,
            ..DiscoveryConfig::default()
        })
        .unwrap()
    }

    fn meeting_folder(root: &Path, files: &[&str]) -> PathBuf {
        let folder = root.join("2026-12-05 09.30.00 Weekly sync 123456789");
        for file in files {
            let path = folder.join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"data").unwrap();
        }
        folder
    }

    fn names(meeting: &MeetingRecord) -> Vec<&str> {
        let mut names: Vec<&str> = meeting
            .assets
            .iter()
            .map(|a| a.file_name.as_str())
            .collect();
        names.sort_unstable();
        names
    }

    #[test]
    fn the_zoom_marker_pattern_only_matches_a_trailing_extension() {
        let temp = tempfile::tempdir().unwrap();
        meeting_folder(temp.path(), &["video.mp4", "agenda.zoomnotes.txt"]);
        let meetings = scan(temp.path());
        // A name that merely contains ".zoom" is not an in-progress marker.
        assert!(
            meetings[0].assets.iter().all(|asset| asset.ready),
            "{meetings:?}"
        );

        let busy = tempfile::tempdir().unwrap();
        meeting_folder(busy.path(), &["video.mp4", "video.mp4.zoom"]);
        assert!(scan(busy.path())[0].assets.iter().all(|asset| !asset.ready));

        let converting = tempfile::tempdir().unwrap();
        meeting_folder(
            converting.path(),
            &["video.mp4", "double_click_to_convert_01.tmp"],
        );
        assert!(scan(converting.path())[0]
            .assets
            .iter()
            .all(|asset| !asset.ready));
    }

    #[test]
    fn operating_system_files_are_not_recordings() {
        let temp = tempfile::tempdir().unwrap();
        meeting_folder(
            temp.path(),
            &[
                ".DS_Store",
                "Thumbs.db",
                "desktop.ini",
                "recording.conf",
                "THUMBS.DB",
                "video.mp4",
            ],
        );
        let meetings = scan(temp.path());
        assert_eq!(names(&meetings[0]), vec!["video.mp4"]);
    }

    #[test]
    fn audio_record_subfolder_files_are_discovered_and_gate_readiness() {
        let temp = tempfile::tempdir().unwrap();
        meeting_folder(
            temp.path(),
            &[
                "video.mp4",
                "Audio Record/audioJane123.m4a",
                "Audio Record/audioBob456.m4a",
            ],
        );
        let meetings = scan(temp.path());
        assert_eq!(
            names(&meetings[0]),
            vec!["audioBob456.m4a", "audioJane123.m4a", "video.mp4"]
        );
        let audio = meetings[0]
            .assets
            .iter()
            .find(|a| a.file_name == "audioJane123.m4a")
            .unwrap();
        assert_eq!(audio.kind, AssetKind::Audio);
        assert!(audio.path.ends_with("Audio Record/audioJane123.m4a"));
        assert!(audio.ready);

        // A temporary file inside the subfolder means the meeting is still being written.
        let busy = tempfile::tempdir().unwrap();
        meeting_folder(busy.path(), &["video.mp4", "Audio Record/audio1.m4a.tmp"]);
        assert!(scan(busy.path())[0].assets.iter().all(|a| !a.ready));
    }

    #[test]
    fn folder_times_are_local_times_converted_to_utc() {
        use chrono::FixedOffset;
        let plus_eight = FixedOffset::east_opt(8 * 3600).unwrap();
        let parsed =
            parse_folder_in("2026-12-05 09.30.00 Product sync 1234567890", &plus_eight).unwrap();
        assert_eq!(
            parsed.started_at.unwrap(),
            Utc.with_ymd_and_hms(2026, 12, 5, 1, 30, 0).unwrap()
        );
        // Crossing midnight changes the UTC date, which decides the archive folder.
        let parsed = parse_folder_in("2026-12-06 07.00.00 Early 1234567890", &plus_eight).unwrap();
        assert_eq!(
            parsed.started_at.unwrap(),
            Utc.with_ymd_and_hms(2026, 12, 5, 23, 0, 0).unwrap()
        );
        let west = FixedOffset::west_opt(5 * 3600).unwrap();
        let parsed = parse_folder_in("2026-12-05 22.00.00 Late 1234567890", &west).unwrap();
        assert_eq!(
            parsed.started_at.unwrap(),
            Utc.with_ymd_and_hms(2026, 12, 6, 3, 0, 0).unwrap()
        );
        // The production parser uses the system zone and still produces an instant.
        assert!(parse_folder("2026-12-05 09.30.00 Product sync 1234567890")
            .unwrap()
            .started_at
            .is_some());
    }

    #[test]
    fn the_default_root_follows_the_platform_documents_folder() {
        let roots = default_roots();
        if let Some(documents) = dirs::document_dir() {
            assert_eq!(roots, vec![documents.join("Zoom")]);
        }
        assert!(roots.iter().all(|root| root.ends_with("Zoom")));
    }
}
