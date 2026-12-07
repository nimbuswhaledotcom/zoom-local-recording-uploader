use async_trait::async_trait;
use std::path::{Component, Path, PathBuf};

use super::{
    DestinationFailure, DestinationProvider, DestinationResult, PutResult, TestConnectionReport,
    UploadSession,
};
use crate::destinations::UploadedPart;

/// Local or mounted-network-folder destination.
///
/// Keys are relative paths inside `root`; traversal outside the root is rejected.
#[derive(Debug, Clone)]
pub struct LocalFolderDestination {
    root: PathBuf,
}

impl LocalFolderDestination {
    pub fn new<P: Into<PathBuf>>(root: P) -> Self {
        Self { root: root.into() }
    }

    fn resolve(&self, key: &str) -> DestinationResult<PathBuf> {
        if key.is_empty() {
            return Err(DestinationFailure::permanent("destination key is empty"));
        }
        // Backslash is a separator on Windows and a legal file-name character elsewhere;
        // reject it everywhere so a key means the same thing on every platform.
        let relative = Path::new(key);
        if key.contains('\\')
            || key.contains('\0')
            || !relative
                .components()
                .all(|component| matches!(component, Component::Normal(_)))
        {
            return Err(DestinationFailure::permanent(format!(
                "invalid relative destination key: {key}"
            )));
        }
        Ok(self.root.join(relative))
    }

    /// Deterministic partial-upload path for a destination file, so an interrupted upload
    /// can be resumed and never leaves a differently named orphan behind.
    fn part_path(path: &Path) -> PathBuf {
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| "upload".to_owned());
        path.with_file_name(format!("{name}.part"))
    }
}

#[async_trait]
impl DestinationProvider for LocalFolderDestination {
    fn name(&self) -> &'static str {
        "local_folder"
    }

    async fn test_connection(&self) -> DestinationResult<TestConnectionReport> {
        let probe = format!(".zoom-uploader-probe-{}", uuid::Uuid::new_v4());
        self.write_small(&probe, b"ok".to_vec()).await?;
        let value = self.read_range(&probe, 0, 2).await?;
        self.delete(&probe).await?;
        if value == b"ok" {
            Ok(TestConnectionReport {
                ok: true,
                message: "write/read/delete succeeded".into(),
            })
        } else {
            Err(DestinationFailure::permanent(
                "probe read-back did not match",
            ))
        }
    }

    async fn ensure_root(&self) -> DestinationResult<()> {
        tokio::fs::create_dir_all(&self.root).await.map_err(|err| {
            DestinationFailure::transient(format!("create root {}: {err}", self.root.display()))
        })
    }

    async fn object_exists(&self, key: &str) -> DestinationResult<bool> {
        let path = self.resolve(key)?;
        tokio::fs::try_exists(path)
            .await
            .map_err(|err| DestinationFailure::transient(format!("stat failed: {err}")))
    }

    async fn remote_size(&self, key: &str) -> DestinationResult<Option<u64>> {
        let path = self.resolve(key)?;
        match tokio::fs::metadata(path).await {
            Ok(meta) => Ok(Some(meta.len())),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(DestinationFailure::transient(format!("stat failed: {err}"))),
        }
    }

    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> DestinationResult<Vec<u8>> {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let path = self.resolve(key)?;
        let mut file = tokio::fs::File::open(path)
            .await
            .map_err(|err| DestinationFailure::transient(format!("open for read failed: {err}")))?;
        file.seek(std::io::SeekFrom::Start(offset))
            .await
            .map_err(|err| DestinationFailure::transient(format!("seek failed: {err}")))?;
        // A single read may return fewer bytes than requested even before end of file, so
        // keep reading until the buffer is full or the file ends.
        let mut buffer = vec![0_u8; length];
        let mut filled = 0;
        while filled < length {
            let read = file
                .read(&mut buffer[filled..])
                .await
                .map_err(|err| DestinationFailure::transient(format!("read failed: {err}")))?;
            if read == 0 {
                break;
            }
            filled += read;
        }
        buffer.truncate(filled);
        Ok(buffer)
    }

    async fn write_small_unchecked(
        &self,
        key: &str,
        contents: Vec<u8>,
    ) -> DestinationResult<PutResult> {
        let path = self.resolve(key)?;
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|err| {
                DestinationFailure::transient(format!("create folder failed: {err}"))
            })?;
        }
        let temporary = sidecar_path(&path, "tmp");
        tokio::fs::write(&temporary, contents)
            .await
            .map_err(|err| {
                DestinationFailure::transient(format!("temporary write failed: {err}"))
            })?;
        replace_file(&temporary, &path)
            .await
            .map_err(|err| DestinationFailure::transient(format!("atomic rename failed: {err}")))?;
        Ok(PutResult::default())
    }

    async fn begin_upload(
        &self,
        key: &str,
        size: u64,
        resume_from: Option<u64>,
    ) -> DestinationResult<UploadSession> {
        let path = self.resolve(key)?;
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|err| {
                DestinationFailure::transient(format!("create folder failed: {err}"))
            })?;
        }
        let part = Self::part_path(&path);
        let existing = match tokio::fs::metadata(&part).await {
            Ok(meta) => meta.len(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => 0,
            Err(err) => {
                return Err(DestinationFailure::transient(format!(
                    "stat partial upload failed: {err}"
                )))
            }
        };
        // Start over when asked to, or when the leftover cannot belong to this file.
        let restart = matches!(resume_from, None | Some(0)) || existing > size;
        let next_offset = if restart {
            if existing > 0 {
                tokio::fs::remove_file(&part).await.map_err(|err| {
                    DestinationFailure::transient(format!("reset partial upload failed: {err}"))
                })?;
            }
            0
        } else {
            existing
        };
        Ok(UploadSession {
            key: key.to_owned(),
            next_offset,
            parts: Vec::new(),
            state: serde_json::json!({ "part": part }),
        })
    }

    async fn put_part(
        &self,
        session: &mut UploadSession,
        chunk: bytes::Bytes,
    ) -> DestinationResult<UploadedPart> {
        use tokio::io::{AsyncSeekExt, AsyncWriteExt};
        let part = session_part(session)?;
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&part)
            .await
            .map_err(|err| DestinationFailure::transient(format!("part open failed: {err}")))?;
        let length = file
            .metadata()
            .await
            .map_err(|err| DestinationFailure::transient(format!("part stat failed: {err}")))?
            .len();
        if length < session.next_offset {
            return Err(DestinationFailure::transient(format!(
                "partial upload has {length} bytes but the session is at {}",
                session.next_offset
            )));
        }
        file.seek(std::io::SeekFrom::Start(session.next_offset))
            .await
            .map_err(|err| DestinationFailure::transient(format!("part seek failed: {err}")))?;
        file.write_all(&chunk)
            .await
            .map_err(|err| DestinationFailure::transient(format!("part write failed: {err}")))?;
        file.flush()
            .await
            .map_err(|err| DestinationFailure::transient(format!("part flush failed: {err}")))?;
        let size = chunk.len() as u64;
        let part = UploadedPart {
            number: session.parts.len() + 1,
            size,
            identifier: None,
        };
        session.next_offset += size;
        session.parts.push(part.clone());
        Ok(part)
    }

    async fn complete_upload(&self, session: UploadSession) -> DestinationResult<PutResult> {
        let part = session_part(&session)?;
        let destination = self.resolve(&session.key)?;
        replace_file(&part, &destination).await.map_err(|err| {
            DestinationFailure::transient(format!("finalize rename failed: {err}"))
        })?;
        Ok(PutResult::default())
    }

    async fn delete(&self, key: &str) -> DestinationResult<()> {
        let path = self.resolve(key)?;
        match tokio::fs::remove_file(path).await {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(DestinationFailure::transient(format!(
                "delete failed: {err}"
            ))),
        }
    }
}

fn session_part(session: &UploadSession) -> DestinationResult<PathBuf> {
    session
        .state
        .get("part")
        .and_then(|value| value.as_str())
        .map(PathBuf::from)
        .ok_or_else(|| DestinationFailure::permanent("local upload session has no part path"))
}

fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
        .unwrap_or_else(|| "upload".to_owned());
    let unique = uuid::Uuid::new_v4();
    path.with_file_name(format!("{file_name}.{unique}.{suffix}"))
}

/// Rename `from` to `to`, replacing `to` when it already exists.
///
/// On Unix this is the single atomic `rename(2)` call. Windows rename can report
/// `AlreadyExists` instead of replacing the destination, so fall back to removing the
/// existing file and retrying once.
async fn replace_file(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(not(windows))]
    {
        tokio::fs::rename(from, to).await
    }
    #[cfg(windows)]
    {
        match tokio::fs::rename(from, to).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                match tokio::fs::remove_file(to).await {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
                tokio::fs::rename(from, to).await
            }
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn files_in(directory: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(directory)
            .unwrap()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    async fn send(
        destination: &LocalFolderDestination,
        key: &str,
        size: u64,
        resume: Option<u64>,
        chunks: &[&[u8]],
    ) -> UploadSession {
        let mut session = destination.begin_upload(key, size, resume).await.unwrap();
        for chunk in chunks {
            destination
                .put_part(&mut session, bytes::Bytes::copy_from_slice(chunk))
                .await
                .unwrap();
        }
        session
    }

    #[tokio::test]
    async fn an_interrupted_upload_resumes_from_its_partial_file() {
        let root = tempfile::tempdir().unwrap();
        let destination = LocalFolderDestination::new(root.path());
        let key = "2026/12/05/meeting-a.mp4";

        // First attempt writes 4 of 10 bytes, then "crashes" without completing.
        let first = send(&destination, key, 10, Some(0), &[b"0123"]).await;
        assert_eq!(first.next_offset, 4);
        let folder = root.path().join("2026/12/05");
        assert_eq!(files_in(&folder), vec!["meeting-a.mp4.part"]);

        // The next attempt finds the same partial file and continues after byte 4.
        let mut resumed = destination.begin_upload(key, 10, Some(4)).await.unwrap();
        assert_eq!(resumed.next_offset, 4);
        destination
            .put_part(&mut resumed, bytes::Bytes::from_static(b"456789"))
            .await
            .unwrap();
        destination.complete_upload(resumed).await.unwrap();

        assert_eq!(
            std::fs::read(folder.join("meeting-a.mp4")).unwrap(),
            b"0123456789"
        );
        // Completion leaves nothing but the finished file.
        assert_eq!(files_in(&folder), vec!["meeting-a.mp4"]);
    }

    #[tokio::test]
    async fn restarting_discards_stale_or_oversized_partial_files() {
        let root = tempfile::tempdir().unwrap();
        let destination = LocalFolderDestination::new(root.path());
        let key = "a.mp4";
        let part = root.path().join("a.mp4.part");

        std::fs::write(&part, b"stale-bytes-from-another-file-version").unwrap();
        // Asked to restart from zero.
        let session = destination.begin_upload(key, 10, Some(0)).await.unwrap();
        assert_eq!(session.next_offset, 0);
        assert!(!part.exists());

        // A leftover longer than the file cannot be a prefix of it, even when resuming.
        std::fs::write(&part, b"way too long for ten bytes").unwrap();
        let session = destination.begin_upload(key, 10, Some(5)).await.unwrap();
        assert_eq!(session.next_offset, 0);
        assert!(!part.exists());

        // No resume request at all also starts clean.
        std::fs::write(&part, b"123").unwrap();
        assert_eq!(
            destination
                .begin_upload(key, 10, None)
                .await
                .unwrap()
                .next_offset,
            0
        );
    }

    #[tokio::test]
    async fn repeated_attempts_reuse_one_part_path_and_never_leak_files() {
        let root = tempfile::tempdir().unwrap();
        let destination = LocalFolderDestination::new(root.path());
        for _ in 0..3 {
            send(&destination, "dir/x.mp4", 8, Some(0), &[b"abcd"]).await;
        }
        // Three interrupted attempts, still exactly one (deterministic) partial file.
        assert_eq!(files_in(&root.path().join("dir")), vec!["x.mp4.part"]);
    }

    #[tokio::test]
    async fn keys_must_be_plain_relative_paths() {
        let root = tempfile::tempdir().unwrap();
        let destination = LocalFolderDestination::new(root.path());
        for key in [
            "",
            "/etc/passwd",
            "../outside",
            "a/../../outside",
            "./x",
            "a\\b",
            "a\0b",
        ] {
            assert!(
                destination.resolve(key).is_err(),
                "key {key:?} should be rejected"
            );
            assert!(destination.write_small(key, b"x".to_vec()).await.is_err());
            assert!(destination.begin_upload(key, 1, None).await.is_err());
        }
        assert!(destination.resolve("2026/12/05/meeting-1.mp4").is_ok());
        assert!(!root.path().parent().unwrap().join("outside").exists());
    }

    #[tokio::test]
    async fn reads_report_sizes_and_end_of_file() {
        let root = tempfile::tempdir().unwrap();
        let destination = LocalFolderDestination::new(root.path());
        destination
            .write_small("d.json", b"0123456789".to_vec())
            .await
            .unwrap();
        assert_eq!(destination.remote_size("d.json").await.unwrap(), Some(10));
        assert_eq!(destination.remote_size("absent").await.unwrap(), None);
        assert_eq!(
            destination.read_range("d.json", 2, 3).await.unwrap(),
            b"234"
        );
        assert_eq!(
            destination.read_range("d.json", 8, 100).await.unwrap(),
            b"89"
        );
        assert!(destination
            .read_range("d.json", 10, 4)
            .await
            .unwrap()
            .is_empty());
        assert!(!destination.object_exists("absent").await.unwrap());
    }

    #[tokio::test]
    async fn overwriting_an_existing_small_document_succeeds() {
        let root = tempfile::tempdir().unwrap();
        let destination = LocalFolderDestination::new(root.path());
        let key = "2026/12/05/meeting.json";
        destination
            .write_small_unchecked(key, b"old contents".to_vec())
            .await
            .unwrap();
        destination
            .write_small_unchecked(key, b"new contents".to_vec())
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(root.path().join(key)).unwrap(),
            b"new contents"
        );
        // The temporary sidecar is gone; only the replaced document remains.
        assert_eq!(
            files_in(&root.path().join("2026/12/05")),
            vec!["meeting.json"]
        );
    }

    #[tokio::test]
    async fn overwriting_an_existing_upload_target_succeeds() {
        let root = tempfile::tempdir().unwrap();
        let destination = LocalFolderDestination::new(root.path());
        let key = "2026/12/05/meeting.mp4";
        let path = root.path().join(key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"old recording").unwrap();

        let session = send(&destination, key, 8, Some(0), &[b"new data"]).await;
        destination.complete_upload(session).await.unwrap();

        assert_eq!(std::fs::read(&path).unwrap(), b"new data");
        // Completion leaves no partial or temporary file beside the replaced target.
        assert_eq!(files_in(path.parent().unwrap()), vec!["meeting.mp4"]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn existence_check_reports_real_errors_instead_of_missing() {
        let root = tempfile::tempdir().unwrap();
        let destination = LocalFolderDestination::new(root.path());
        std::fs::write(root.path().join("file"), b"x").unwrap();
        // "file/child" cannot exist, but this is an error (not a directory), not "missing".
        let result = destination.object_exists("file/child").await;
        assert!(result.is_err(), "{result:?}");
    }
}
