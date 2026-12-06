use async_trait::async_trait;
use std::path::{Path, PathBuf};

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
        let relative = Path::new(key);
        if relative.is_absolute()
            || relative
                .components()
                .any(|c| c == std::path::Component::ParentDir)
        {
            return Err(DestinationFailure::permanent(format!(
                "invalid relative destination key: {key}"
            )));
        }
        Ok(self.root.join(relative))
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
        Ok(tokio::fs::try_exists(path).await.unwrap_or(false))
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
        let mut buffer = vec![0_u8; length];
        let read = file
            .read(&mut buffer)
            .await
            .map_err(|err| DestinationFailure::transient(format!("read failed: {err}")))?;
        buffer.truncate(read);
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
        tokio::fs::rename(&temporary, &path)
            .await
            .map_err(|err| DestinationFailure::transient(format!("atomic rename failed: {err}")))?;
        Ok(PutResult::default())
    }

    async fn begin_upload(
        &self,
        key: &str,
        _size: u64,
        resume_from: Option<u64>,
    ) -> DestinationResult<UploadSession> {
        let path = self.resolve(key)?;
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|err| {
                DestinationFailure::transient(format!("create folder failed: {err}"))
            })?;
        }
        let temporary = sidecar_path(&path, "part");
        if resume_from == Some(0) {
            let _ = tokio::fs::remove_file(&temporary).await;
        }
        let existing = if resume_from.is_some() {
            tokio::fs::metadata(&temporary)
                .await
                .map(|meta| meta.len())
                .unwrap_or(0)
        } else {
            0
        };
        Ok(UploadSession {
            key: key.to_owned(),
            next_offset: existing,
            parts: Vec::new(),
            state: serde_json::json!({ "temporary": temporary }),
        })
    }

    async fn put_part(
        &self,
        session: &mut UploadSession,
        chunk: bytes::Bytes,
    ) -> DestinationResult<UploadedPart> {
        use tokio::io::AsyncWriteExt;
        let temporary = session
            .state
            .get("temporary")
            .and_then(|value| value.as_str())
            .map(PathBuf::from)
            .ok_or_else(|| {
                DestinationFailure::permanent("local upload session has no temporary path")
            })?;
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(temporary)
            .await
            .map_err(|err| DestinationFailure::transient(format!("append open failed: {err}")))?;
        let size = chunk.len() as u64;
        file.write_all(&chunk)
            .await
            .map_err(|err| DestinationFailure::transient(format!("append write failed: {err}")))?;
        file.flush()
            .await
            .map_err(|err| DestinationFailure::transient(format!("append flush failed: {err}")))?;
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
        let temporary = session
            .state
            .get("temporary")
            .and_then(|value| value.as_str())
            .map(PathBuf::from)
            .ok_or_else(|| {
                DestinationFailure::permanent("local upload session has no temporary path")
            })?;
        let destination = self.resolve(&session.key)?;
        tokio::fs::rename(temporary, destination)
            .await
            .map_err(|err| {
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

fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
        .unwrap_or_else(|| "upload".to_owned());
    let unique = uuid::Uuid::new_v4();
    path.with_file_name(format!("{file_name}.{unique}.{suffix}"))
}
