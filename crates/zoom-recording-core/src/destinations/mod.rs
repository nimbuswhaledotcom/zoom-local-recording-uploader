//! Destination abstraction and provider implementations.

pub mod cloud;
pub mod google_drive;
pub mod http;
pub mod local;
pub mod onedrive;
pub mod remote;

pub use cloud::{AzureBlobConfig, ObjectStoreProvider, S3Config};
pub use google_drive::{GoogleDriveConfig, GoogleDriveDestination};
pub use local::LocalFolderDestination;
pub use onedrive::{OneDriveConfig, OneDriveDestination};
pub use remote::{FileTransferConfig, FileTransferDestination, TransferProtocol};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

pub const DEFAULT_INLINE_LIMIT: usize = 5 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum DestinationFailure {
    #[error("transient destination failure: {0}")]
    Transient(String),
    #[error("permanent destination failure: {0}")]
    Permanent(String),
}

pub type DestinationResult<A> = Result<A, DestinationFailure>;

impl DestinationFailure {
    pub fn transient<A: Into<String>>(message: A) -> Self {
        Self::Transient(message.into())
    }

    pub fn permanent<A: Into<String>>(message: A) -> Self {
        Self::Permanent(message.into())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestConnectionReport {
    pub ok: bool,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PutResult {
    pub provider_file_id: Option<String>,
    pub etag: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadedPart {
    pub number: usize,
    pub size: u64,
    pub identifier: Option<String>,
}

/// Opaque per-upload state. Providers may use `state` for resumable URLs or multipart IDs.
#[derive(Debug, Clone)]
pub struct UploadSession {
    pub key: String,
    pub next_offset: u64,
    pub parts: Vec<UploadedPart>,
    pub state: serde_json::Value,
}

#[async_trait]
pub trait DestinationProvider: Send + Sync {
    /// Human-readable destination name for logs and diagnostics.
    fn name(&self) -> &'static str;

    /// Maximum payload accepted by `write_small`; larger data must use the streaming API.
    fn max_inline_bytes(&self) -> usize {
        DEFAULT_INLINE_LIMIT
    }

    /// Write a temporary probe object, read it, and remove it.
    async fn test_connection(&self) -> DestinationResult<TestConnectionReport>;

    /// Create the configured root/prefix when supported.
    async fn ensure_root(&self) -> DestinationResult<()>;

    async fn object_exists(&self, key: &str) -> DestinationResult<bool>;

    async fn read_range(&self, key: &str, offset: u64, length: usize)
        -> DestinationResult<Vec<u8>>;

    /// Checked metadata/manifest writer. Recordings must not use this method.
    async fn write_small(&self, key: &str, bytes: Vec<u8>) -> DestinationResult<PutResult> {
        let limit = self.max_inline_bytes();
        if bytes.len() > limit {
            return Err(DestinationFailure::permanent(format!(
                "inline payload is {} bytes; maximum is {} bytes; use begin_upload/put_part/complete_upload",
                bytes.len(),
                limit
            )));
        }
        self.write_small_unchecked(key, bytes).await
    }

    /// Provider-specific small write. Callers normally use [`DestinationProvider::write_small`].
    async fn write_small_unchecked(
        &self,
        key: &str,
        bytes: Vec<u8>,
    ) -> DestinationResult<PutResult>;

    /// Begin a streaming upload. `resume_from` asks the provider to continue after that byte.
    async fn begin_upload(
        &self,
        key: &str,
        size: u64,
        resume_from: Option<u64>,
    ) -> DestinationResult<UploadSession>;

    async fn put_part(
        &self,
        session: &mut UploadSession,
        chunk: bytes::Bytes,
    ) -> DestinationResult<UploadedPart>;

    async fn complete_upload(&self, session: UploadSession) -> DestinationResult<PutResult>;

    async fn delete(&self, key: &str) -> DestinationResult<()>;
}

/// Checked helper for callers holding a trait object.
pub async fn write_small_checked<P: DestinationProvider + ?Sized>(
    provider: &P,
    key: &str,
    bytes: Vec<u8>,
) -> DestinationResult<PutResult> {
    provider.write_small(key, bytes).await
}
