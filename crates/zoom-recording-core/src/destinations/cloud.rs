//! S3-compatible and Azure Blob destinations built on `object_store`.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::StreamExt;
use object_store::{path::Path as ObjectPath, GetOptions, GetRange, MultipartUpload, ObjectStore};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as AsyncMutex;

use super::{
    DestinationFailure, DestinationProvider, DestinationResult, PutResult, TestConnectionReport,
    UploadSession,
};

type UploadMap = Arc<AsyncMutex<HashMap<String, Box<dyn MultipartUpload>>>>;

fn permanent<E: std::fmt::Display>(error: E) -> DestinationFailure {
    DestinationFailure::permanent(error.to_string())
}

fn transient<E: std::fmt::Display>(error: E) -> DestinationFailure {
    DestinationFailure::transient(error.to_string())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3Config {
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub prefix: String,
    #[serde(default = "default_true")]
    pub path_style: bool,
    #[serde(default = "default_false")]
    pub allow_http: bool,
    #[serde(default)]
    pub session_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AzureBlobConfig {
    pub account: String,
    pub container: String,
    pub access_key: String,
    #[serde(default)]
    pub prefix: String,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default = "default_false")]
    pub allow_http: bool,
}

fn default_false() -> bool {
    false
}

fn default_true() -> bool {
    true
}

fn key(relative: &str, prefix: &str) -> ObjectPath {
    let normalized = relative.trim_matches('/');
    let prefix = prefix.trim_matches('/');
    if prefix.is_empty() {
        ObjectPath::from(normalized)
    } else if normalized.is_empty() {
        ObjectPath::from(prefix)
    } else {
        ObjectPath::from(format!("{prefix}/{normalized}"))
    }
}

#[derive(Clone)]
enum Store {
    S3(Arc<dyn ObjectStore>),
    Azure(Arc<dyn ObjectStore>),
}

/// Shared object-store engine for S3-compatible and Azure Blob providers.
#[derive(Clone)]
pub struct ObjectStoreProvider {
    store: Store,
    prefix: String,
    uploads: UploadMap,
}

impl ObjectStoreProvider {
    pub fn s3(config: S3Config) -> DestinationResult<Self> {
        let mut builder = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name(config.bucket)
            .with_region(config.region)
            .with_access_key_id(config.access_key_id)
            .with_secret_access_key(config.secret_access_key)
            .with_virtual_hosted_style_request(!config.path_style)
            .with_client_options(super::http::object_store_client_options(config.allow_http));
        if let Some(endpoint) = config.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        if let Some(token) = config.session_token {
            builder = builder.with_token(token);
        }
        let store: Arc<dyn ObjectStore> = Arc::new(builder.build().map_err(permanent)?);
        Ok(Self {
            store: Store::S3(store),
            prefix: config.prefix,
            uploads: Arc::new(AsyncMutex::new(HashMap::new())),
        })
    }

    pub fn azure_blob(config: AzureBlobConfig) -> DestinationResult<Self> {
        let mut builder = object_store::azure::MicrosoftAzureBuilder::new()
            .with_account(config.account)
            .with_access_key(config.access_key)
            .with_container_name(config.container)
            .with_client_options(super::http::object_store_client_options(config.allow_http));
        if let Some(endpoint) = config.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        let store: Arc<dyn ObjectStore> = Arc::new(builder.build().map_err(permanent)?);
        Ok(Self {
            store: Store::Azure(store),
            prefix: config.prefix,
            uploads: Arc::new(AsyncMutex::new(HashMap::new())),
        })
    }

    fn object_store(&self) -> Arc<dyn ObjectStore> {
        match &self.store {
            Store::S3(store) | Store::Azure(store) => store.clone(),
        }
    }
}

#[async_trait]
impl DestinationProvider for ObjectStoreProvider {
    fn name(&self) -> &'static str {
        match self.store {
            Store::S3(_) => "s3",
            Store::Azure(_) => "azure_blob",
        }
    }

    async fn test_connection(&self) -> DestinationResult<TestConnectionReport> {
        let probe = format!(".zoom-uploader-probe-{}", uuid::Uuid::new_v4());
        self.write_small(&probe, b"ok".to_vec()).await?;
        let value = self.read_range(&probe, 0, 2).await?;
        self.delete(&probe).await?;
        if value == b"ok" {
            Ok(TestConnectionReport {
                ok: true,
                message: "temporary write/read/delete succeeded".to_owned(),
            })
        } else {
            Err(DestinationFailure::permanent("probe read-back mismatch"))
        }
    }

    async fn ensure_root(&self) -> DestinationResult<()> {
        if self.prefix.is_empty() {
            return Ok(());
        }
        let root = key("", &self.prefix);
        self.object_store()
            .list(Some(&root))
            .next()
            .await
            .transpose()
            .map(|_| ())
            .map_err(transient)
    }

    async fn object_exists(&self, relative: &str) -> DestinationResult<bool> {
        let path = key(relative, &self.prefix);
        match self.object_store().head(&path).await {
            Ok(_) => Ok(true),
            Err(error) if not_found(&error) => Ok(false),
            Err(error) => Err(transient(error)),
        }
    }

    async fn read_range(
        &self,
        relative: &str,
        offset: u64,
        length: usize,
    ) -> DestinationResult<Vec<u8>> {
        if length == 0 {
            return Ok(Vec::new());
        }
        let path = key(relative, &self.prefix);
        let options = GetOptions {
            range: Some(GetRange::Bounded(offset..offset + length as u64)),
            ..Default::default()
        };
        let result = self
            .object_store()
            .get_opts(&path, options)
            .await
            .map_err(|error| {
                if not_found(&error) {
                    permanent(error)
                } else {
                    transient(error)
                }
            })?;
        let bytes = result.bytes().await.map_err(transient)?;
        Ok(bytes.to_vec())
    }

    async fn write_small_unchecked(
        &self,
        relative: &str,
        bytes: Vec<u8>,
    ) -> DestinationResult<PutResult> {
        let path = key(relative, &self.prefix);
        let result = self
            .object_store()
            .put(&path, bytes.into())
            .await
            .map_err(transient)?;
        Ok(PutResult {
            provider_file_id: None,
            etag: result.e_tag,
        })
    }

    async fn begin_upload(
        &self,
        relative: &str,
        _size: u64,
        _resume_from: Option<u64>,
    ) -> DestinationResult<UploadSession> {
        let path = key(relative, &self.prefix);
        let upload = self
            .object_store()
            .put_multipart(&path)
            .await
            .map_err(transient)?;
        let id = uuid::Uuid::new_v4().to_string();
        self.uploads.lock().await.insert(id.clone(), upload);
        Ok(UploadSession {
            key: relative.to_owned(),
            next_offset: 0,
            parts: Vec::new(),
            state: serde_json::json!({ "upload_id": id }),
        })
    }

    async fn put_part(
        &self,
        session: &mut UploadSession,
        chunk: bytes::Bytes,
    ) -> DestinationResult<super::UploadedPart> {
        let id = session
            .state
            .get("upload_id")
            .and_then(|value| value.as_str())
            .ok_or_else(|| permanent("upload session has no upload id"))?
            .to_owned();
        let upload = self.uploads.lock().await.remove(&id);
        let mut upload = upload.ok_or_else(|| permanent("unknown or completed upload session"))?;
        let chunk_len = chunk.len() as u64;
        let result = upload.put_part(chunk.into()).await;
        if let Err(error) = result {
            let _ = upload.abort().await;
            return Err(transient(error));
        }
        self.uploads.lock().await.insert(id, upload);
        let part = super::UploadedPart {
            number: session.parts.len() + 1,
            size: chunk_len,
            identifier: None,
        };
        session.next_offset += part.size;
        session.parts.push(part.clone());
        Ok(part)
    }

    async fn complete_upload(&self, session: UploadSession) -> DestinationResult<PutResult> {
        let id = session
            .state
            .get("upload_id")
            .and_then(|value| value.as_str())
            .ok_or_else(|| permanent("upload session has no upload id"))?
            .to_owned();
        let upload = self.uploads.lock().await.remove(&id);
        let mut upload = upload.ok_or_else(|| permanent("unknown upload session"))?;
        let result = upload.complete().await;
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                let _ = upload.abort().await;
                return Err(transient(error));
            }
        };
        Ok(PutResult {
            provider_file_id: None,
            etag: result.e_tag,
        })
    }

    async fn delete(&self, relative: &str) -> DestinationResult<()> {
        let path = key(relative, &self.prefix);
        match self.object_store().delete(&path).await {
            Ok(()) => Ok(()),
            Err(error) if not_found(&error) => Ok(()),
            Err(error) => Err(transient(error)),
        }
    }
}

fn not_found(error: &object_store::Error) -> bool {
    matches!(error, object_store::Error::NotFound { .. })
}
