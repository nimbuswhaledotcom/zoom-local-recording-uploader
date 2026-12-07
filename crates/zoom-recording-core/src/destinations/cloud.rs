//! S3-compatible and Azure Blob destinations built on `object_store`.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use object_store::{path::Path as ObjectPath, GetOptions, GetRange, MultipartUpload, ObjectStore};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as AsyncMutex;

use super::{
    DestinationFailure, DestinationProvider, DestinationResult, PutResult, TestConnectionReport,
    UploadSession,
};

/// Smallest part size used for multipart uploads. S3 rejects any non-final part under
/// 5 MiB (`EntityTooSmall`), so parts are buffered up to this size before being sent.
const MIN_PART_BYTES: usize = 8 * 1024 * 1024;
/// Largest range read in one request. The queue may ask for more (its chunk size is
/// configurable); the reply is shorter and the caller reads on, which keeps every request
/// within what the client timeout is sized for.
const MAX_READ_BYTES: usize = MIN_PART_BYTES;
/// Stay well under S3's 10,000-part limit by growing the part size for very large files.
const TARGET_MAX_PARTS: u64 = 9_000;

struct ActiveUpload {
    upload: Box<dyn MultipartUpload>,
    buffer: BytesMut,
    part_bytes: usize,
}

/// Active multipart uploads. The outer lock is held only to look up or remove an entry,
/// never across network I/O; each upload has its own lock.
type UploadMap = Arc<AsyncMutex<HashMap<String, Arc<AsyncMutex<Option<ActiveUpload>>>>>>;

fn permanent<E: std::fmt::Display>(error: E) -> DestinationFailure {
    DestinationFailure::permanent(error.to_string())
}

/// Authentication, permission and request-shape errors will fail identically on retry;
/// everything else (network, throttling, server errors) is worth retrying.
fn classify(error: object_store::Error) -> DestinationFailure {
    use object_store::Error as E;
    match &error {
        E::PermissionDenied { .. }
        | E::Unauthenticated { .. }
        | E::InvalidPath { .. }
        | E::NotSupported { .. }
        | E::NotImplemented
        | E::UnknownConfigurationKey { .. } => permanent(error),
        _ => DestinationFailure::transient(error.to_string()),
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(from = "S3ConfigWire")]
pub struct S3Config {
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub endpoint: Option<String>,
    pub prefix: String,
    /// Path-style addressing. When omitted from a configuration it defaults to `true`
    /// for a custom `endpoint` (MinIO and most compatible stores) and `false` for AWS.
    pub path_style: bool,
    pub allow_http: bool,
    pub session_token: Option<String>,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field("endpoint", &self.endpoint)
            .field("prefix", &self.prefix)
            .field("path_style", &self.path_style)
            .field("allow_http", &self.allow_http)
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Wire form of [`S3Config`], used to apply the endpoint-dependent `path_style` default.
#[derive(Deserialize)]
struct S3ConfigWire {
    bucket: String,
    region: String,
    access_key_id: String,
    secret_access_key: String,
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default)]
    prefix: String,
    #[serde(default)]
    path_style: Option<bool>,
    #[serde(default)]
    allow_http: bool,
    #[serde(default)]
    session_token: Option<String>,
}

impl From<S3ConfigWire> for S3Config {
    fn from(wire: S3ConfigWire) -> Self {
        let path_style = wire.path_style.unwrap_or(wire.endpoint.is_some());
        Self {
            bucket: wire.bucket,
            region: wire.region,
            access_key_id: wire.access_key_id,
            secret_access_key: wire.secret_access_key,
            endpoint: wire.endpoint,
            prefix: wire.prefix,
            path_style,
            allow_http: wire.allow_http,
            session_token: wire.session_token,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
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

impl std::fmt::Debug for AzureBlobConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzureBlobConfig")
            .field("account", &self.account)
            .field("container", &self.container)
            .field("access_key", &"<redacted>")
            .field("prefix", &self.prefix)
            .field("endpoint", &self.endpoint)
            .field("allow_http", &self.allow_http)
            .finish()
    }
}

fn default_false() -> bool {
    false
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

/// Builds a store whose whole-request timeout fits requests of up to the given size.
type StoreFactory = Arc<dyn Fn(u64) -> DestinationResult<Arc<dyn ObjectStore>> + Send + Sync>;

/// Shared object-store engine for S3-compatible and Azure Blob providers.
#[derive(Clone)]
pub struct ObjectStoreProvider {
    /// Store for requests of up to [`MIN_PART_BYTES`], which is nearly all of them.
    store: Store,
    /// Makes a store with a longer timeout for the rare larger request (parts of very large
    /// files, oversized metadata documents).
    factory: StoreFactory,
    prefix: String,
    uploads: UploadMap,
}

impl ObjectStoreProvider {
    pub fn s3(config: S3Config) -> DestinationResult<Self> {
        let prefix = config.prefix.clone();
        let factory: StoreFactory = Arc::new(move |request_bytes| {
            let config = config.clone();
            let mut builder = object_store::aws::AmazonS3Builder::new()
                .with_bucket_name(config.bucket)
                .with_region(config.region)
                .with_access_key_id(config.access_key_id)
                .with_secret_access_key(config.secret_access_key)
                .with_virtual_hosted_style_request(!config.path_style)
                .with_client_options(super::http::object_store_client_options(
                    config.allow_http,
                    request_bytes,
                ));
            if let Some(endpoint) = config.endpoint {
                builder = builder.with_endpoint(endpoint);
            }
            if let Some(token) = config.session_token {
                builder = builder.with_token(token);
            }
            let store: Arc<dyn ObjectStore> = Arc::new(builder.build().map_err(permanent)?);
            Ok(store)
        });
        let store = factory(MIN_PART_BYTES as u64)?;
        Ok(Self {
            store: Store::S3(store),
            factory,
            prefix,
            uploads: Arc::new(AsyncMutex::new(HashMap::new())),
        })
    }

    pub fn azure_blob(config: AzureBlobConfig) -> DestinationResult<Self> {
        let prefix = config.prefix.clone();
        let factory: StoreFactory = Arc::new(move |request_bytes| {
            let config = config.clone();
            let mut builder = object_store::azure::MicrosoftAzureBuilder::new()
                .with_account(config.account)
                .with_access_key(config.access_key)
                .with_container_name(config.container)
                .with_client_options(super::http::object_store_client_options(
                    config.allow_http,
                    request_bytes,
                ));
            if let Some(endpoint) = config.endpoint {
                builder = builder.with_endpoint(endpoint);
            }
            let store: Arc<dyn ObjectStore> = Arc::new(builder.build().map_err(permanent)?);
            Ok(store)
        });
        let store = factory(MIN_PART_BYTES as u64)?;
        Ok(Self {
            store: Store::Azure(store),
            factory,
            prefix,
            uploads: Arc::new(AsyncMutex::new(HashMap::new())),
        })
    }

    /// A store whose timeout fits a request moving `request_bytes`. The shared store covers
    /// everything up to [`MIN_PART_BYTES`].
    fn store_for(&self, request_bytes: u64) -> DestinationResult<Arc<dyn ObjectStore>> {
        if request_bytes <= MIN_PART_BYTES as u64 {
            Ok(self.object_store())
        } else {
            (self.factory)(request_bytes)
        }
    }

    fn upload_id(session: &UploadSession) -> DestinationResult<String> {
        session
            .state
            .get("upload_id")
            .and_then(|value| value.as_str())
            .map(str::to_owned)
            .ok_or_else(|| permanent("upload session has no upload id"))
    }

    async fn slot(
        &self,
        session: &UploadSession,
    ) -> DestinationResult<Arc<AsyncMutex<Option<ActiveUpload>>>> {
        let id = Self::upload_id(session)?;
        self.uploads
            .lock()
            .await
            .get(&id)
            .cloned()
            .ok_or_else(|| permanent("unknown or finished upload session"))
    }

    async fn forget(&self, session: &UploadSession) {
        if let Ok(id) = Self::upload_id(session) {
            self.uploads.lock().await.remove(&id);
        }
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

    /// Object stores have no directories, so there is nothing to create. This deliberately
    /// does not list the bucket: a key restricted to a prefix usually lacks `s3:ListBucket`.
    /// Bad credentials or a missing bucket surface on `test_connection` or the first upload.
    async fn ensure_root(&self) -> DestinationResult<()> {
        Ok(())
    }

    fn preferred_read_bytes(&self) -> usize {
        8 * 1024 * 1024
    }

    async fn object_exists(&self, relative: &str) -> DestinationResult<bool> {
        let path = key(relative, &self.prefix);
        match self.object_store().head(&path).await {
            Ok(_) => Ok(true),
            Err(error) if not_found(&error) => Ok(false),
            Err(error) => Err(classify(error)),
        }
    }

    async fn remote_size(&self, relative: &str) -> DestinationResult<Option<u64>> {
        let path = key(relative, &self.prefix);
        match self.object_store().head(&path).await {
            Ok(meta) => Ok(Some(meta.size)),
            Err(error) if not_found(&error) => Ok(None),
            Err(error) => Err(classify(error)),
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
        let length = length.min(MAX_READ_BYTES);
        let options = GetOptions {
            range: Some(GetRange::Bounded(offset..offset + length as u64)),
            ..Default::default()
        };
        let result = match self.object_store().get_opts(&path, options).await {
            Ok(result) => result,
            Err(error) if not_found(&error) => return Err(permanent(error)),
            Err(error) => {
                // Reading at or past the end of an object is rejected (HTTP 416) rather
                // than returning nothing. That is just end of file, so tell it apart from
                // a genuine failure by checking the object's size.
                return match self.object_store().head(&path).await {
                    Ok(meta) if offset >= meta.size => Ok(Vec::new()),
                    _ => Err(classify(error)),
                };
            }
        };
        let bytes = result.bytes().await.map_err(classify)?;
        Ok(bytes.to_vec())
    }

    async fn write_small_unchecked(
        &self,
        relative: &str,
        bytes: Vec<u8>,
    ) -> DestinationResult<PutResult> {
        let path = key(relative, &self.prefix);
        let result = self
            .store_for(bytes.len() as u64)?
            .put(&path, bytes.into())
            .await
            .map_err(classify)?;
        Ok(PutResult {
            provider_file_id: None,
            etag: result.e_tag,
        })
    }

    async fn begin_upload(
        &self,
        relative: &str,
        size: u64,
        _resume_from: Option<u64>,
    ) -> DestinationResult<UploadSession> {
        let path = key(relative, &self.prefix);
        let part_bytes = MIN_PART_BYTES.max(size.div_ceil(TARGET_MAX_PARTS) as usize);
        // The client's whole-request timeout must allow one part at a slow link's speed.
        let upload = self
            .store_for(part_bytes as u64)?
            .put_multipart(&path)
            .await
            .map_err(classify)?;
        let id = uuid::Uuid::new_v4().to_string();
        self.uploads.lock().await.insert(
            id.clone(),
            Arc::new(AsyncMutex::new(Some(ActiveUpload {
                upload,
                buffer: BytesMut::new(),
                part_bytes,
            }))),
        );
        // A multipart upload cannot be resumed after the process restarts, so every attempt
        // starts at byte zero.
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
        let slot = self.slot(session).await?;
        let mut guard = slot.lock().await;
        let active = guard
            .as_mut()
            .ok_or_else(|| permanent("upload session is already finished"))?;
        let chunk_len = chunk.len() as u64;
        active.buffer.extend_from_slice(&chunk);
        while active.buffer.len() >= active.part_bytes {
            let part: Bytes = active.buffer.split_to(active.part_bytes).freeze();
            if let Err(error) = active.upload.put_part(part.into()).await {
                if let Some(mut failed) = guard.take() {
                    let _ = failed.upload.abort().await;
                }
                return Err(classify(error));
            }
        }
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
        let slot = self.slot(&session).await?;
        let mut active = slot
            .lock()
            .await
            .take()
            .ok_or_else(|| permanent("upload session is already finished"))?;
        self.forget(&session).await;
        // The final part may be smaller than the minimum.
        if !active.buffer.is_empty() {
            let part: Bytes = active.buffer.split().freeze();
            if let Err(error) = active.upload.put_part(part.into()).await {
                let _ = active.upload.abort().await;
                return Err(classify(error));
            }
        }
        match active.upload.complete().await {
            Ok(result) => Ok(PutResult {
                provider_file_id: None,
                etag: result.e_tag,
            }),
            Err(error) => {
                let _ = active.upload.abort().await;
                Err(classify(error))
            }
        }
    }

    async fn abort_upload(&self, session: UploadSession) -> DestinationResult<()> {
        let Ok(slot) = self.slot(&session).await else {
            return Ok(());
        };
        let active = slot.lock().await.take();
        self.forget(&session).await;
        if let Some(mut active) = active {
            active.upload.abort().await.map_err(classify)?;
        }
        Ok(())
    }

    async fn delete(&self, relative: &str) -> DestinationResult<()> {
        let path = key(relative, &self.prefix);
        match self.object_store().delete(&path).await {
            Ok(()) => Ok(()),
            Err(error) if not_found(&error) => Ok(()),
            Err(error) => Err(classify(error)),
        }
    }
}

fn not_found(error: &object_store::Error) -> bool {
    matches!(error, object_store::Error::NotFound { .. })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::http::{MockServer, Request, Response};
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Mutex;

    const MIB: usize = 1024 * 1024;

    /// Minimal S3: path-style addressing, bucket `bkt`. It enforces the real multipart rule
    /// that every part except the last is at least 5 MiB, and records aborted uploads.
    #[derive(Default)]
    struct S3State {
        objects: HashMap<String, Vec<u8>>,
        parts: HashMap<String, BTreeMap<usize, Vec<u8>>>,
        aborted: Vec<String>,
        completed: Vec<String>,
        part_sizes: Vec<usize>,
        fail_complete_with: Option<u16>,
    }

    fn s3_server(
        state: Arc<Mutex<S3State>>,
    ) -> impl Fn(&Request) -> Response + Send + Sync + 'static {
        move |request: &Request| {
            let mut state = state.lock().unwrap();
            let key = request.path().trim_start_matches("/bkt/").to_owned();
            let query = request.query();
            let xml = |status: u16, body: String| {
                Response::new(status)
                    .header("Content-Type", "application/xml")
                    .body(body)
            };
            match request.method.as_str() {
                "POST" if query.contains_key("uploads") => xml(
                    200,
                    format!("<?xml version=\"1.0\"?><InitiateMultipartUploadResult><Bucket>bkt</Bucket><Key>{key}</Key><UploadId>UP-{key}</UploadId></InitiateMultipartUploadResult>"),
                ),
                "PUT" if query.contains_key("partNumber") => {
                    let number: usize = query["partNumber"].parse().unwrap();
                    state.part_sizes.push(request.body.len());
                    state
                        .parts
                        .entry(query["uploadId"].clone())
                        .or_default()
                        .insert(number, request.body.clone());
                    Response::new(200).header("ETag", format!("\"etag{number}\""))
                }
                "POST" if query.contains_key("uploadId") => {
                    if let Some(status) = state.fail_complete_with {
                        return xml(status, "<Error><Code>AccessDenied</Code></Error>".into());
                    }
                    let id = query["uploadId"].clone();
                    let parts = state.parts.get(&id).cloned().unwrap_or_default();
                    let last = parts.keys().next_back().copied().unwrap_or(0);
                    if parts.iter().any(|(number, data)| *number != last && data.len() < 5 * MIB) {
                        return xml(400, "<Error><Code>EntityTooSmall</Code><Message>Your proposed upload is smaller than the minimum allowed size</Message></Error>".into());
                    }
                    state.objects.insert(key.clone(), parts.values().flatten().copied().collect());
                    state.completed.push(id);
                    xml(200, format!("<?xml version=\"1.0\"?><CompleteMultipartUploadResult><Bucket>bkt</Bucket><Key>{key}</Key><ETag>\"final\"</ETag></CompleteMultipartUploadResult>"))
                }
                "DELETE" if query.contains_key("uploadId") => {
                    state.aborted.push(query["uploadId"].clone());
                    state.parts.remove(&query["uploadId"]);
                    Response::new(204)
                }
                "PUT" => {
                    state.objects.insert(key, request.body.clone());
                    Response::new(200).header("ETag", "\"simple\"")
                }
                "DELETE" => {
                    state.objects.remove(&key);
                    Response::new(204)
                }
                "HEAD" => match state.objects.get(&key) {
                    Some(data) => Response::new(200)
                        .header("ETag", "\"x\"")
                        .header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
                        .body(data.clone()),
                    None => Response::new(404),
                },
                "GET" => match state.objects.get(&key) {
                    None => xml(404, "<Error><Code>NoSuchKey</Code></Error>".into()),
                    Some(data) => {
                        let range = request.header("range").unwrap_or("bytes=0-").to_owned();
                        let (start, end) = range.trim_start_matches("bytes=").split_once('-').unwrap();
                        let start: usize = start.parse().unwrap();
                        if start >= data.len() {
                            return xml(416, "<Error><Code>InvalidRange</Code></Error>".into());
                        }
                        let end = end.parse::<usize>().map(|e| e + 1).unwrap_or(data.len()).min(data.len());
                        Response::new(206)
                            .header("ETag", "\"x\"")
                            .header("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
                            .header("Content-Range", format!("bytes {start}-{}/{}", end - 1, data.len()))
                            .body(data[start..end].to_vec())
                    }
                },
                other => panic!("unexpected request {other} {}", request.target),
            }
        }
    }

    async fn provider(server: &MockServer, prefix: &str) -> ObjectStoreProvider {
        ObjectStoreProvider::s3(S3Config {
            bucket: "bkt".into(),
            region: "us-east-1".into(),
            access_key_id: "key".into(),
            secret_access_key: "secret".into(),
            endpoint: Some(server.url.clone()),
            prefix: prefix.into(),
            path_style: true,
            allow_http: true,
            session_token: None,
        })
        .unwrap()
    }

    fn payload(len: usize) -> Vec<u8> {
        (0..len).map(|n| (n % 251) as u8).collect()
    }

    async fn upload_in_chunks(
        provider: &ObjectStoreProvider,
        key: &str,
        data: &[u8],
        chunk: usize,
    ) -> DestinationResult<UploadSession> {
        let mut session = provider
            .begin_upload(key, data.len() as u64, Some(0))
            .await?;
        for piece in data.chunks(chunk) {
            provider
                .put_part(&mut session, Bytes::copy_from_slice(piece))
                .await?;
        }
        Ok(session)
    }

    #[tokio::test]
    async fn multipart_uploads_buffer_small_chunks_into_parts_of_at_least_5_mib() {
        let state = Arc::new(Mutex::new(S3State::default()));
        let server = MockServer::start(s3_server(state.clone())).await;
        let provider = provider(&server, "zoom").await;
        let data = payload(13 * MIB + 12345);
        // The queue sends 1 MiB chunks; S3 would reject a 1 MiB non-final part.
        let session = upload_in_chunks(&provider, "2026/12/05/a.mp4", &data, MIB)
            .await
            .unwrap();
        provider.complete_upload(session).await.unwrap();
        let state = state.lock().unwrap();
        assert_eq!(state.objects["zoom/2026/12/05/a.mp4"], data);
        assert_eq!(state.part_sizes, vec![8 * MIB, 5 * MIB + 12345]);
        assert!(state.aborted.is_empty());
    }

    #[tokio::test]
    async fn small_objects_complete_as_a_single_short_part() {
        let state = Arc::new(Mutex::new(S3State::default()));
        let server = MockServer::start(s3_server(state.clone())).await;
        let provider = provider(&server, "").await;
        let data = payload(3 * MIB);
        let session = upload_in_chunks(&provider, "a.mp4", &data, MIB)
            .await
            .unwrap();
        provider.complete_upload(session).await.unwrap();
        assert_eq!(state.lock().unwrap().objects["a.mp4"], data);
    }

    #[tokio::test]
    async fn abort_releases_the_multipart_upload() {
        let state = Arc::new(Mutex::new(S3State::default()));
        let server = MockServer::start(s3_server(state.clone())).await;
        let provider = provider(&server, "").await;
        let data = payload(9 * MIB);
        // 9 MiB buffered: the first 8 MiB part is already stored on the server.
        let session = upload_in_chunks(&provider, "a.mp4", &data, MIB)
            .await
            .unwrap();
        provider.abort_upload(session).await.unwrap();
        {
            let state = state.lock().unwrap();
            assert_eq!(state.aborted, vec!["UP-a.mp4".to_owned()]);
            assert!(state.objects.is_empty());
        }
        assert!(
            provider.uploads.lock().await.is_empty(),
            "no session left behind"
        );
    }

    #[tokio::test]
    async fn a_failed_completion_aborts_the_upload() {
        let state = Arc::new(Mutex::new(S3State::default()));
        state.lock().unwrap().fail_complete_with = Some(403);
        let server = MockServer::start(s3_server(state.clone())).await;
        let provider = provider(&server, "").await;
        let session = upload_in_chunks(&provider, "a.mp4", &payload(6 * MIB), MIB)
            .await
            .unwrap();
        let error = provider.complete_upload(session).await.unwrap_err();
        assert!(
            matches!(error, DestinationFailure::Permanent(_)),
            "{error:?}"
        );
        assert_eq!(state.lock().unwrap().aborted.len(), 1);
        assert!(provider.uploads.lock().await.is_empty());
    }

    #[tokio::test]
    async fn ensure_root_with_a_prefix_makes_no_requests_so_listing_is_not_required() {
        let state = Arc::new(Mutex::new(S3State::default()));
        let server = MockServer::start(s3_server(state)).await;
        let provider = provider(&server, "zoom/recordings").await;
        provider.ensure_root().await.unwrap();
        assert!(server.requests().is_empty(), "{:?}", server.requests());
    }

    #[tokio::test]
    async fn reads_past_the_end_are_empty_and_sizes_are_reported() {
        let state = Arc::new(Mutex::new(S3State::default()));
        let server = MockServer::start(s3_server(state)).await;
        let provider = provider(&server, "p").await;
        provider
            .write_small("doc.json", b"0123456789".to_vec())
            .await
            .unwrap();
        assert_eq!(provider.remote_size("doc.json").await.unwrap(), Some(10));
        assert_eq!(provider.remote_size("absent").await.unwrap(), None);
        assert!(provider.object_exists("doc.json").await.unwrap());
        assert_eq!(
            provider.read_range("doc.json", 4, 100).await.unwrap(),
            b"456789"
        );
        // Offset == size is what an exact-multiple verification would issue.
        assert!(provider
            .read_range("doc.json", 10, 4)
            .await
            .unwrap()
            .is_empty());
        assert!(matches!(
            provider.read_range("absent", 0, 4).await,
            Err(DestinationFailure::Permanent(_))
        ));
    }

    #[tokio::test]
    async fn a_single_read_never_asks_for_more_than_the_timeout_is_sized_for() {
        let state = Arc::new(Mutex::new(S3State::default()));
        let server = MockServer::start(s3_server(state)).await;
        let provider = provider(&server, "").await;
        let data = payload(10 * MIB);
        provider
            .write_small_unchecked("big.bin", data.clone())
            .await
            .unwrap();
        // The queue may ask for a chunk larger than the cap (its size is configurable);
        // the reply is capped and the caller reads on from where it ended.
        let first = provider.read_range("big.bin", 0, 64 * MIB).await.unwrap();
        assert_eq!(first.len(), MAX_READ_BYTES);
        assert_eq!(first, data[..MAX_READ_BYTES]);
        let rest = provider
            .read_range("big.bin", first.len() as u64, 64 * MIB)
            .await
            .unwrap();
        assert_eq!(rest, data[MAX_READ_BYTES..]);
    }

    #[tokio::test]
    async fn very_large_files_still_start_with_a_client_sized_for_their_bigger_parts() {
        let state = Arc::new(Mutex::new(S3State::default()));
        let server = MockServer::start(s3_server(state.clone())).await;
        let provider = provider(&server, "").await;
        // 200 GiB / 9000 parts is ~23 MiB per part, above the shared client's 8 MiB sizing.
        let session = provider
            .begin_upload("huge.bin", 200 * 1024 * 1024 * 1024, None)
            .await
            .unwrap();
        provider.abort_upload(session).await.unwrap();
        assert_eq!(state.lock().unwrap().aborted.len(), 1);
    }

    #[test]
    fn path_style_defaults_to_true_only_for_custom_endpoints() {
        let parse = |extra: &str| -> S3Config {
            serde_json::from_str(&format!(
                r#"{{"bucket":"b","region":"r","access_key_id":"k","secret_access_key":"s"{extra}}}"#
            ))
            .unwrap()
        };
        assert!(!parse("").path_style, "AWS uses virtual-hosted style");
        assert!(parse(r#","endpoint":"http://minio:9000""#).path_style);
        assert!(!parse(r#","endpoint":"http://minio:9000","path_style":false"#).path_style);
        assert!(parse(r#","path_style":true"#).path_style);
        assert!(!parse("").allow_http, "plain HTTP must be opted into");
    }

    #[test]
    fn config_debug_output_never_contains_secrets() {
        let config = S3Config {
            bucket: "b".into(),
            region: "r".into(),
            access_key_id: "AKIDVISIBLE".into(),
            secret_access_key: "very-secret-key".into(),
            endpoint: None,
            prefix: String::new(),
            path_style: false,
            allow_http: false,
            session_token: Some("session-secret".into()),
        };
        let shown = format!("{config:?}");
        assert!(!shown.contains("very-secret-key") && !shown.contains("session-secret"));
        let azure = AzureBlobConfig {
            account: "acct".into(),
            container: "c".into(),
            access_key: "azure-secret".into(),
            prefix: String::new(),
            endpoint: None,
            allow_http: false,
        };
        assert!(!format!("{azure:?}").contains("azure-secret"));
    }
}
