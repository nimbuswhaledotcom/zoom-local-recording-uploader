//! Microsoft OneDrive destination using Graph API upload sessions.

use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use super::{
    failure_for_status, DestinationFailure, DestinationProvider, DestinationResult, PutResult,
    TestConnectionReport, UploadSession,
};

const TOKEN_URL: &str = "https://login.microsoftonline.com/common/oauth2/v2.0/token";
const GRAPH: &str = "https://graph.microsoft.com/v1.0";
/// Every chunk of an upload session except the last must be a multiple of 320 KiB.
const ONEDRIVE_CHUNK: usize = 320 * 1024;
/// Largest body Graph accepts for a simple (single request) upload is 4 MB.
const SIMPLE_UPLOAD_LIMIT: usize = 4_000_000;

#[derive(Clone, Serialize, Deserialize)]
pub struct OneDriveConfig {
    pub client_id: String,
    pub client_secret: String,
    pub refresh_token: String,
    pub drive_id: String,
    pub root_item_id: String,
}

impl std::fmt::Debug for OneDriveConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OneDriveConfig")
            .field("client_id", &self.client_id)
            .field("client_secret", &"<redacted>")
            .field("refresh_token", &"<redacted>")
            .field("drive_id", &self.drive_id)
            .field("root_item_id", &self.root_item_id)
            .finish()
    }
}

/// Service URLs used by [`OneDriveDestination`]. Override only to point tests or a proxy
/// at a different host.
#[derive(Debug, Clone)]
pub struct OneDriveEndpoints {
    pub token_url: String,
    pub graph_url: String,
}

impl Default for OneDriveEndpoints {
    fn default() -> Self {
        Self {
            token_url: TOKEN_URL.to_owned(),
            graph_url: GRAPH.to_owned(),
        }
    }
}

#[derive(Clone)]
pub struct OneDriveDestination {
    config: OneDriveConfig,
    endpoints: OneDriveEndpoints,
    http: Arc<reqwest::Client>,
    token: Arc<Mutex<Option<(String, Instant)>>>,
    /// Folder path (relative to the root item) -> item ID.
    folders: Arc<StdMutex<HashMap<String, String>>>,
    /// Object key -> item ID, so a file is looked up once rather than once per chunk.
    files: Arc<StdMutex<HashMap<String, String>>>,
}

fn permanent<E: std::fmt::Display>(error: E) -> DestinationFailure {
    DestinationFailure::permanent(error.to_string())
}

fn transient<E: std::fmt::Display>(error: E) -> DestinationFailure {
    DestinationFailure::transient(error.to_string())
}

fn parent_of(key: &str) -> String {
    key.rsplit_once('/')
        .map(|(parent, _)| parent)
        .unwrap_or("")
        .to_owned()
}

fn name_of(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

/// Percent-encode each segment of a path so names with spaces, `#`, `%` or `?` stay literal.
fn encode_path(path: &str) -> String {
    path.split('/')
        .filter(|part| !part.is_empty())
        .map(|part| urlencoding::encode(part).into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn item_id(value: &serde_json::Value) -> Option<String> {
    value
        .get("id")
        .and_then(|id| id.as_str())
        .map(str::to_owned)
}

impl OneDriveDestination {
    pub fn new(config: OneDriveConfig) -> Self {
        Self::with_endpoints(config, OneDriveEndpoints::default())
    }

    pub fn with_endpoints(config: OneDriveConfig, endpoints: OneDriveEndpoints) -> Self {
        Self {
            config,
            endpoints,
            http: Arc::new(
                super::http::build_http_client().expect("failed to build OneDrive HTTP client"),
            ),
            token: Arc::new(Mutex::new(None)),
            folders: Arc::new(StdMutex::new(HashMap::new())),
            files: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    fn items_url(&self) -> String {
        format!(
            "{}/drives/{}/items",
            self.endpoints.graph_url, self.config.drive_id
        )
    }

    async fn access_token(&self) -> DestinationResult<String> {
        let mut cached = self.token.lock().await;
        if let Some((token, expires)) = cached.as_ref() {
            if *expires > Instant::now() {
                return Ok(token.clone());
            }
        }
        let body = format!(
            "grant_type=refresh_token&refresh_token={}&client_id={}&client_secret={}",
            urlencoding::encode(&self.config.refresh_token),
            urlencoding::encode(&self.config.client_id),
            urlencoding::encode(&self.config.client_secret),
        );
        let response = self
            .http
            .post(&self.endpoints.token_url)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(body)
            .send()
            .await
            .map_err(transient)?;
        let status = response.status();
        if !status.is_success() {
            return Err(failure_for_status(status, "Microsoft token refresh failed"));
        }
        let value: serde_json::Value =
            serde_json::from_str(&response.text().await.map_err(transient)?).map_err(permanent)?;
        let token = value
            .get("access_token")
            .and_then(|token| token.as_str())
            .ok_or_else(|| permanent("Microsoft token response has no access_token"))?
            .to_owned();
        let lifetime = value
            .get("expires_in")
            .and_then(|seconds| seconds.as_i64())
            .unwrap_or(3600)
            .saturating_sub(60)
            .max(30);
        *cached = Some((
            token.clone(),
            Instant::now() + Duration::from_secs(lifetime as u64),
        ));
        Ok(token)
    }

    /// Send an authenticated Graph request and return the raw response.
    async fn authorized(
        &self,
        method: reqwest::Method,
        url: &str,
        headers: Vec<(&'static str, String)>,
        body: Option<Vec<u8>>,
    ) -> DestinationResult<reqwest::Response> {
        let token = self.access_token().await?;
        let mut request = self.http.request(method, url).bearer_auth(token);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if let Some(body) = body {
            request = request.body(body);
        }
        request.send().await.map_err(transient)
    }

    /// GET a Graph item. `Ok(None)` means 404, i.e. confirmed missing.
    async fn get_item(&self, url: &str) -> DestinationResult<Option<serde_json::Value>> {
        let response = self
            .authorized(reqwest::Method::GET, url, Vec::new(), None)
            .await?;
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(failure_for_status(status, "OneDrive lookup failed"));
        }
        let text = response.text().await.map_err(transient)?;
        serde_json::from_str(&text).map(Some).map_err(permanent)
    }

    /// Look an item up by its path below the root item, without creating anything.
    async fn item_by_path(&self, path: &str) -> DestinationResult<Option<serde_json::Value>> {
        let encoded = encode_path(path);
        if encoded.is_empty() {
            return self
                .get_item(&format!(
                    "{}/{}",
                    self.items_url(),
                    self.config.root_item_id
                ))
                .await;
        }
        self.get_item(&format!(
            "{}/{}:/{encoded}",
            self.items_url(),
            self.config.root_item_id
        ))
        .await
    }

    async fn find_folder(&self, path: &str) -> DestinationResult<Option<String>> {
        if path.split('/').all(str::is_empty) {
            return Ok(Some(self.config.root_item_id.clone()));
        }
        if let Some(id) = self.folders.lock().unwrap().get(path).cloned() {
            return Ok(Some(id));
        }
        let found = self.item_by_path(path).await?.as_ref().and_then(item_id);
        if let Some(id) = &found {
            self.folders
                .lock()
                .unwrap()
                .insert(path.to_owned(), id.clone());
        }
        Ok(found)
    }

    /// Create `name` below `parent`. A 409 means another writer created it first, so the
    /// existing folder is fetched instead.
    async fn create_folder(
        &self,
        parent: &str,
        name: &str,
        path: &str,
    ) -> DestinationResult<String> {
        let body = serde_json::json!({
            "name": name,
            "folder": {},
            "@microsoft.graph.conflictBehavior": "fail"
        });
        let response = self
            .authorized(
                reqwest::Method::POST,
                &format!("{}/{parent}/children", self.items_url()),
                vec![("Content-Type", "application/json".to_owned())],
                Some(serde_json::to_vec(&body).map_err(permanent)?),
            )
            .await?;
        let status = response.status();
        if status == reqwest::StatusCode::CONFLICT {
            return self
                .item_by_path(path)
                .await?
                .as_ref()
                .and_then(item_id)
                .ok_or_else(|| transient("OneDrive folder conflict but folder not found"));
        }
        if !status.is_success() {
            return Err(failure_for_status(status, "OneDrive folder create failed"));
        }
        let value: serde_json::Value =
            serde_json::from_str(&response.text().await.map_err(transient)?).map_err(permanent)?;
        item_id(&value).ok_or_else(|| permanent("OneDrive folder response has no id"))
    }

    async fn ensure_folder(&self, path: &str) -> DestinationResult<String> {
        let mut parent = self.config.root_item_id.clone();
        let mut walked = String::new();
        for component in path.split('/').filter(|part| !part.is_empty()) {
            if !walked.is_empty() {
                walked.push('/');
            }
            walked.push_str(component);
            parent = match self.find_folder(&walked).await? {
                Some(id) => id,
                None => {
                    let id = self.create_folder(&parent, component, &walked).await?;
                    self.folders
                        .lock()
                        .unwrap()
                        .insert(walked.clone(), id.clone());
                    id
                }
            };
        }
        Ok(parent)
    }

    /// Resolve a key to an item ID without creating anything; `Ok(None)` only when the item
    /// or one of its folders is confirmed missing. Successful lookups are cached.
    async fn lookup(&self, key: &str) -> DestinationResult<Option<String>> {
        if let Some(id) = self.files.lock().unwrap().get(key).cloned() {
            return Ok(Some(id));
        }
        let found = self.item_by_path(key).await?.as_ref().and_then(item_id);
        if let Some(id) = &found {
            self.files
                .lock()
                .unwrap()
                .insert(key.to_owned(), id.clone());
        }
        Ok(found)
    }

    fn forget(&self, key: &str) {
        self.files.lock().unwrap().remove(key);
    }

    async fn create_upload_session(&self, key: &str) -> DestinationResult<String> {
        let parent_path = parent_of(key);
        let parent = self.ensure_folder(&parent_path).await?;
        let name = urlencoding::encode(name_of(key)).into_owned();
        let body = serde_json::json!({
            "item": {"@microsoft.graph.conflictBehavior": "replace"}
        });
        let response = self
            .authorized(
                reqwest::Method::POST,
                &format!("{}/{parent}:/{name}:/createUploadSession", self.items_url()),
                vec![("Content-Type", "application/json".to_owned())],
                Some(serde_json::to_vec(&body).map_err(permanent)?),
            )
            .await?;
        let status = response.status();
        if !status.is_success() {
            return Err(failure_for_status(status, "OneDrive upload session failed"));
        }
        let value: serde_json::Value =
            serde_json::from_str(&response.text().await.map_err(transient)?).map_err(permanent)?;
        value
            .get("uploadUrl")
            .and_then(|url| url.as_str())
            .map(str::to_owned)
            .ok_or_else(|| permanent("OneDrive upload session has no uploadUrl"))
    }

    /// Send one chunk to a pre-authenticated upload URL. The URL carries its own
    /// authorization, so the account bearer token is deliberately not sent to it.
    async fn put_chunk(
        &self,
        url: &str,
        start: u64,
        payload: Vec<u8>,
        total: u64,
    ) -> DestinationResult<reqwest::Response> {
        let end = start + payload.len() as u64;
        self.http
            .put(url)
            .header(
                "Content-Range",
                format!("bytes {start}-{}/{total}", end - 1),
            )
            .body(payload)
            .send()
            .await
            .map_err(transient)
    }

    /// Ask the session where it expects the next byte; used to resynchronize after a mismatch.
    async fn session_next_offset(&self, url: &str) -> DestinationResult<Option<u64>> {
        let response = self.http.get(url).send().await.map_err(transient)?;
        let status = response.status();
        if !status.is_success() {
            return Err(failure_for_status(status, "OneDrive session status failed"));
        }
        let value: serde_json::Value =
            serde_json::from_str(&response.text().await.map_err(transient)?).unwrap_or_default();
        Ok(value
            .pointer("/nextExpectedRanges/0")
            .and_then(|range| range.as_str())
            .and_then(|range| range.split('-').next())
            .and_then(|start| start.parse().ok()))
    }
}

#[async_trait]
impl DestinationProvider for OneDriveDestination {
    fn name(&self) -> &'static str {
        "onedrive"
    }

    fn part_alignment(&self) -> usize {
        ONEDRIVE_CHUNK
    }

    fn preferred_read_bytes(&self) -> usize {
        8 * 1024 * 1024
    }

    async fn test_connection(&self) -> DestinationResult<TestConnectionReport> {
        let probe = format!("probe-{}", uuid::Uuid::new_v4());
        self.write_small(&probe, b"ok".to_vec()).await?;
        let value = self.read_range(&probe, 0, 2).await?;
        self.delete(&probe).await?;
        if value == b"ok" {
            Ok(TestConnectionReport {
                ok: true,
                message: "temporary write/read/delete succeeded".into(),
            })
        } else {
            Err(DestinationFailure::permanent("probe read-back mismatch"))
        }
    }

    async fn ensure_root(&self) -> DestinationResult<()> {
        self.item_by_path("")
            .await?
            .map(|_| ())
            .ok_or_else(|| permanent("OneDrive root item not found"))
    }

    async fn object_exists(&self, key: &str) -> DestinationResult<bool> {
        Ok(self.lookup(key).await?.is_some())
    }

    async fn remote_size(&self, key: &str) -> DestinationResult<Option<u64>> {
        let Some(id) = self.lookup(key).await? else {
            return Ok(None);
        };
        Ok(self
            .get_item(&format!("{}/{id}?select=id,size", self.items_url()))
            .await?
            .and_then(|item| item.get("size").and_then(|size| size.as_u64())))
    }

    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> DestinationResult<Vec<u8>> {
        if length == 0 {
            return Ok(Vec::new());
        }
        let id = self
            .lookup(key)
            .await?
            .ok_or_else(|| permanent(format!("OneDrive object not found: {key}")))?;
        let response = self
            .authorized(
                reqwest::Method::GET,
                &format!("{}/{id}/content", self.items_url()),
                vec![(
                    "Range",
                    format!("bytes={}-{}", offset, offset + length as u64 - 1),
                )],
                None,
            )
            .await?;
        let status = response.status();
        // Reading at or past the end of the file is reported as 416; that is simply EOF.
        if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
            return Ok(Vec::new());
        }
        if !status.is_success() {
            return Err(failure_for_status(status, "OneDrive read failed"));
        }
        let body = response.bytes().await.map_err(transient)?;
        if status == reqwest::StatusCode::OK && offset > 0 {
            // The server ignored the Range header and sent the whole file.
            let start = (offset as usize).min(body.len());
            let end = (start + length).min(body.len());
            return Ok(body[start..end].to_vec());
        }
        Ok(body.to_vec())
    }

    async fn write_small_unchecked(
        &self,
        key: &str,
        bytes: Vec<u8>,
    ) -> DestinationResult<PutResult> {
        let total = bytes.len() as u64;
        if bytes.len() < SIMPLE_UPLOAD_LIMIT {
            // Simple upload handles empty files too, which an upload session cannot.
            let parent = self.ensure_folder(&parent_of(key)).await?;
            let name = urlencoding::encode(name_of(key)).into_owned();
            let response = self
                .authorized(
                    reqwest::Method::PUT,
                    &format!(
                        "{}/{parent}:/{name}:/content?@microsoft.graph.conflictBehavior=replace",
                        self.items_url()
                    ),
                    vec![("Content-Type", "application/octet-stream".to_owned())],
                    Some(bytes),
                )
                .await?;
            self.forget(key);
            return finalize(response, "OneDrive upload failed").await;
        }
        let url = self.create_upload_session(key).await?;
        let response = self.put_chunk(&url, 0, bytes, total).await?;
        self.forget(key);
        finalize(response, "OneDrive upload failed").await
    }

    async fn begin_upload(
        &self,
        key: &str,
        size: u64,
        _resume: Option<u64>,
    ) -> DestinationResult<UploadSession> {
        self.forget(key);
        let url = self.create_upload_session(key).await?;
        Ok(UploadSession {
            key: key.to_owned(),
            next_offset: 0,
            parts: Vec::new(),
            state: serde_json::json!({"url": url, "total": size}),
        })
    }

    async fn put_part(
        &self,
        session: &mut UploadSession,
        chunk: bytes::Bytes,
    ) -> DestinationResult<super::UploadedPart> {
        let url = session
            .state
            .get("url")
            .and_then(|value| value.as_str())
            .ok_or_else(|| permanent("missing OneDrive upload URL"))?
            .to_owned();
        let total = session
            .state
            .get("total")
            .and_then(|value| value.as_u64())
            .unwrap_or_default();
        let start = session.next_offset;
        let end = start + chunk.len() as u64;
        let chunk_len = chunk.len() as u64;
        if end < total && !chunk.len().is_multiple_of(ONEDRIVE_CHUNK) {
            return Err(permanent(format!(
                "OneDrive chunks must be a multiple of {ONEDRIVE_CHUNK} bytes except the last"
            )));
        }
        let response = self.put_chunk(&url, start, chunk.to_vec(), total).await?;
        let status = response.status();
        if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
            // The session expects a different offset than ours; continue from there.
            let next = self
                .session_next_offset(&url)
                .await?
                .ok_or_else(|| transient("OneDrive upload session lost its position"))?;
            session.next_offset = next;
        } else if status.is_success() {
            let text = response.text().await.map_err(transient)?;
            let value: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
            if let Some(id) = item_id(&value) {
                session.state["file_id"] = serde_json::Value::String(id);
            }
            session.next_offset = end;
        } else if status.as_u16() == 404 {
            return Err(transient("OneDrive upload session expired"));
        } else {
            return Err(failure_for_status(status, "OneDrive chunk failed"));
        }
        let part = super::UploadedPart {
            number: session.parts.len() + 1,
            size: chunk_len,
            identifier: None,
        };
        session.parts.push(part.clone());
        Ok(part)
    }

    async fn complete_upload(&self, session: UploadSession) -> DestinationResult<PutResult> {
        self.forget(&session.key);
        if let Some(id) = session.state.get("file_id").and_then(|id| id.as_str()) {
            return Ok(PutResult {
                provider_file_id: Some(id.to_owned()),
                etag: None,
            });
        }
        // The final chunk was accepted without an item in the response; look it up.
        let id = self.lookup(&session.key).await?;
        self.forget(&session.key);
        Ok(PutResult {
            provider_file_id: id,
            etag: None,
        })
    }

    async fn abort_upload(&self, session: UploadSession) -> DestinationResult<()> {
        self.forget(&session.key);
        let Some(url) = session.state.get("url").and_then(|value| value.as_str()) else {
            return Ok(());
        };
        // Cancelling an upload session is a DELETE on its pre-authenticated URL.
        let response = self.http.delete(url).send().await.map_err(transient)?;
        let status = response.status();
        if status.is_success() || status == reqwest::StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(failure_for_status(status, "OneDrive session cancel failed"))
        }
    }

    async fn delete(&self, key: &str) -> DestinationResult<()> {
        let Some(id) = self.lookup(key).await? else {
            return Ok(());
        };
        let response = self
            .authorized(
                reqwest::Method::DELETE,
                &format!("{}/{id}", self.items_url()),
                Vec::new(),
                None,
            )
            .await?;
        self.forget(key);
        let status = response.status();
        if !status.is_success() && status != reqwest::StatusCode::NOT_FOUND {
            return Err(failure_for_status(status, "OneDrive delete failed"));
        }
        Ok(())
    }
}

async fn finalize(response: reqwest::Response, what: &str) -> DestinationResult<PutResult> {
    let status = response.status();
    if !status.is_success() {
        return Err(failure_for_status(status, what));
    }
    let text = response.text().await.map_err(transient)?;
    let value: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
    Ok(PutResult {
        provider_file_id: item_id(&value),
        etag: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queue::QueueLimits;
    use crate::testing::http::{MockServer, Request, Response};
    use crate::testing::Harness;
    use std::collections::BTreeMap;

    const CHUNK: usize = ONEDRIVE_CHUNK;

    struct Item {
        name: String,
        parent: String,
        folder: bool,
        content: Vec<u8>,
    }

    struct Session {
        name: String,
        parent: String,
        data: Vec<u8>,
        total: usize,
    }

    #[derive(Default)]
    struct Graph {
        next: usize,
        items: BTreeMap<String, Item>,
        sessions: BTreeMap<String, Session>,
        /// Folder names that "another client" creates between our lookup and our create.
        race_folder: Option<String>,
        cancelled: Vec<String>,
        folder_posts: usize,
        simple_uploads: usize,
        fail_status: Option<u16>,
    }

    impl Graph {
        fn id(&mut self, prefix: &str) -> String {
            self.next += 1;
            format!("{prefix}{}", self.next)
        }

        fn child(&self, parent: &str, name: &str) -> Option<String> {
            self.items
                .iter()
                .find(|(_, item)| item.parent == parent && item.name == name)
                .map(|(id, _)| id.clone())
        }

        /// Resolve `root:/a/b/c`, the form the provider uses for lookups.
        fn by_path(&self, root: &str, path: &str) -> Option<String> {
            let mut current = root.to_owned();
            for segment in path.split('/').filter(|p| !p.is_empty()) {
                let name = urlencoding::decode(segment).unwrap().into_owned();
                current = self.child(&current, &name)?;
            }
            Some(current)
        }
    }

    fn json(status: u16, value: serde_json::Value) -> Response {
        Response::new(status).json(value)
    }

    fn graph_server(
        state: Arc<std::sync::Mutex<Graph>>,
    ) -> impl Fn(&Request) -> Response + Send + Sync + 'static {
        move |request: &Request| {
            let mut graph = state.lock().unwrap();
            let base = format!("http://{}", request.header("host").unwrap());
            let path = request.path().to_owned();
            if path == "/token" {
                return json(
                    200,
                    serde_json::json!({"access_token": "tok", "expires_in": 3600}),
                );
            }
            if let Some(session) = path.strip_prefix("/upload/") {
                // Pre-authenticated upload URL: it must not be given account credentials.
                let id = session.to_owned();
                match request.method.as_str() {
                    "DELETE" => {
                        graph.cancelled.push(id.clone());
                        graph.sessions.remove(&id);
                        return Response::new(204);
                    }
                    "GET" => {
                        let stored = graph.sessions[&id].data.len();
                        return json(
                            200,
                            serde_json::json!({"nextExpectedRanges": [format!("{stored}-")]}),
                        );
                    }
                    _ => {}
                }
                let range = request.header("content-range").unwrap().to_owned();
                let (span, total) = range.trim_start_matches("bytes ").split_once('/').unwrap();
                let (start, end) = span.split_once('-').unwrap();
                let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
                let session = graph.sessions.get_mut(&id).unwrap();
                let total: usize = total.parse().unwrap();
                if session.total == 0 {
                    // The first chunk fixes the total for the whole session.
                    session.total = total;
                }
                assert_eq!(
                    total, session.total,
                    "the total must stay the real file size"
                );
                if start != session.data.len() {
                    return Response::new(416);
                }
                if end + 1 < session.total && !request.body.len().is_multiple_of(CHUNK) {
                    return Response::new(400).body("chunk is not a multiple of 320 KiB");
                }
                session.data.extend_from_slice(&request.body);
                if session.data.len() < session.total {
                    return json(
                        202,
                        serde_json::json!({"nextExpectedRanges": [format!("{}-", session.data.len())]}),
                    );
                }
                let (name, parent, data) = (
                    session.name.clone(),
                    session.parent.clone(),
                    session.data.clone(),
                );
                let item = graph.id("item");
                graph.items.insert(
                    item.clone(),
                    Item {
                        name,
                        parent,
                        folder: false,
                        content: data,
                    },
                );
                return json(201, serde_json::json!({"id": item}));
            }
            if let Some(status) = graph.fail_status {
                return Response::new(status).body("SECRET-BODY-TEXT");
            }
            let rest = path
                .strip_prefix("/v1.0/drives/drv/items/")
                .expect("graph path");
            match request.method.as_str() {
                "GET" if rest.contains(":/") => {
                    let (root, tail) = rest.split_once(":/").unwrap();
                    match graph.by_path(root, tail) {
                        Some(id) => json(200, serde_json::json!({"id": id})),
                        None => Response::new(404),
                    }
                }
                "GET" if rest.ends_with("/content") => {
                    let id = rest.trim_end_matches("/content");
                    let Some(item) = graph.items.get(id) else {
                        return Response::new(404);
                    };
                    let range = request.header("range").unwrap();
                    let (start, end) = range.trim_start_matches("bytes=").split_once('-').unwrap();
                    let start: usize = start.parse().unwrap();
                    if start >= item.content.len() {
                        return Response::new(416);
                    }
                    let end = (end.parse::<usize>().unwrap() + 1).min(item.content.len());
                    Response::new(206).body(item.content[start..end].to_vec())
                }
                "GET" => match graph.items.get(rest.split('?').next().unwrap()) {
                    Some(item) => json(
                        200,
                        serde_json::json!({"id": rest, "size": item.content.len()}),
                    ),
                    None if rest == "root" => json(200, serde_json::json!({"id": "root"})),
                    None => Response::new(404),
                },
                "POST" if rest.ends_with("/children") => {
                    let parent = rest.trim_end_matches("/children").to_owned();
                    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                    let name = body["name"].as_str().unwrap().to_owned();
                    graph.folder_posts += 1;
                    if graph.race_folder.as_deref() == Some(name.as_str()) {
                        graph.race_folder = None;
                        let id = graph.id("dir");
                        graph.items.insert(
                            id,
                            Item {
                                name,
                                parent,
                                folder: true,
                                content: Vec::new(),
                            },
                        );
                        return Response::new(409).body("nameAlreadyExists");
                    }
                    if graph.child(&parent, &name).is_some() {
                        return Response::new(409).body("nameAlreadyExists");
                    }
                    let id = graph.id("dir");
                    graph.items.insert(
                        id.clone(),
                        Item {
                            name,
                            parent,
                            folder: true,
                            content: Vec::new(),
                        },
                    );
                    json(201, serde_json::json!({"id": id}))
                }
                "POST" if rest.ends_with(":/createUploadSession") => {
                    let (parent, name) = rest
                        .trim_end_matches(":/createUploadSession")
                        .split_once(":/")
                        .unwrap();
                    let session = graph.id("sess");
                    let total = 0;
                    graph.sessions.insert(
                        session.clone(),
                        Session {
                            name: urlencoding::decode(name).unwrap().into_owned(),
                            parent: parent.to_owned(),
                            data: Vec::new(),
                            total,
                        },
                    );
                    json(
                        200,
                        serde_json::json!({"uploadUrl": format!("{base}/upload/{session}")}),
                    )
                }
                "PUT" if rest.ends_with(":/content") || rest.contains(":/content?") => {
                    let (parent, name) = rest
                        .split(":/content")
                        .next()
                        .unwrap()
                        .split_once(":/")
                        .unwrap();
                    graph.simple_uploads += 1;
                    let name = urlencoding::decode(name).unwrap().into_owned();
                    let id = match graph.child(parent, &name) {
                        Some(id) => id,
                        None => graph.id("item"),
                    };
                    graph.items.insert(
                        id.clone(),
                        Item {
                            name,
                            parent: parent.to_owned(),
                            folder: false,
                            content: request.body.clone(),
                        },
                    );
                    json(201, serde_json::json!({"id": id}))
                }
                "DELETE" => {
                    graph.items.remove(rest);
                    Response::new(204)
                }
                other => panic!("unexpected request {other:?} {}", request.target),
            }
        }
    }

    fn destination(server: &MockServer) -> OneDriveDestination {
        OneDriveDestination::with_endpoints(
            OneDriveConfig {
                client_id: "cid".into(),
                client_secret: "csecret".into(),
                refresh_token: "rtoken".into(),
                drive_id: "drv".into(),
                root_item_id: "root".into(),
            },
            OneDriveEndpoints {
                token_url: format!("{}/token", server.url),
                graph_url: format!("{}/v1.0", server.url),
            },
        )
    }

    async fn start() -> (
        Arc<std::sync::Mutex<Graph>>,
        MockServer,
        OneDriveDestination,
    ) {
        let state = Arc::new(std::sync::Mutex::new(Graph::default()));
        let server = MockServer::start(graph_server(state.clone())).await;
        let destination = destination(&server);
        (state, server, destination)
    }

    fn payload(len: usize) -> Vec<u8> {
        (0..len).map(|n| (n % 251) as u8).collect()
    }

    #[tokio::test]
    async fn chunks_never_carry_the_account_bearer_token() {
        let (state, server, destination) = start().await;
        let data = payload(CHUNK * 2 + 1000);
        let mut session = destination
            .begin_upload("a/b.mp4", data.len() as u64, Some(0))
            .await
            .unwrap();
        for piece in data.chunks(CHUNK * 2) {
            destination
                .put_part(&mut session, bytes::Bytes::copy_from_slice(piece))
                .await
                .unwrap();
        }
        let result = destination.complete_upload(session).await.unwrap();
        assert!(
            result.provider_file_id.is_some(),
            "the id comes from the final response"
        );

        let requests = server.requests();
        let chunks: Vec<_> = requests
            .iter()
            .filter(|r| r.path().starts_with("/upload/"))
            .collect();
        assert_eq!(chunks.len(), 2);
        for request in chunks {
            assert!(
                request.header("authorization").is_none(),
                "pre-authenticated URLs take no Bearer token"
            );
        }
        // Graph API calls do authenticate.
        assert!(requests
            .iter()
            .any(|r| r.path().ends_with("createUploadSession")
                && r.header("authorization") == Some("Bearer tok")));
        let graph = state.lock().unwrap();
        assert!(graph
            .items
            .values()
            .any(|i| i.name == "b.mp4" && i.content == data));
    }

    #[tokio::test]
    async fn queue_uploads_320_kib_aligned_chunks_and_verifies() {
        let (state, _server, destination) = start().await;
        let data = payload(1_000_000);
        let harness = Harness::new();
        harness.add_meeting("m", Some("5"), "T", &[("a.mp4", &data)]);
        let report = harness
            .queue(
                Arc::new(destination),
                QueueLimits {
                    chunk_bytes: 400_000,
                    max_attempts: 3,
                    base_retry_seconds: 0,
                    max_retry_seconds: 0,
                    ..Default::default()
                },
            )
            .run_until_idle()
            .await
            .unwrap();
        assert_eq!(
            (report.verified, report.failed, report.manifested),
            (1, 0, 1)
        );
        let graph = state.lock().unwrap();
        let key = harness.jobs()[0].destination_key.clone().unwrap();
        let name = key.rsplit('/').next().unwrap();
        assert_eq!(
            graph
                .items
                .values()
                .find(|i| i.name == name)
                .unwrap()
                .content,
            data
        );
    }

    #[tokio::test]
    async fn empty_documents_are_written_as_empty_files() {
        let (state, _server, destination) = start().await;
        destination
            .write_small("notes/empty.txt", Vec::new())
            .await
            .unwrap();
        let graph = state.lock().unwrap();
        let item = graph
            .items
            .values()
            .find(|i| i.name == "empty.txt")
            .unwrap();
        assert!(
            item.content.is_empty(),
            "no placeholder byte may be written"
        );
    }

    #[tokio::test]
    async fn a_folder_created_by_another_client_is_reused_after_a_409() {
        let (state, _server, destination) = start().await;
        state.lock().unwrap().race_folder = Some("2026".into());
        destination
            .write_small("2026/12/doc.json", b"{}".to_vec())
            .await
            .unwrap();
        let graph = state.lock().unwrap();
        let years = graph
            .items
            .values()
            .filter(|i| i.folder && i.name == "2026")
            .count();
        assert_eq!(years, 1, "the racing folder is adopted, not duplicated");
        assert!(graph.items.values().any(|i| i.name == "doc.json"));
    }

    #[tokio::test]
    async fn names_are_percent_encoded_in_urls() {
        let (state, _server, destination) = start().await;
        destination
            .write_small("Team #1/50% done?.json", b"{}".to_vec())
            .await
            .unwrap();
        {
            let graph = state.lock().unwrap();
            assert!(graph
                .items
                .values()
                .any(|i| i.folder && i.name == "Team #1"));
            assert!(graph.items.values().any(|i| i.name == "50% done?.json"));
        }
        assert!(destination
            .object_exists("Team #1/50% done?.json")
            .await
            .unwrap());
        assert!(!destination
            .object_exists("Team #1/other.json")
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn a_file_is_looked_up_once_not_once_per_chunk() {
        let (state, server, destination) = start().await;
        let data = payload(100_000);
        destination
            .write_small("a/b/file.bin", data.clone())
            .await
            .unwrap();
        let reader = self::destination(&server);
        let lookups_before = server.count(|r| r.method == "GET" && r.target.contains(":/"));
        assert!(reader.object_exists("a/b/file.bin").await.unwrap());
        assert_eq!(
            reader.remote_size("a/b/file.bin").await.unwrap(),
            Some(100_000)
        );
        let mut read = Vec::new();
        for offset in (0..100_000).step_by(10_000) {
            read.extend(
                reader
                    .read_range("a/b/file.bin", offset as u64, 10_000)
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(read, data);
        let lookups =
            server.count(|r| r.method == "GET" && r.target.contains(":/")) - lookups_before;
        assert_eq!(lookups, 1, "a single path lookup serves every read");
        drop(state);
    }

    #[tokio::test]
    async fn existence_checks_and_deletes_never_create_folders() {
        let (state, _server, destination) = start().await;
        assert!(!destination.object_exists("x/y/z.mp4").await.unwrap());
        destination.delete("x/y/z.mp4").await.unwrap();
        let graph = state.lock().unwrap();
        assert_eq!(graph.folder_posts, 0);
        assert!(graph.items.is_empty());
    }

    #[tokio::test]
    async fn only_a_confirmed_404_means_missing() {
        let (state, _server, destination) = start().await;
        destination
            .write_small("f.bin", b"x".to_vec())
            .await
            .unwrap();
        let fresh = self::destination(&_server);
        state.lock().unwrap().fail_status = Some(503);
        assert!(fresh.object_exists("f.bin").await.is_err());
        for (status, permanent) in [(401_u16, true), (403, true), (429, false), (500, false)] {
            state.lock().unwrap().fail_status = Some(status);
            let error = fresh.object_exists("f.bin").await.unwrap_err();
            assert_eq!(
                matches!(error, DestinationFailure::Permanent(_)),
                permanent,
                "HTTP {status}"
            );
            assert!(!error.to_string().contains("SECRET-BODY-TEXT"));
        }
    }

    #[tokio::test]
    async fn aborting_cancels_the_upload_session() {
        let (state, server, destination) = start().await;
        let session = destination
            .begin_upload("a.mp4", 10, Some(0))
            .await
            .unwrap();
        destination.abort_upload(session).await.unwrap();
        assert_eq!(state.lock().unwrap().cancelled.len(), 1);
        assert!(server
            .requests()
            .iter()
            .filter(|r| r.method == "DELETE")
            .all(|r| r.header("authorization").is_none()));
    }

    #[tokio::test]
    async fn misaligned_non_final_chunks_are_refused_before_sending() {
        let (_state, server, destination) = start().await;
        let mut session = destination
            .begin_upload("a.mp4", 1_000_000, Some(0))
            .await
            .unwrap();
        let sent_before = server.requests().len();
        let error = destination
            .put_part(&mut session, bytes::Bytes::from(vec![0_u8; 1000]))
            .await
            .unwrap_err();
        assert!(matches!(error, DestinationFailure::Permanent(_)));
        assert_eq!(server.requests().len(), sent_before, "nothing was sent");
    }

    #[test]
    fn debug_output_never_contains_credentials() {
        let config = OneDriveConfig {
            client_id: "visible-id".into(),
            client_secret: "client-secret-value".into(),
            refresh_token: "refresh-token-value".into(),
            drive_id: "d".into(),
            root_item_id: "root".into(),
        };
        let shown = format!("{config:?}");
        assert!(!shown.contains("client-secret-value") && !shown.contains("refresh-token-value"));
    }
}
