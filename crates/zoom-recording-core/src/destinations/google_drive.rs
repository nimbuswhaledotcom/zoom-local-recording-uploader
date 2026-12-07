//! Google Drive destination using OAuth refresh tokens and resumable uploads.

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

const TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const DRIVE_API: &str = "https://www.googleapis.com/drive/v3";
const DRIVE_UPLOAD_API: &str = "https://www.googleapis.com/upload/drive/v3";

/// Drive requires every chunk of a resumable upload except the last to be a multiple of this.
const CHUNK_ALIGNMENT: usize = 256 * 1024;
const JSON_UTF8: &str = "application/json; charset=UTF-8";

#[derive(Clone, Serialize, Deserialize)]
pub struct GoogleDriveConfig {
    pub client_id: String,
    pub client_secret: String,
    pub refresh_token: String,
    pub root_folder_id: String,
}

impl std::fmt::Debug for GoogleDriveConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GoogleDriveConfig")
            .field("client_id", &self.client_id)
            .field("client_secret", &"<redacted>")
            .field("refresh_token", &"<redacted>")
            .field("root_folder_id", &self.root_folder_id)
            .finish()
    }
}

/// Service URLs used by [`GoogleDriveDestination`]. Override only to point tests or a
/// proxy at a different host.
#[derive(Debug, Clone)]
pub struct DriveEndpoints {
    pub token_url: String,
    pub api_url: String,
    pub upload_url: String,
}

impl Default for DriveEndpoints {
    fn default() -> Self {
        Self {
            token_url: TOKEN_URL.to_owned(),
            api_url: DRIVE_API.to_owned(),
            upload_url: DRIVE_UPLOAD_API.to_owned(),
        }
    }
}

#[derive(Clone)]
pub struct GoogleDriveDestination {
    config: GoogleDriveConfig,
    endpoints: DriveEndpoints,
    http: Arc<reqwest::Client>,
    token: Arc<Mutex<Option<(String, Instant)>>>,
    /// Folder path (relative to the root folder) -> folder ID.
    folders: Arc<StdMutex<HashMap<String, String>>>,
    /// Object key -> file ID, so a file is looked up once rather than once per chunk.
    files: Arc<StdMutex<HashMap<String, String>>>,
    /// Serializes folder creation: Drive happily creates duplicate folder names.
    folder_lock: Arc<Mutex<()>>,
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

fn file_name_of(key: &str) -> &str {
    key.rsplit('/').next().unwrap_or(key)
}

/// Drive IDs are URL-safe tokens. Anything else would be interpolated into a search query,
/// so refuse it rather than escape it.
fn valid_id(id: &str) -> DestinationResult<&str> {
    if !id.is_empty()
        && id.len() <= 128
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        Ok(id)
    } else {
        Err(permanent("invalid Google Drive ID"))
    }
}

impl GoogleDriveDestination {
    pub fn new(config: GoogleDriveConfig) -> Self {
        Self::with_endpoints(config, DriveEndpoints::default())
    }

    pub fn with_endpoints(config: GoogleDriveConfig, endpoints: DriveEndpoints) -> Self {
        Self {
            config,
            endpoints,
            http: Arc::new(
                super::http::build_http_client().expect("failed to build Google Drive HTTP client"),
            ),
            token: Arc::new(Mutex::new(None)),
            folders: Arc::new(StdMutex::new(HashMap::new())),
            files: Arc::new(StdMutex::new(HashMap::new())),
            folder_lock: Arc::new(Mutex::new(())),
        }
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
            return Err(failure_for_status(status, "Google token refresh failed"));
        }
        let value: serde_json::Value =
            serde_json::from_str(&response.text().await.map_err(transient)?).map_err(permanent)?;
        let token = value
            .get("access_token")
            .and_then(|token| token.as_str())
            .ok_or_else(|| permanent("Google token response has no access_token"))?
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

    async fn get_json(&self, url: &str, what: &str) -> DestinationResult<serde_json::Value> {
        let response = self
            .request(reqwest::Method::GET, url, Vec::new(), Vec::new())
            .await?;
        let status = response.status();
        if !status.is_success() {
            return Err(failure_for_status(status, what));
        }
        let text = response.text().await.map_err(transient)?;
        serde_json::from_str(&text).map_err(permanent)
    }

    async fn request(
        &self,
        method: reqwest::Method,
        url: &str,
        headers: Vec<(&'static str, String)>,
        body: Vec<u8>,
    ) -> DestinationResult<reqwest::Response> {
        let token = self.access_token().await?;
        let mut request = self.http.request(method, url).bearer_auth(token);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if !body.is_empty() {
            request = request.body(body);
        }
        request.send().await.map_err(transient)
    }

    async fn find_child(&self, parent: &str, name: &str) -> DestinationResult<Option<String>> {
        let parent = valid_id(parent)?;
        let escaped_name = name.replace('\\', "\\\\").replace('\'', "\\'");
        let query =
            format!("name = '{escaped_name}' and '{parent}' in parents and trashed = false");
        let url = format!(
            "{}/files?q={}&fields=files(id)&pageSize=1&orderBy=createdTime&supportsAllDrives=true&includeItemsFromAllDrives=true",
            self.endpoints.api_url,
            urlencoding::encode(&query)
        );
        let value = self.get_json(&url, "Google Drive search failed").await?;
        Ok(value
            .pointer("/files/0/id")
            .and_then(|id| id.as_str())
            .map(str::to_owned))
    }

    async fn create_folder(&self, parent: &str, name: &str) -> DestinationResult<String> {
        let body = serde_json::json!({
            "name": name,
            "mimeType": "application/vnd.google-apps.folder",
            "parents": [parent],
        });
        let response = self
            .request(
                reqwest::Method::POST,
                &format!(
                    "{}/files?fields=id&supportsAllDrives=true",
                    self.endpoints.api_url
                ),
                vec![("Content-Type", JSON_UTF8.to_owned())],
                serde_json::to_vec(&body).map_err(permanent)?,
            )
            .await?;
        let status = response.status();
        if !status.is_success() {
            return Err(failure_for_status(status, "Google folder create failed"));
        }
        let value: serde_json::Value =
            serde_json::from_str(&response.text().await.map_err(transient)?).map_err(permanent)?;
        value
            .get("id")
            .and_then(|id| id.as_str())
            .map(str::to_owned)
            .ok_or_else(|| permanent("Google folder response has no id"))
    }

    /// Find or create the folder for `path`, caching every level.
    async fn ensure_folder(&self, path: &str) -> DestinationResult<String> {
        let _guard = self.folder_lock.lock().await;
        let mut parent = self.config.root_folder_id.clone();
        let mut walked = String::new();
        for component in path.split('/').filter(|part| !part.is_empty()) {
            if !walked.is_empty() {
                walked.push('/');
            }
            walked.push_str(component);
            let cached = self.folders.lock().unwrap().get(&walked).cloned();
            parent = match cached {
                Some(id) => id,
                None => {
                    let id = match self.find_child(&parent, component).await? {
                        Some(id) => id,
                        None => self.create_folder(&parent, component).await?,
                    };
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

    /// Look a folder up without creating it. `Ok(None)` means it does not exist.
    async fn find_folder(&self, path: &str) -> DestinationResult<Option<String>> {
        let mut parent = self.config.root_folder_id.clone();
        let mut walked = String::new();
        for component in path.split('/').filter(|part| !part.is_empty()) {
            if !walked.is_empty() {
                walked.push('/');
            }
            walked.push_str(component);
            let cached = self.folders.lock().unwrap().get(&walked).cloned();
            parent = match cached {
                Some(id) => id,
                None => match self.find_child(&parent, component).await? {
                    Some(id) => {
                        self.folders
                            .lock()
                            .unwrap()
                            .insert(walked.clone(), id.clone());
                        id
                    }
                    None => return Ok(None),
                },
            };
        }
        Ok(Some(parent))
    }

    /// Resolve a key to a file ID without creating anything. `Ok(None)` is returned only
    /// when the file or one of its folders is confirmed missing; any other failure is an
    /// error. Successful lookups are cached.
    async fn lookup(&self, key: &str) -> DestinationResult<Option<String>> {
        if let Some(id) = self.files.lock().unwrap().get(key).cloned() {
            return Ok(Some(id));
        }
        let Some(parent) = self.find_folder(&parent_of(key)).await? else {
            return Ok(None);
        };
        let found = self.find_child(&parent, file_name_of(key)).await?;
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

    /// Start a resumable session that creates the file, or replaces the contents of the
    /// existing file with the same name so a retry never leaves a duplicate behind.
    async fn start_resumable(&self, key: &str, total: u64) -> DestinationResult<String> {
        let parent = self.ensure_folder(&parent_of(key)).await?;
        let existing = self.find_child(&parent, file_name_of(key)).await?;
        let headers = vec![
            ("Content-Type", JSON_UTF8.to_owned()),
            (
                "X-Upload-Content-Type",
                "application/octet-stream".to_owned(),
            ),
            ("X-Upload-Content-Length", total.to_string()),
        ];
        let (method, url, metadata) = match &existing {
            Some(id) => (
                reqwest::Method::PATCH,
                format!(
                    "{}/files/{}?uploadType=resumable&supportsAllDrives=true&fields=id",
                    self.endpoints.upload_url,
                    valid_id(id)?
                ),
                serde_json::json!({"name": file_name_of(key)}),
            ),
            None => (
                reqwest::Method::POST,
                format!(
                    "{}/files?uploadType=resumable&supportsAllDrives=true&fields=id",
                    self.endpoints.upload_url
                ),
                serde_json::json!({"name": file_name_of(key), "parents": [parent]}),
            ),
        };
        let response = self
            .request(
                method,
                &url,
                headers,
                serde_json::to_vec(&metadata).map_err(permanent)?,
            )
            .await?;
        let status = response.status();
        if !status.is_success() {
            return Err(failure_for_status(
                status,
                "Google upload initiation failed",
            ));
        }
        if let Some(id) = existing {
            self.files.lock().unwrap().insert(key.to_owned(), id);
        } else {
            self.forget(key);
        }
        response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
            .ok_or_else(|| permanent("Google upload response has no Location"))
    }
}

#[async_trait]
impl DestinationProvider for GoogleDriveDestination {
    fn name(&self) -> &'static str {
        "google_drive"
    }

    fn part_alignment(&self) -> usize {
        CHUNK_ALIGNMENT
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
        let id = valid_id(&self.config.root_folder_id)?;
        self.get_json(
            &format!(
                "{}/files/{id}?fields=id&supportsAllDrives=true",
                self.endpoints.api_url
            ),
            "Google Drive root folder check failed",
        )
        .await
        .map(|_| ())
    }

    async fn object_exists(&self, key: &str) -> DestinationResult<bool> {
        Ok(self.lookup(key).await?.is_some())
    }

    async fn remote_size(&self, key: &str) -> DestinationResult<Option<u64>> {
        let Some(id) = self.lookup(key).await? else {
            return Ok(None);
        };
        let value = self
            .get_json(
                &format!(
                    "{}/files/{}?fields=size&supportsAllDrives=true",
                    self.endpoints.api_url,
                    valid_id(&id)?
                ),
                "Google Drive size lookup failed",
            )
            .await?;
        Ok(value
            .get("size")
            .and_then(|size| size.as_str())
            .and_then(|size| size.parse().ok()))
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
            .ok_or_else(|| permanent(format!("Google Drive object not found: {key}")))?;
        let response = self
            .request(
                reqwest::Method::GET,
                &format!(
                    "{}/files/{}?alt=media&supportsAllDrives=true",
                    self.endpoints.api_url,
                    valid_id(&id)?
                ),
                vec![(
                    "Range",
                    format!("bytes={}-{}", offset, offset + length as u64 - 1),
                )],
                Vec::new(),
            )
            .await?;
        let status = response.status();
        // Reading at or past the end of the file is reported as 416; that is simply EOF.
        if status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
            return Ok(Vec::new());
        }
        if !status.is_success() {
            return Err(failure_for_status(status, "Google read failed"));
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
        let parent = self.ensure_folder(&parent_of(key)).await?;
        if let Some(id) = self.find_child(&parent, file_name_of(key)).await? {
            self.files
                .lock()
                .unwrap()
                .insert(key.to_owned(), id.clone());
            let response = self
                .request(
                    reqwest::Method::PATCH,
                    &format!(
                        "{}/files/{}?uploadType=media&supportsAllDrives=true&fields=id",
                        self.endpoints.upload_url,
                        valid_id(&id)?
                    ),
                    vec![("Content-Type", "application/octet-stream".to_owned())],
                    bytes,
                )
                .await?;
            return finalize_response(response).await;
        }
        let total = bytes.len() as u64;
        let location = self.start_resumable(key, total).await?;
        let content_range = if total == 0 {
            "bytes */0".to_owned()
        } else {
            format!("bytes 0-{}/{}", total - 1, total)
        };
        let response = self
            .request(
                reqwest::Method::PUT,
                &location,
                vec![("Content-Range", content_range)],
                bytes,
            )
            .await?;
        let result = finalize_response(response).await?;
        self.forget(key);
        Ok(result)
    }

    async fn begin_upload(
        &self,
        key: &str,
        size: u64,
        _resume: Option<u64>,
    ) -> DestinationResult<UploadSession> {
        let location = self.start_resumable(key, size).await?;
        Ok(UploadSession {
            key: key.to_owned(),
            next_offset: 0,
            parts: Vec::new(),
            state: serde_json::json!({"location": location, "total": size}),
        })
    }

    async fn put_part(
        &self,
        session: &mut UploadSession,
        chunk: bytes::Bytes,
    ) -> DestinationResult<super::UploadedPart> {
        let location = session
            .state
            .get("location")
            .and_then(|value| value.as_str())
            .ok_or_else(|| permanent("missing Google upload URL"))?
            .to_owned();
        let total = session
            .state
            .get("total")
            .and_then(|value| value.as_u64())
            .unwrap_or_default();
        let start = session.next_offset;
        let end = start + chunk.len() as u64;
        let chunk_len = chunk.len() as u64;
        let response = self
            .request(
                reqwest::Method::PUT,
                &location,
                vec![(
                    "Content-Range",
                    format!("bytes {start}-{}/{total}", end - 1),
                )],
                chunk.to_vec(),
            )
            .await?;
        let status = response.status();
        if status.as_u16() == 308 {
            // Resume Incomplete: `Range: bytes=0-N` says how much the server has stored,
            // which can be less than was just sent. No header means nothing is stored.
            session.next_offset = response
                .headers()
                .get(reqwest::header::RANGE)
                .and_then(|value| value.to_str().ok())
                .and_then(|range| range.rsplit('-').next())
                .and_then(|last| last.trim().parse::<u64>().ok())
                .map(|last| last + 1)
                .unwrap_or(0);
        } else if status.is_success() {
            let text = response.text().await.map_err(transient)?;
            let value: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
            session.state["file_id"] = value.get("id").cloned().unwrap_or_default();
            session.next_offset = total;
        } else if status.as_u16() == 404 || status.as_u16() == 410 {
            // The session URL expired; a fresh attempt will start a new session.
            return Err(transient("Google upload session expired"));
        } else {
            return Err(failure_for_status(status, "Google chunk failed"));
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
        let location = session
            .state
            .get("location")
            .and_then(|value| value.as_str())
            .ok_or_else(|| permanent("missing Google upload URL"))?;
        let total = session
            .state
            .get("total")
            .and_then(|value| value.as_u64())
            .unwrap_or_default();
        let response = self
            .request(
                reqwest::Method::PUT,
                location,
                vec![("Content-Range", format!("bytes */{total}"))],
                Vec::new(),
            )
            .await?;
        finalize_response(response).await
    }

    async fn delete(&self, key: &str) -> DestinationResult<()> {
        let Some(id) = self.lookup(key).await? else {
            return Ok(());
        };
        let response = self
            .request(
                reqwest::Method::DELETE,
                &format!(
                    "{}/files/{}?supportsAllDrives=true",
                    self.endpoints.api_url,
                    valid_id(&id)?
                ),
                Vec::new(),
                Vec::new(),
            )
            .await?;
        self.forget(key);
        let status = response.status();
        if !status.is_success() && status != reqwest::StatusCode::NOT_FOUND {
            return Err(failure_for_status(status, "Google delete failed"));
        }
        Ok(())
    }
}

async fn finalize_response(response: reqwest::Response) -> DestinationResult<PutResult> {
    let status = response.status();
    if !status.is_success() {
        return Err(failure_for_status(status, "Google upload failed"));
    }
    let text = response.text().await.map_err(transient)?;
    let value: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
    Ok(PutResult {
        provider_file_id: value
            .get("id")
            .and_then(|id| id.as_str())
            .map(str::to_owned),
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

    const ALIGN: usize = 256 * 1024;

    struct Entry {
        name: String,
        parent: String,
        folder: bool,
        content: Vec<u8>,
    }

    struct Session {
        /// Existing file being replaced, if any.
        target: Option<String>,
        name: String,
        parent: String,
        data: Vec<u8>,
        total: usize,
    }

    #[derive(Default)]
    struct Drive {
        next: usize,
        files: BTreeMap<String, Entry>,
        sessions: BTreeMap<String, Session>,
        /// The next chunk is only partially committed (this many bytes).
        commit_limit_once: Option<usize>,
        /// Every chunk is acknowledged with `308` and no `Range`: nothing is ever stored.
        forget_chunks: bool,
        /// Chunk `PUT`s received.
        chunk_puts: usize,
        fail_list_with: Option<u16>,
        list_queries: Vec<String>,
        folder_creates: usize,
        starts: Vec<Request>,
        patches: usize,
    }

    impl Drive {
        fn id(&mut self, prefix: &str) -> String {
            self.next += 1;
            format!("{prefix}{}", self.next)
        }

        fn named(&self, parent: &str, name: &str) -> Option<String> {
            self.files
                .iter()
                .find(|(_, entry)| entry.parent == parent && entry.name == name)
                .map(|(id, _)| id.clone())
        }

        fn files_named(&self, name: &str) -> usize {
            self.files
                .values()
                .filter(|entry| entry.name == name && !entry.folder)
                .count()
        }
    }

    fn json(status: u16, value: serde_json::Value) -> Response {
        Response::new(status).json(value)
    }

    /// Splits `name = 'N' and 'P' in parents and trashed = false`, undoing the escaping.
    fn parse_query(q: &str) -> (String, String) {
        let rest = q.strip_prefix("name = '").expect("query shape");
        let split = rest.find("' and '").expect("query shape");
        let name = rest[..split].replace("\\'", "'").replace("\\\\", "\\");
        let parent = rest[split + 7..]
            .split("' in parents")
            .next()
            .unwrap()
            .to_owned();
        (name, parent)
    }

    fn drive_server(
        state: Arc<std::sync::Mutex<Drive>>,
    ) -> impl Fn(&Request) -> Response + Send + Sync + 'static {
        move |request: &Request| {
            let mut drive = state.lock().unwrap();
            let query = request.query();
            let path = request.path().to_owned();
            let base = format!("http://{}", request.header("host").unwrap());
            match (request.method.as_str(), path.as_str()) {
                ("POST", "/token") => json(
                    200,
                    serde_json::json!({"access_token": "tok", "expires_in": 3600}),
                ),
                ("GET", "/drive/v3/files") => {
                    drive.list_queries.push(query["q"].clone());
                    if let Some(status) = drive.fail_list_with {
                        return Response::new(status).body("SECRET-BODY-TEXT");
                    }
                    let (name, parent) = parse_query(&query["q"]);
                    match drive.named(&parent, &name) {
                        Some(id) => json(200, serde_json::json!({"files": [{"id": id}]})),
                        None => json(200, serde_json::json!({"files": []})),
                    }
                }
                ("POST", "/drive/v3/files") => {
                    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                    let id = drive.id("dir");
                    drive.folder_creates += 1;
                    drive.files.insert(
                        id.clone(),
                        Entry {
                            name: body["name"].as_str().unwrap().into(),
                            parent: body["parents"][0].as_str().unwrap().into(),
                            folder: true,
                            content: Vec::new(),
                        },
                    );
                    json(200, serde_json::json!({"id": id}))
                }
                ("POST", "/upload/drive/v3/files") | ("PATCH", _)
                    if path.starts_with("/upload/drive/v3/files") =>
                {
                    let existing = path
                        .strip_prefix("/upload/drive/v3/files/")
                        .map(str::to_owned);
                    if query.get("uploadType").map(String::as_str) == Some("media") {
                        drive.patches += 1;
                        let id = existing.unwrap();
                        drive.files.get_mut(&id).unwrap().content = request.body.clone();
                        return json(200, serde_json::json!({"id": id}));
                    }
                    drive.starts.push(request.clone());
                    let total: usize = request
                        .header("x-upload-content-length")
                        .unwrap()
                        .parse()
                        .unwrap();
                    let metadata: serde_json::Value =
                        serde_json::from_slice(&request.body).unwrap_or_default();
                    let session = drive.id("s");
                    if existing.is_some() {
                        drive.patches += 1;
                    }
                    let (name, parent) = match &existing {
                        Some(id) => {
                            let entry = &drive.files[id];
                            (entry.name.clone(), entry.parent.clone())
                        }
                        None => (
                            metadata["name"].as_str().unwrap_or_default().to_owned(),
                            metadata["parents"][0]
                                .as_str()
                                .unwrap_or_default()
                                .to_owned(),
                        ),
                    };
                    drive.sessions.insert(
                        session.clone(),
                        Session {
                            target: existing,
                            name,
                            parent,
                            data: Vec::new(),
                            total,
                        },
                    );
                    Response::new(200).header("Location", format!("{base}/session/{session}"))
                }
                ("PUT", _) if path.starts_with("/session/") => {
                    let id = path.trim_start_matches("/session/").to_owned();
                    let range = request.header("content-range").unwrap().to_owned();
                    let mut limit = drive.commit_limit_once.take();
                    if !range.starts_with("bytes */") {
                        drive.chunk_puts += 1;
                        if drive.forget_chunks {
                            limit = Some(0);
                        }
                    }
                    let session = drive.sessions.get_mut(&id).unwrap();
                    if range.starts_with("bytes */") {
                        // Status query: report what is stored.
                        return if session.data.len() == session.total {
                            Response::new(200).json(serde_json::json!({}))
                        } else {
                            Response::new(308)
                        };
                    }
                    let (span, total) = range.trim_start_matches("bytes ").split_once('/').unwrap();
                    let (start, end) = span.split_once('-').unwrap();
                    let (start, end): (usize, usize) =
                        (start.parse().unwrap(), end.parse().unwrap());
                    assert_eq!(total.parse::<usize>().unwrap(), session.total);
                    if start != session.data.len() {
                        return Response::new(400).body("offset does not match the stored length");
                    }
                    if end + 1 < session.total && !request.body.len().is_multiple_of(ALIGN) {
                        return Response::new(400)
                            .body("non-final chunks must be multiples of 256 KiB");
                    }
                    let keep = limit.unwrap_or(request.body.len()).min(request.body.len());
                    session.data.extend_from_slice(&request.body[..keep]);
                    if session.data.len() < session.total {
                        let mut response = Response::new(308);
                        if !session.data.is_empty() {
                            response = response
                                .header("Range", format!("bytes=0-{}", session.data.len() - 1));
                        }
                        return response;
                    }
                    let (target, name, parent, data) = (
                        session.target.clone(),
                        session.name.clone(),
                        session.parent.clone(),
                        session.data.clone(),
                    );
                    let file_id = target.unwrap_or_else(|| drive.id("file"));
                    drive.files.insert(
                        file_id.clone(),
                        Entry {
                            name,
                            parent,
                            folder: false,
                            content: data,
                        },
                    );
                    json(200, serde_json::json!({"id": file_id}))
                }
                ("GET", _) if path.starts_with("/drive/v3/files/") => {
                    let id = path.trim_start_matches("/drive/v3/files/");
                    let Some(entry) = drive.files.get(id) else {
                        return Response::new(404);
                    };
                    if query.get("alt").map(String::as_str) == Some("media") {
                        let range = request.header("range").unwrap();
                        let (start, end) =
                            range.trim_start_matches("bytes=").split_once('-').unwrap();
                        let start: usize = start.parse().unwrap();
                        if start >= entry.content.len() {
                            return Response::new(416);
                        }
                        let end = (end.parse::<usize>().unwrap() + 1).min(entry.content.len());
                        return Response::new(206).body(entry.content[start..end].to_vec());
                    }
                    json(
                        200,
                        serde_json::json!({"id": id, "size": entry.content.len().to_string()}),
                    )
                }
                ("DELETE", _) if path.starts_with("/drive/v3/files/") => {
                    drive
                        .files
                        .remove(path.trim_start_matches("/drive/v3/files/"));
                    Response::new(204)
                }
                other => panic!("unexpected request {other:?}"),
            }
        }
    }

    fn destination(server: &MockServer, root: &str) -> GoogleDriveDestination {
        GoogleDriveDestination::with_endpoints(
            GoogleDriveConfig {
                client_id: "cid".into(),
                client_secret: "csecret".into(),
                refresh_token: "rtoken".into(),
                root_folder_id: root.into(),
            },
            DriveEndpoints {
                token_url: format!("{}/token", server.url),
                api_url: format!("{}/drive/v3", server.url),
                upload_url: format!("{}/upload/drive/v3", server.url),
            },
        )
    }

    async fn start() -> (
        Arc<std::sync::Mutex<Drive>>,
        MockServer,
        GoogleDriveDestination,
    ) {
        let state = Arc::new(std::sync::Mutex::new(Drive::default()));
        let server = MockServer::start(drive_server(state.clone())).await;
        let destination = destination(&server, "root");
        (state, server, destination)
    }

    fn payload(len: usize) -> Vec<u8> {
        (0..len).map(|n| (n % 251) as u8).collect()
    }

    fn limits(chunk_bytes: usize) -> QueueLimits {
        QueueLimits {
            chunk_bytes,
            max_attempts: 3,
            base_retry_seconds: 0,
            max_retry_seconds: 0,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn queue_uploads_aligned_chunks_with_json_metadata_headers() {
        let (state, _server, destination) = start().await;
        let data = payload(1_000_000);
        let harness = Harness::new();
        harness.add_meeting("m", Some("777"), "T", &[("a.mp4", &data)]);
        // 300,000 is not a multiple of 256 KiB; the queue must round up for Drive.
        let report = harness
            .queue(Arc::new(destination), limits(300_000))
            .run_until_idle()
            .await
            .unwrap();
        assert_eq!(
            (report.verified, report.failed, report.manifested),
            (1, 0, 1)
        );

        let drive = state.lock().unwrap();
        let start = &drive.starts[0];
        assert_eq!(
            start.header("content-type"),
            Some("application/json; charset=UTF-8")
        );
        assert_eq!(start.header("x-upload-content-length"), Some("1000000"));
        assert_eq!(
            start.header("x-upload-content-type"),
            Some("application/octet-stream")
        );
        let key = harness.jobs()[0].destination_key.clone().unwrap();
        let name = key.rsplit('/').next().unwrap();
        let stored = drive
            .files
            .values()
            .find(|entry| entry.name == name)
            .unwrap();
        assert_eq!(stored.content, data);
    }

    #[tokio::test]
    async fn a_308_that_rewinds_the_offset_makes_the_queue_resend_the_missing_bytes() {
        let (state, _server, destination) = start().await;
        let data = payload(1_000_000);
        let harness = Harness::new();
        harness.add_meeting("m", Some("777"), "T", &[("a.mp4", &data)]);
        // The server stores only 100,000 bytes of the first 512 KiB chunk and says so.
        state.lock().unwrap().commit_limit_once = Some(100_000);
        let report = harness
            .queue(Arc::new(destination), limits(ALIGN))
            .run_until_idle()
            .await
            .unwrap();
        assert_eq!((report.verified, report.failed), (1, 0));
        let drive = state.lock().unwrap();
        let name = harness.jobs()[0].destination_key.clone().unwrap();
        let name = name.rsplit('/').next().unwrap().to_owned();
        assert_eq!(
            drive
                .files
                .values()
                .find(|e| e.name == name)
                .unwrap()
                .content,
            data
        );
    }

    #[tokio::test]
    async fn a_destination_that_never_advances_fails_the_attempt_instead_of_spinning_forever() {
        let (state, _server, destination) = start().await;
        let data = payload(1_000_000);
        let harness = Harness::new();
        harness.add_meeting("m", Some("777"), "T", &[("a.mp4", &data)]);
        // `308` without a `Range` header: the server claims to have stored nothing.
        state.lock().unwrap().forget_chunks = true;
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            harness
                .queue(Arc::new(destination), limits(ALIGN))
                .run_until_idle(),
        )
        .await
        .expect("a destination that stores nothing must not keep the queue spinning")
        .unwrap();
        assert_eq!((report.verified, report.failed), (0, 3), "3 attempts");
        let job = harness.jobs().remove(0);
        assert_eq!(job.status, crate::model::UploadJobStatus::Failed);
        assert!(job.last_error.unwrap().contains("stored nothing"));
        let puts = state.lock().unwrap().chunk_puts;
        assert!(puts <= 3 * 5, "bounded resends, got {puts}");
    }

    #[tokio::test]
    async fn retrying_replaces_the_existing_file_instead_of_creating_a_duplicate() {
        let (state, _server, destination) = start().await;
        for round in 0..2_u8 {
            let data = vec![round; 600_000];
            let mut session = destination
                .begin_upload("2026/12/05/x.mp4", data.len() as u64, Some(0))
                .await
                .unwrap();
            for chunk in data.chunks(ALIGN * 2) {
                destination
                    .put_part(&mut session, bytes::Bytes::copy_from_slice(chunk))
                    .await
                    .unwrap();
            }
            let result = destination.complete_upload(session).await.unwrap();
            assert!(result.provider_file_id.is_some());
        }
        let drive = state.lock().unwrap();
        assert_eq!(
            drive.files_named("x.mp4"),
            1,
            "a retry must not leave a duplicate"
        );
        assert_eq!(drive.starts.len(), 2);
        assert_eq!(
            drive.patches, 1,
            "the second attempt updates the first file"
        );
        let stored = drive.files.values().find(|e| e.name == "x.mp4").unwrap();
        assert_eq!(
            stored.content,
            vec![1_u8; 600_000],
            "the latest content wins"
        );
    }

    #[tokio::test]
    async fn small_documents_are_updated_in_place() {
        let (state, _server, destination) = start().await;
        destination
            .write_small("index.json", b"{\"v\":1}".to_vec())
            .await
            .unwrap();
        destination
            .write_small("index.json", b"{\"v\":2}".to_vec())
            .await
            .unwrap();
        let drive = state.lock().unwrap();
        assert_eq!(drive.files_named("index.json"), 1);
        assert_eq!(
            drive
                .files
                .values()
                .find(|e| e.name == "index.json")
                .unwrap()
                .content,
            b"{\"v\":2}"
        );
    }

    #[tokio::test]
    async fn a_file_is_looked_up_once_not_once_per_chunk() {
        let (state, _server, destination) = start().await;
        let data = payload(100_000);
        destination
            .write_small("a/b/file.bin", data.clone())
            .await
            .unwrap();
        // A fresh destination (empty cache) reads the whole file back in 10 chunks.
        let reader = self::destination(&_server, "root");
        let before = state.lock().unwrap().list_queries.len();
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
        let lookups = state.lock().unwrap().list_queries.len() - before;
        // One lookup per path component (a, b, file.bin), shared by every call above.
        assert_eq!(
            lookups,
            3,
            "queries: {:?}",
            state.lock().unwrap().list_queries
        );
    }

    #[tokio::test]
    async fn reading_at_or_past_the_end_is_empty() {
        let (_state, _server, destination) = start().await;
        destination
            .write_small("f.bin", b"0123456789".to_vec())
            .await
            .unwrap();
        assert_eq!(
            destination.read_range("f.bin", 6, 100).await.unwrap(),
            b"6789"
        );
        assert!(destination
            .read_range("f.bin", 10, 4)
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn existence_checks_and_deletes_never_create_folders() {
        let (state, _server, destination) = start().await;
        assert!(!destination
            .object_exists("never/created/x.mp4")
            .await
            .unwrap());
        destination.delete("never/created/x.mp4").await.unwrap();
        assert_eq!(state.lock().unwrap().folder_creates, 0);
        assert!(state.lock().unwrap().files.is_empty());
    }

    #[tokio::test]
    async fn lookup_failures_are_errors_not_a_missing_file() {
        let (state, _server, destination) = start().await;
        destination
            .write_small("f.bin", b"x".to_vec())
            .await
            .unwrap();
        let fresh = self::destination(&_server, "root");
        state.lock().unwrap().fail_list_with = Some(503);
        // A server error must not read as "the file does not exist".
        assert!(fresh.object_exists("f.bin").await.is_err());
        assert!(fresh.delete("f.bin").await.is_err());
    }

    #[tokio::test]
    async fn http_failures_are_classified_and_never_echo_response_bodies() {
        let (state, _server, destination) = start().await;
        for (status, permanent) in [(403_u16, true), (404, true), (429, false), (503, false)] {
            state.lock().unwrap().fail_list_with = Some(status);
            let error = destination.object_exists("f.bin").await.unwrap_err();
            assert_eq!(
                matches!(error, DestinationFailure::Permanent(_)),
                permanent,
                "HTTP {status}"
            );
            assert!(!error.to_string().contains("SECRET-BODY-TEXT"), "{error}");
            assert!(error.to_string().contains(&status.to_string()));
        }
    }

    #[tokio::test]
    async fn untrusted_ids_are_rejected_and_names_are_escaped_in_queries() {
        let (state, server, _) = start().await;
        let hostile = destination(&server, "root' or '1'='1");
        let error = hostile.object_exists("f.bin").await.unwrap_err();
        assert!(
            matches!(error, DestinationFailure::Permanent(_)),
            "{error:?}"
        );
        assert!(
            state.lock().unwrap().list_queries.is_empty(),
            "no query may be sent"
        );

        let normal = destination(&server, "root");
        assert!(!normal.object_exists("it's\\odd.mp4").await.unwrap());
        let queries = state.lock().unwrap().list_queries.clone();
        assert_eq!(queries.len(), 1);
        assert!(
            queries[0].starts_with("name = 'it\\'s\\\\odd.mp4' and 'root' in parents"),
            "{}",
            queries[0]
        );
    }

    #[test]
    fn debug_output_never_contains_credentials() {
        let config = GoogleDriveConfig {
            client_id: "visible-id".into(),
            client_secret: "client-secret-value".into(),
            refresh_token: "refresh-token-value".into(),
            root_folder_id: "root".into(),
        };
        let shown = format!("{config:?}");
        assert!(shown.contains("visible-id"));
        assert!(!shown.contains("client-secret-value") && !shown.contains("refresh-token-value"));
    }
}
