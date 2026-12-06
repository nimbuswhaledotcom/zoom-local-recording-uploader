//! Google Drive destination using OAuth refresh tokens and resumable uploads.

use async_trait::async_trait;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use super::{
    DestinationFailure, DestinationProvider, DestinationResult, PutResult, TestConnectionReport,
    UploadSession,
};

const TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const DRIVE_API: &str = "https://www.googleapis.com/drive/v3";
const DRIVE_UPLOAD_API: &str = "https://www.googleapis.com/upload/drive/v3";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GoogleDriveConfig {
    pub client_id: String,
    pub client_secret: String,
    pub refresh_token: String,
    pub root_folder_id: String,
}

#[derive(Clone)]
pub struct GoogleDriveDestination {
    config: GoogleDriveConfig,
    http: Arc<reqwest::Client>,
    token: Arc<Mutex<Option<(String, Instant)>>>,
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

impl GoogleDriveDestination {
    pub fn new(config: GoogleDriveConfig) -> Self {
        Self {
            config,
            http: Arc::new(
                super::http::build_http_client().expect("failed to build Google Drive HTTP client"),
            ),
            token: Arc::new(Mutex::new(None)),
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
            .post(TOKEN_URL)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(body)
            .send()
            .await
            .map_err(transient)?;
        let status = response.status();
        let text = response.text().await.map_err(transient)?;
        if !status.is_success() {
            return Err(DestinationFailure::transient(format!(
                "Google token refresh failed: {status} {text}"
            )));
        }
        let value: serde_json::Value = serde_json::from_str(&text).map_err(permanent)?;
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

    async fn get_json(&self, url: &str) -> DestinationResult<serde_json::Value> {
        let token = self.access_token().await?;
        let response = self
            .http
            .get(url)
            .bearer_auth(token)
            .send()
            .await
            .map_err(transient)?;
        let status = response.status();
        let text = response.text().await.map_err(transient)?;
        if !status.is_success() {
            return Err(DestinationFailure::transient(format!(
                "Google Drive GET {url} failed: {status} {text}"
            )));
        }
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
        let escaped_name = name.replace('\\', "\\\\").replace('\'', "\\'");
        let query = format!(
            "name = '{}' and '{}' in parents and trashed = false",
            escaped_name, parent
        );
        let url = format!(
            "{DRIVE_API}/files?q={}&fields=files(id)&pageSize=1&supportsAllDrives=true",
            urlencoding::encode(&query)
        );
        let value = self.get_json(&url).await?;
        Ok(value
            .pointer("/files/0/id")
            .and_then(|id| id.as_str())
            .map(str::to_owned))
    }

    async fn create_folder(&self, parent: &str, name: &str) -> DestinationResult<String> {
        let token = self.access_token().await?;
        let body = serde_json::json!({
            "name": name,
            "mimeType": "application/vnd.google-apps.folder",
            "parents": [parent],
        });
        let response = self
            .http
            .post(format!(
                "{DRIVE_API}/files?fields=id&supportsAllDrives=true"
            ))
            .bearer_auth(token)
            .json(&body)
            .send()
            .await
            .map_err(transient)?;
        let status = response.status();
        let text = response.text().await.map_err(transient)?;
        if !status.is_success() {
            return Err(DestinationFailure::transient(format!(
                "Google folder create failed: {status} {text}"
            )));
        }
        let value: serde_json::Value = serde_json::from_str(&text).map_err(permanent)?;
        value
            .get("id")
            .and_then(|id| id.as_str())
            .map(str::to_owned)
            .ok_or_else(|| permanent("Google folder response has no id"))
    }

    async fn ensure_folder(&self, path: &str) -> DestinationResult<String> {
        let mut parent = self.config.root_folder_id.clone();
        for component in path.split('/').filter(|part| !part.is_empty()) {
            parent = match self.find_child(&parent, component).await? {
                Some(id) => id,
                None => self.create_folder(&parent, component).await?,
            };
        }
        Ok(parent)
    }

    async fn resolve(&self, key: &str) -> DestinationResult<String> {
        let mut parent = self.config.root_folder_id.clone();
        for component in parent_of(key).split('/').filter(|part| !part.is_empty()) {
            parent = self.find_child(&parent, component).await?.ok_or_else(|| {
                DestinationFailure::permanent(format!("Google Drive folder not found: {component}"))
            })?;
        }
        let name = file_name_of(key);
        self.find_child(&parent, name).await?.ok_or_else(|| {
            DestinationFailure::permanent(format!("Google Drive object not found: {key}"))
        })
    }

    async fn start_resumable(&self, key: &str, total: u64) -> DestinationResult<String> {
        let parent = self.ensure_folder(&parent_of(key)).await?;
        let metadata = serde_json::json!({"name": file_name_of(key), "parents": [parent]});
        let response = self
            .request(
                reqwest::Method::POST,
                &format!("{DRIVE_UPLOAD_API}/files?uploadType=resumable&supportsAllDrives=true&fields=id"),
                vec![
                    ("X-Upload-Content-Type", "application/octet-stream".to_owned()),
                    ("X-Upload-Content-Length", total.to_string()),
                ],
                serde_json::to_vec(&metadata).map_err(permanent)?,
            )
            .await?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(DestinationFailure::transient(format!(
                "Google upload initiation failed: {status} {text}"
            )));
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
        self.get_json(&format!(
            "{DRIVE_API}/files/{}?fields=id&supportsAllDrives=true",
            self.config.root_folder_id
        ))
        .await
        .map(|_| ())
    }

    async fn object_exists(&self, key: &str) -> DestinationResult<bool> {
        Ok(self.resolve(key).await.is_ok())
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
        let id = self.resolve(key).await?;
        let response = self
            .request(
                reqwest::Method::GET,
                &format!("{DRIVE_API}/files/{id}?alt=media&supportsAllDrives=true"),
                vec![(
                    "Range",
                    format!("bytes={}-{}", offset, offset + length as u64 - 1),
                )],
                Vec::new(),
            )
            .await?;
        let status = response.status();
        if !status.is_success() && status != reqwest::StatusCode::PARTIAL_CONTENT {
            let text = response.text().await.unwrap_or_default();
            return Err(DestinationFailure::transient(format!(
                "Google read failed: {status} {text}"
            )));
        }
        Ok(response.bytes().await.map_err(transient)?.to_vec())
    }

    async fn write_small_unchecked(
        &self,
        key: &str,
        bytes: Vec<u8>,
    ) -> DestinationResult<PutResult> {
        let parent = self.ensure_folder(&parent_of(key)).await?;
        if let Some(id) = self.find_child(&parent, file_name_of(key)).await? {
            let response = self
                .request(
                    reqwest::Method::PATCH,
                    &format!(
                        "{DRIVE_UPLOAD_API}/files/{id}?uploadType=media&supportsAllDrives=true"
                    ),
                    Vec::new(),
                    bytes,
                )
                .await?;
            return finalize_response(response).await;
        }
        let location = self.start_resumable(key, bytes.len() as u64).await?;
        let total = bytes.len() as u64;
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
        finalize_response(response).await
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
        let content_range = if end >= total {
            format!("bytes {start}-{}/{}", end.saturating_sub(1), total)
        } else {
            format!("bytes {start}-{}/{}", end - 1, total)
        };
        let response = self
            .request(
                reqwest::Method::PUT,
                &location,
                vec![("Content-Range", content_range)],
                chunk.to_vec(),
            )
            .await?;
        let status = response.status();
        if status.as_u16() == 308 {
            let range = response
                .headers()
                .get(reqwest::header::RANGE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            session.next_offset = range
                .rsplit('-')
                .next()
                .and_then(|value| value.parse::<u64>().ok())
                .map(|value| value + 1)
                .unwrap_or(end);
        } else if status.is_success() {
            let value: serde_json::Value =
                serde_json::from_str(&response.text().await.map_err(transient)?)
                    .unwrap_or_default();
            session.state["file_id"] = value.get("id").cloned().unwrap_or_default();
            session.next_offset = total;
        } else {
            let text = response.text().await.unwrap_or_default();
            return Err(DestinationFailure::transient(format!(
                "Google chunk failed: {status} {text}"
            )));
        }
        let part = super::UploadedPart {
            number: session.parts.len() + 1,
            size: chunk.len() as u64,
            identifier: None,
        };
        session.parts.push(part.clone());
        Ok(part)
    }

    async fn complete_upload(&self, session: UploadSession) -> DestinationResult<PutResult> {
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
        if let Ok(id) = self.resolve(key).await {
            let response = self
                .request(
                    reqwest::Method::DELETE,
                    &format!("{DRIVE_API}/files/{id}?supportsAllDrives=true"),
                    Vec::new(),
                    Vec::new(),
                )
                .await?;
            let status = response.status();
            if !status.is_success() && status.as_u16() != 204 {
                let text = response.text().await.unwrap_or_default();
                return Err(DestinationFailure::transient(format!(
                    "Google delete failed: {status} {text}"
                )));
            }
        }
        Ok(())
    }
}

async fn finalize_response(response: reqwest::Response) -> DestinationResult<PutResult> {
    let status = response.status();
    let text = response.text().await.map_err(transient)?;
    if !status.is_success() {
        return Err(DestinationFailure::transient(format!(
            "Google upload failed: {status} {text}"
        )));
    }
    let value: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
    Ok(PutResult {
        provider_file_id: value
            .get("id")
            .and_then(|id| id.as_str())
            .map(str::to_owned),
        etag: None,
    })
}
