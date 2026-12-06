//! Microsoft OneDrive destination using Graph API upload sessions.

use async_trait::async_trait;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use super::{
    DestinationFailure, DestinationProvider, DestinationResult, PutResult, TestConnectionReport,
    UploadSession,
};

const TOKEN_URL: &str = "https://login.microsoftonline.com/common/oauth2/v2.0/token";
const GRAPH: &str = "https://graph.microsoft.com/v1.0";
const ONEDRIVE_CHUNK: usize = 320 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OneDriveConfig {
    pub client_id: String,
    pub client_secret: String,
    pub refresh_token: String,
    pub drive_id: String,
    pub root_item_id: String,
}

#[derive(Clone)]
pub struct OneDriveDestination {
    config: OneDriveConfig,
    http: Arc<reqwest::Client>,
    token: Arc<Mutex<Option<(String, Instant)>>>,
    buffers: Arc<Mutex<std::collections::HashMap<String, Vec<u8>>>>,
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

impl OneDriveDestination {
    pub fn new(config: OneDriveConfig) -> Self {
        Self {
            config,
            http: Arc::new(
                super::http::build_http_client().expect("failed to build OneDrive HTTP client"),
            ),
            token: Arc::new(Mutex::new(None)),
            buffers: Arc::new(Mutex::new(std::collections::HashMap::new())),
        }
    }

    async fn put_aligned_chunk(
        &self,
        url: &str,
        start: u64,
        payload: Vec<u8>,
        total: u64,
    ) -> DestinationResult<Option<String>> {
        let end = start + payload.len() as u64;
        let response = self
            .http
            .put(url)
            .header(
                "Content-Range",
                format!("bytes {start}-{}/{}", end - 1, total),
            )
            .header("Content-Length", payload.len().to_string())
            .body(payload)
            .send()
            .await
            .map_err(transient)?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            return Err(DestinationFailure::transient(format!(
                "OneDrive chunk failed: {status} {text}"
            )));
        }
        let text = response.text().await.unwrap_or_default();
        let value: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
        Ok(value
            .get("id")
            .and_then(|id| id.as_str())
            .map(str::to_owned))
    }

    async fn children(&self, parent: &str) -> DestinationResult<Vec<serde_json::Value>> {
        let mut url = format!(
            "{GRAPH}/drives/{}/items/{parent}/children",
            self.config.drive_id
        );
        let mut all = Vec::new();
        loop {
            let page = self.request_json(reqwest::Method::GET, &url, None).await?;
            if let Some(items) = page.get("value").and_then(|items| items.as_array()) {
                all.extend(items.iter().cloned());
            }
            let Some(next) = page
                .get("@odata.nextLink")
                .and_then(|link| link.as_str())
                .map(str::to_owned)
            else {
                break;
            };
            url = next;
        }
        Ok(all)
    }

    fn id_named<'a>(items: &'a [serde_json::Value], name: &str) -> Option<&'a str> {
        items
            .iter()
            .find(|item| item.get("name").and_then(|value| value.as_str()) == Some(name))
            .and_then(|item| item.get("id").and_then(|value| value.as_str()))
    }

    async fn find_folder(&self, parent: &str, path: &str) -> DestinationResult<String> {
        let mut parent = parent.to_owned();
        for component in path.split('/').filter(|part| !part.is_empty()) {
            let items = self.children(&parent).await?;
            parent = Self::id_named(&items, component)
                .map(str::to_owned)
                .ok_or_else(|| {
                    DestinationFailure::permanent(format!("OneDrive folder not found: {component}"))
                })?;
        }
        Ok(parent)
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
                "Microsoft token refresh failed: {status} {text}"
            )));
        }
        let value: serde_json::Value = serde_json::from_str(&text).map_err(permanent)?;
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

    async fn request_json(
        &self,
        method: reqwest::Method,
        url: &str,
        json: Option<serde_json::Value>,
    ) -> DestinationResult<serde_json::Value> {
        let token = self.access_token().await?;
        let mut request = self.http.request(method, url).bearer_auth(token);
        if let Some(value) = json {
            request = request.json(&value);
        }
        let response = request.send().await.map_err(transient)?;
        let status = response.status();
        let text = response.text().await.map_err(transient)?;
        if !status.is_success() {
            return Err(DestinationFailure::transient(format!(
                "OneDrive request {url} failed: {status} {text}"
            )));
        }
        if text.is_empty() {
            Ok(serde_json::Value::Null)
        } else {
            serde_json::from_str(&text).map_err(permanent)
        }
    }

    async fn authorized_raw(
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

    async fn ensure_folder(&self, parent: &str, path: &str) -> DestinationResult<String> {
        let mut current = parent.to_owned();
        for component in path.split('/').filter(|part| !part.is_empty()) {
            let children = self.children(&current).await?;
            let existing = Self::id_named(&children, component).map(str::to_owned);
            current = match existing {
                Some(id) => id,
                None => {
                    let created = self
                        .request_json(
                            reqwest::Method::POST,
                            &format!(
                                "{GRAPH}/drives/{}/items/{}/children",
                                self.config.drive_id, current
                            ),
                            Some(serde_json::json!({
                                "name": component,
                                "folder": {},
                                "@microsoft.graph.conflictBehavior": "fail"
                            })),
                        )
                        .await?;
                    created
                        .get("id")
                        .and_then(|id| id.as_str())
                        .ok_or_else(|| permanent("OneDrive folder response has no id"))?
                        .to_owned()
                }
            };
        }
        Ok(current)
    }

    async fn resolve(&self, key: &str) -> DestinationResult<String> {
        let parent = self
            .find_folder(&self.config.root_item_id, &parent_of(key))
            .await?;
        let children = self.children(&parent).await?;
        Self::id_named(&children, name_of(key))
            .map(str::to_owned)
            .ok_or_else(|| {
                DestinationFailure::permanent(format!("OneDrive object not found: {key}"))
            })
    }

    async fn create_upload_session(
        &self,
        key: &str,
        total: u64,
    ) -> DestinationResult<(String, u64)> {
        let parent = self
            .ensure_folder(&self.config.root_item_id, &parent_of(key))
            .await?;
        let name = name_of(key);
        let value = self
            .request_json(
                reqwest::Method::POST,
                &format!(
                    "{GRAPH}/drives/{}/items/{parent}:/{name}:/createUploadSession",
                    self.config.drive_id
                ),
                Some(serde_json::json!({
                    "item": {"@microsoft.graph.conflictBehavior": "replace"}
                })),
            )
            .await?;
        let url = value
            .get("uploadUrl")
            .and_then(|url| url.as_str())
            .ok_or_else(|| permanent("OneDrive upload session has no uploadUrl"))?
            .to_owned();
        Ok((url, total))
    }
}

#[async_trait]
impl DestinationProvider for OneDriveDestination {
    fn name(&self) -> &'static str {
        "onedrive"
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
        self.request_json(
            reqwest::Method::GET,
            &format!(
                "{GRAPH}/drives/{}/items/{}",
                self.config.drive_id, self.config.root_item_id
            ),
            None,
        )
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
            .authorized_raw(
                reqwest::Method::GET,
                &format!("{GRAPH}/drives/{}/items/{id}/content", self.config.drive_id),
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
                "OneDrive read failed: {status} {text}"
            )));
        }
        Ok(response.bytes().await.map_err(transient)?.to_vec())
    }

    async fn write_small_unchecked(
        &self,
        key: &str,
        bytes: Vec<u8>,
    ) -> DestinationResult<PutResult> {
        let total = bytes.len() as u64;
        let (url, _) = self.create_upload_session(key, total).await?;
        let content_range = if total == 0 {
            "bytes 0-0/1".to_owned()
        } else {
            format!("bytes 0-{}/{}", total - 1, total)
        };
        let body = if total == 0 { vec![0] } else { bytes };
        let response = self
            .authorized_raw(
                reqwest::Method::PUT,
                &url,
                vec![("Content-Range", content_range)],
                body,
            )
            .await?;
        let status = response.status();
        let text = response.text().await.map_err(transient)?;
        if !status.is_success() {
            return Err(DestinationFailure::transient(format!(
                "OneDrive upload failed: {status} {text}"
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

    async fn begin_upload(
        &self,
        key: &str,
        size: u64,
        _resume: Option<u64>,
    ) -> DestinationResult<UploadSession> {
        let (url, total) = self.create_upload_session(key, size).await?;
        Ok(UploadSession {
            key: key.to_owned(),
            next_offset: 0,
            parts: Vec::new(),
            state: serde_json::json!({"id":uuid::Uuid::new_v4().to_string(),"url":url,"total":total}),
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
        let id = session
            .state
            .get("id")
            .and_then(|value| value.as_str())
            .ok_or_else(|| permanent("missing OneDrive upload id"))?
            .to_owned();
        let mut pending = self.buffers.lock().await.remove(&id).unwrap_or_default();
        pending.extend_from_slice(&chunk);

        loop {
            if pending.is_empty() {
                break;
            }
            if pending.len() < ONEDRIVE_CHUNK && session.next_offset + pending.len() as u64 != total
            {
                break;
            }
            let take = pending.len().min(ONEDRIVE_CHUNK);
            let payload = pending.drain(..take).collect::<Vec<u8>>();
            let start = session.next_offset;
            let payload_len = payload.len() as u64;
            if let Some(file_id) = self.put_aligned_chunk(&url, start, payload, total).await? {
                session.state["file_id"] = serde_json::Value::String(file_id);
            }
            session.next_offset = start + payload_len;
            if pending.is_empty() {
                break;
            }
        }

        if !pending.is_empty() {
            self.buffers.lock().await.insert(id, pending);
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
        let id = session
            .state
            .get("id")
            .and_then(|value| value.as_str())
            .ok_or_else(|| permanent("missing OneDrive upload id"))?
            .to_owned();
        if let Some(pending) = self.buffers.lock().await.remove(&id) {
            if !pending.is_empty() {
                let url = session
                    .state
                    .get("url")
                    .and_then(|value| value.as_str())
                    .ok_or_else(|| permanent("missing OneDrive upload URL"))?;
                let start = session.next_offset;
                let end = start + pending.len() as u64;
                let total = session
                    .state
                    .get("total")
                    .and_then(|value| value.as_u64())
                    .unwrap_or(end);
                let response = self
                    .http
                    .put(url)
                    .header(
                        "Content-Range",
                        format!("bytes {start}-{}/{}", end - 1, total),
                    )
                    .header("Content-Length", pending.len().to_string())
                    .body(pending.to_vec())
                    .send()
                    .await
                    .map_err(transient)?;
                let status = response.status();
                if !status.is_success() {
                    let text = response.text().await.unwrap_or_default();
                    return Err(DestinationFailure::transient(format!(
                        "OneDrive final chunk failed: {status} {text}"
                    )));
                }
            }
        }
        Ok(PutResult {
            provider_file_id: session
                .state
                .get("file_id")
                .and_then(|id| id.as_str())
                .map(str::to_owned),
            etag: None,
        })
    }

    async fn delete(&self, key: &str) -> DestinationResult<()> {
        if let Ok(id) = self.resolve(key).await {
            let response = self
                .authorized_raw(
                    reqwest::Method::DELETE,
                    &format!("{GRAPH}/drives/{}/items/{id}", self.config.drive_id),
                    Vec::new(),
                    Vec::new(),
                )
                .await?;
            let status = response.status();
            if !status.is_success() && status.as_u16() != 204 {
                let text = response.text().await.unwrap_or_default();
                return Err(DestinationFailure::transient(format!(
                    "OneDrive delete failed: {status} {text}"
                )));
            }
        }
        Ok(())
    }
}
