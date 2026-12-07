//! Test doubles shared by unit tests inside this crate.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use async_trait::async_trait;

use crate::destinations::{
    DestinationFailure, DestinationProvider, DestinationResult, PutResult, TestConnectionReport,
    UploadSession, UploadedPart,
};

type Hook = Box<dyn Fn(&str) + Send + Sync>;

/// In-memory destination with failure injection and call counters.
#[derive(Default)]
pub struct MemoryProvider {
    pub objects: Mutex<HashMap<String, Vec<u8>>>,
    partial: Mutex<HashMap<String, Vec<u8>>>,
    /// Keys passed to `write_small_unchecked`, in order.
    pub writes: Mutex<Vec<String>>,
    /// Runs inside `begin_upload` with the key (used to simulate the source changing).
    pub on_begin: Mutex<Option<Hook>>,
    /// The next `put_part_failures` calls to `put_part` fail with this `(transient, message)`.
    pub put_part_error: Mutex<Option<(bool, String)>>,
    pub put_part_failures: AtomicUsize,
    /// While set, `object_exists` / `read_range` fail transiently.
    pub fail_exists: AtomicBool,
    pub fail_read: AtomicBool,
    /// With `fail_read` set, reads fail only after this many successful `read_range` calls.
    pub fail_read_after_calls: AtomicUsize,
    /// Value for `part_alignment` (0 = trait default).
    pub alignment: AtomicUsize,
    /// Sizes of the chunks received by `put_part`, in order.
    pub part_sizes: Mutex<Vec<usize>>,
    /// The next `put_part` stores only this many bytes of its chunk (a partial commit).
    pub keep_once: Mutex<Option<usize>>,
    /// While set, `put_part` acknowledges chunks but stores none of them.
    pub forget_parts: AtomicBool,
    /// Largest number of bytes one `read_range` returns (0 = unlimited).
    pub max_read: AtomicUsize,
    /// Whether `remote_size` reports the stored size.
    pub report_size: AtomicBool,
    /// Value for `max_inline_bytes` (0 = trait default).
    pub inline_limit: AtomicUsize,
    /// Value for `preferred_read_bytes` (0 = trait default).
    pub read_bytes: AtomicUsize,
    pub begin_calls: AtomicUsize,
    pub part_calls: AtomicUsize,
    pub abort_calls: AtomicUsize,
    pub read_calls: AtomicUsize,
}

impl MemoryProvider {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn object(&self, key: &str) -> Option<Vec<u8>> {
        self.objects.lock().unwrap().get(key).cloned()
    }

    pub fn put_object(&self, key: &str, bytes: &[u8]) {
        self.objects
            .lock()
            .unwrap()
            .insert(key.to_owned(), bytes.to_vec());
    }

    pub fn fail_next_parts(&self, times: usize, transient: bool, message: &str) {
        *self.put_part_error.lock().unwrap() = Some((transient, message.to_owned()));
        self.put_part_failures.store(times, Ordering::Relaxed);
    }
}

#[async_trait]
impl DestinationProvider for MemoryProvider {
    fn name(&self) -> &'static str {
        "memory"
    }

    fn max_inline_bytes(&self) -> usize {
        match self.inline_limit.load(Ordering::Relaxed) {
            0 => crate::destinations::DEFAULT_INLINE_LIMIT,
            limit => limit,
        }
    }

    fn part_alignment(&self) -> usize {
        match self.alignment.load(Ordering::Relaxed) {
            0 => 1,
            alignment => alignment,
        }
    }

    fn preferred_read_bytes(&self) -> usize {
        match self.read_bytes.load(Ordering::Relaxed) {
            0 => crate::destinations::DEFAULT_READ_BYTES,
            bytes => bytes,
        }
    }

    async fn test_connection(&self) -> DestinationResult<TestConnectionReport> {
        Ok(TestConnectionReport {
            ok: true,
            message: "memory".into(),
        })
    }

    async fn ensure_root(&self) -> DestinationResult<()> {
        Ok(())
    }

    async fn object_exists(&self, key: &str) -> DestinationResult<bool> {
        if self.fail_exists.load(Ordering::Relaxed) {
            return Err(DestinationFailure::transient("injected exists failure"));
        }
        Ok(self.objects.lock().unwrap().contains_key(key))
    }

    async fn remote_size(&self, key: &str) -> DestinationResult<Option<u64>> {
        if !self.report_size.load(Ordering::Relaxed) {
            return Ok(None);
        }
        Ok(self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .map(|data| data.len() as u64))
    }

    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> DestinationResult<Vec<u8>> {
        self.read_calls.fetch_add(1, Ordering::Relaxed);
        if self.fail_read.load(Ordering::Relaxed)
            && self.read_calls.load(Ordering::Relaxed)
                > self.fail_read_after_calls.load(Ordering::Relaxed)
        {
            return Err(DestinationFailure::transient("injected read failure"));
        }
        let limit = self.max_read.load(Ordering::Relaxed);
        let length = if limit == 0 {
            length
        } else {
            length.min(limit)
        };
        let objects = self.objects.lock().unwrap();
        let data = objects
            .get(key)
            .ok_or_else(|| DestinationFailure::permanent("missing"))?;
        let start = (offset as usize).min(data.len());
        let end = (start + length).min(data.len());
        Ok(data[start..end].to_vec())
    }

    async fn write_small_unchecked(
        &self,
        key: &str,
        bytes: Vec<u8>,
    ) -> DestinationResult<PutResult> {
        self.writes.lock().unwrap().push(key.to_owned());
        self.objects.lock().unwrap().insert(key.to_owned(), bytes);
        Ok(PutResult::default())
    }

    async fn begin_upload(
        &self,
        key: &str,
        _size: u64,
        _resume_from: Option<u64>,
    ) -> DestinationResult<UploadSession> {
        self.begin_calls.fetch_add(1, Ordering::Relaxed);
        if let Some(hook) = self.on_begin.lock().unwrap().as_ref() {
            hook(key);
        }
        self.partial
            .lock()
            .unwrap()
            .insert(key.to_owned(), Vec::new());
        Ok(UploadSession {
            key: key.to_owned(),
            next_offset: 0,
            parts: Vec::new(),
            state: serde_json::Value::Null,
        })
    }

    async fn put_part(
        &self,
        session: &mut UploadSession,
        chunk: bytes::Bytes,
    ) -> DestinationResult<UploadedPart> {
        self.part_calls.fetch_add(1, Ordering::Relaxed);
        if self.put_part_failures.load(Ordering::Relaxed) > 0 {
            self.put_part_failures.fetch_sub(1, Ordering::Relaxed);
            if let Some((transient, message)) = self.put_part_error.lock().unwrap().clone() {
                return Err(if transient {
                    DestinationFailure::transient(message)
                } else {
                    DestinationFailure::permanent(message)
                });
            }
        }
        self.part_sizes.lock().unwrap().push(chunk.len());
        let kept = match self.keep_once.lock().unwrap().take() {
            _ if self.forget_parts.load(Ordering::Relaxed) => 0,
            Some(keep) => keep.min(chunk.len()),
            None => chunk.len(),
        };
        self.partial
            .lock()
            .unwrap()
            .entry(session.key.clone())
            .or_default()
            .extend_from_slice(&chunk[..kept]);
        session.next_offset += kept as u64;
        Ok(UploadedPart {
            number: session.parts.len() + 1,
            size: chunk.len() as u64,
            identifier: None,
        })
    }

    async fn complete_upload(&self, session: UploadSession) -> DestinationResult<PutResult> {
        let data = self
            .partial
            .lock()
            .unwrap()
            .remove(&session.key)
            .unwrap_or_default();
        self.objects.lock().unwrap().insert(session.key, data);
        Ok(PutResult::default())
    }

    async fn abort_upload(&self, session: UploadSession) -> DestinationResult<()> {
        self.abort_calls.fetch_add(1, Ordering::Relaxed);
        self.partial.lock().unwrap().remove(&session.key);
        Ok(())
    }

    async fn delete(&self, key: &str) -> DestinationResult<()> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
}

/// Meeting folders on disk plus a ledger, for driving the real queue against a provider.
pub struct Harness {
    pub dir: tempfile::TempDir,
    pub ledger: std::sync::Arc<crate::ledger::Ledger>,
}

impl Harness {
    pub fn new() -> Self {
        let ledger = std::sync::Arc::new(crate::ledger::Ledger::in_memory().unwrap());
        ledger
            .upsert_destination(&crate::ledger::DestinationConfig {
                id: "dest".into(),
                name: "Test".into(),
                kind: "test".into(),
                concurrency: 4,
                config: serde_json::json!({}),
            })
            .unwrap();
        Self {
            dir: tempfile::tempdir().unwrap(),
            ledger,
        }
    }

    /// Like [`Harness::new`], with the ledger stored in a file (so run locks work).
    pub fn on_disk() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let ledger = std::sync::Arc::new(
            crate::ledger::Ledger::open(dir.path().join("state").join("ledger.sqlite3")).unwrap(),
        );
        ledger
            .upsert_destination(&crate::ledger::DestinationConfig {
                id: "dest".into(),
                name: "Test".into(),
                kind: "test".into(),
                concurrency: 4,
                config: serde_json::json!({}),
            })
            .unwrap();
        Self { dir, ledger }
    }

    /// Create a meeting folder with the given files and queue them for upload.
    pub fn add_meeting(
        &self,
        folder: &str,
        zoom_id: Option<&str>,
        topic: &str,
        files: &[(&str, &[u8])],
    ) -> Vec<crate::model::RecordingAsset> {
        use chrono::TimeZone;
        let path = self.dir.path().join(folder);
        std::fs::create_dir_all(&path).unwrap();
        let meeting_id = uuid::Uuid::new_v4().to_string();
        let assets: Vec<crate::model::RecordingAsset> = files
            .iter()
            .map(|(name, bytes)| {
                std::fs::write(path.join(name), bytes).unwrap();
                crate::model::RecordingAsset {
                    id: uuid::Uuid::new_v4().to_string(),
                    meeting_id: meeting_id.clone(),
                    path: path.join(name),
                    file_name: (*name).into(),
                    kind: crate::model::AssetKind::Video,
                    size: bytes.len() as u64,
                    modified_at: None,
                    fingerprint: format!("{folder}/{name}/{}", bytes.len()),
                    ready: true,
                }
            })
            .collect();
        self.ledger
            .record_discovery(&[crate::model::MeetingRecord {
                id: meeting_id,
                meeting_id: zoom_id.map(str::to_owned),
                topic: topic.into(),
                started_at: Some(chrono::Utc.with_ymd_and_hms(2026, 12, 5, 10, 0, 0).unwrap()),
                folder: path,
                assets: assets.clone(),
            }])
            .unwrap();
        self.ledger.enqueue_assets("dest", &assets).unwrap();
        assets
    }

    pub fn queue(
        &self,
        provider: std::sync::Arc<dyn DestinationProvider>,
        limits: crate::queue::QueueLimits,
    ) -> crate::queue::UploadQueue {
        crate::queue::UploadQueue::new(self.ledger.clone(), provider, "dest", limits, 4)
    }

    pub fn jobs(&self) -> Vec<crate::model::UploadJob> {
        self.ledger.jobs("dest").unwrap()
    }
}

/// Minimal in-process HTTP/1.1 server for provider tests. Each connection serves one
/// request; every request is recorded so tests can assert on headers and call counts.
pub mod http {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[derive(Debug, Clone)]
    pub struct Request {
        pub method: String,
        /// Request target including the query string.
        pub target: String,
        pub headers: Vec<(String, String)>,
        pub body: Vec<u8>,
    }

    impl Request {
        pub fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.as_str())
        }

        pub fn path(&self) -> &str {
            self.target.split('?').next().unwrap_or("")
        }

        pub fn query(&self) -> HashMap<String, String> {
            let query = self.target.split_once('?').map(|(_, q)| q).unwrap_or("");
            query
                .split('&')
                .filter(|pair| !pair.is_empty())
                .map(|pair| {
                    let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                    (
                        urlencoding::decode(key).unwrap_or_default().into_owned(),
                        urlencoding::decode(value).unwrap_or_default().into_owned(),
                    )
                })
                .collect()
        }
    }

    #[derive(Debug, Clone)]
    pub struct Response {
        pub status: u16,
        pub headers: Vec<(String, String)>,
        pub body: Vec<u8>,
    }

    impl Response {
        pub fn new(status: u16) -> Self {
            Self {
                status,
                headers: Vec::new(),
                body: Vec::new(),
            }
        }

        pub fn header(mut self, name: &str, value: impl Into<String>) -> Self {
            self.headers.push((name.to_owned(), value.into()));
            self
        }

        pub fn body(mut self, body: impl Into<Vec<u8>>) -> Self {
            self.body = body.into();
            self
        }

        pub fn json(self, value: serde_json::Value) -> Self {
            self.header("Content-Type", "application/json")
                .body(value.to_string())
        }
    }

    type Handler = Arc<dyn Fn(&Request) -> Response + Send + Sync>;

    pub struct MockServer {
        pub url: String,
        requests: Arc<Mutex<Vec<Request>>>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Drop for MockServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    impl MockServer {
        pub async fn start(handler: impl Fn(&Request) -> Response + Send + Sync + 'static) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
            let url = format!("http://{}", listener.local_addr().unwrap());
            let requests = Arc::new(Mutex::new(Vec::new()));
            let handler: Handler = Arc::new(handler);
            let recorded = requests.clone();
            let task = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let handler = handler.clone();
                    let recorded = recorded.clone();
                    tokio::spawn(async move {
                        let _ = serve(stream, handler, recorded).await;
                    });
                }
            });
            Self {
                url,
                requests,
                task,
            }
        }

        pub fn requests(&self) -> Vec<Request> {
            self.requests.lock().unwrap().clone()
        }

        pub fn count(&self, matches: impl Fn(&Request) -> bool) -> usize {
            self.requests().iter().filter(|r| matches(r)).count()
        }
    }

    async fn serve(
        mut stream: tokio::net::TcpStream,
        handler: Handler,
        recorded: Arc<Mutex<Vec<Request>>>,
    ) -> std::io::Result<()> {
        let mut buffer = Vec::new();
        let header_end = loop {
            if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                break position;
            }
            let mut chunk = [0_u8; 8192];
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                return Ok(());
            }
            buffer.extend_from_slice(&chunk[..read]);
        };
        let head = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
        let mut lines = head.split("\r\n");
        let start = lines.next().unwrap_or_default();
        let mut parts = start.split(' ');
        let method = parts.next().unwrap_or_default().to_owned();
        let target = parts.next().unwrap_or_default().to_owned();
        let headers: Vec<(String, String)> = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.trim().to_owned(), value.trim().to_owned()))
            .collect();
        let find = |name: &str| {
            headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.clone())
        };
        let mut body = buffer[header_end + 4..].to_vec();
        if find("transfer-encoding").is_some_and(|value| value.contains("chunked")) {
            let mut raw = body;
            let mut decoded = Vec::new();
            loop {
                while !raw.windows(2).any(|w| w == b"\r\n") {
                    let mut chunk = [0_u8; 8192];
                    let read = stream.read(&mut chunk).await?;
                    if read == 0 {
                        return Ok(());
                    }
                    raw.extend_from_slice(&chunk[..read]);
                }
                let line_end = raw.windows(2).position(|w| w == b"\r\n").unwrap();
                let size =
                    usize::from_str_radix(String::from_utf8_lossy(&raw[..line_end]).trim(), 16)
                        .unwrap_or(0);
                raw.drain(..line_end + 2);
                while raw.len() < size + 2 {
                    let mut chunk = [0_u8; 8192];
                    let read = stream.read(&mut chunk).await?;
                    if read == 0 {
                        return Ok(());
                    }
                    raw.extend_from_slice(&chunk[..read]);
                }
                if size == 0 {
                    break;
                }
                decoded.extend_from_slice(&raw[..size]);
                raw.drain(..size + 2);
            }
            body = decoded;
        } else {
            let length: usize = find("content-length")
                .and_then(|value| value.parse().ok())
                .unwrap_or(0);
            while body.len() < length {
                let mut chunk = [0_u8; 65536];
                let read = stream.read(&mut chunk).await?;
                if read == 0 {
                    break;
                }
                body.extend_from_slice(&chunk[..read]);
            }
            body.truncate(length);
        }
        let request = Request {
            method,
            target,
            headers,
            body,
        };
        recorded.lock().unwrap().push(request.clone());
        let response = handler(&request);
        let mut out = format!("HTTP/1.1 {} Mock\r\n", response.status).into_bytes();
        for (name, value) in &response.headers {
            out.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
        }
        out.extend_from_slice(
            format!(
                "Content-Length: {}\r\nConnection: close\r\n\r\n",
                response.body.len()
            )
            .as_bytes(),
        );
        if request.method != "HEAD" {
            out.extend_from_slice(&response.body);
        }
        stream.write_all(&out).await?;
        stream.shutdown().await
    }
}
