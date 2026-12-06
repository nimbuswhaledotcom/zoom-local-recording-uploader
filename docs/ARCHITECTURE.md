# Zoom Local Recording Uploader — Architecture and MVP Plan

Status: **PM-approved scope; implementation complete pending acceptance.** The boundaries
below keep destination providers, metadata, queueing, and the ledger reusable by the later
Zoom Cloud Recording Exporter.

## Product shape

The product is a Tauri v2 desktop application with a tray presence, a small review UI,
and a headless agent mode. One Rust workspace contains the reusable engine and the
desktop shell:

```text
crates/zoom-recording-core/   Reusable discovery, queue, ledger, manifest, destinations
crates/zoom-uploader-agent/   Headless request model, provider factory, CLI
crates/zoom-local-uploader/   Tauri app, tray, commands, settings UI, agent binary
src/                          Web UI
```

The headless agent and desktop app both start the same engine API. No provider, SQLite,
hashing, or discovery logic belongs in the Tauri layer. The desktop shell is excluded from
workspace `default-members` so low-memory development can verify headless crates without
pulling GTK/WebKit.

## Reusable core

`zoom-recording-core` exposes small, documented modules and keeps all application
state out of its API:

| Module | Responsibility |
|---|---|
| `model` | Meetings, assets, destinations, jobs, attempts, progress, errors |
| `discovery` | Default and user folders, meeting-folder parsing, file classification, stability checks |
| `ledger` | SQLite persistence, migration, job identities, state transitions, reconciliation |
| `queue` | Worker pool, retry/backoff, pause/resume, cancellation, bandwidth limiting |
| `integrity` | Streaming SHA-256 and remote read-back verification |
| `manifest` | Nimbus-compatible root index, dated manifests, and destination README |
| `destinations` | `DestinationProvider` trait and implementations |

The core never reads or writes application settings directly. It receives immutable
configuration and a trait-object destination. The desktop layer owns settings, keychain
access, UI state, and process lifetime.

## Discovery

The first release scans the platform default (`~/Documents/Zoom` on macOS and Linux and
`%USERPROFILE%\Documents\Zoom` on Windows) plus user-added folders. Meeting folders are
parsed for local date/time, topic, and meeting identifier where Zoom supplies one. The
parser recognizes the common local-recording names for video, audio-only, transcript,
chat, and caption assets and preserves the original relative path.

Asset readiness requires an unchanged size and mtime across a short interval and no
concurrent `.tmp`, `.part`, conversion, or lock artifact. That readiness list is data-driven
in `DiscoveryConfig::artifact_patterns`, so a new Zoom transient suffix can be added in
configuration without a core-code change. A changed asset creates a new
version entry; completed jobs are never silently overwritten. The UI shows meeting,
asset type, size, detected state, destination, and selection.

## Destination contract

Every destination implements one async trait:

```rust
#[async_trait]
pub trait DestinationProvider: Send + Sync {
    fn max_inline_bytes(&self) -> usize;
    async fn test_connection(&self) -> Result<TestConnectionReport, DestinationError>;
    async fn ensure_root(&self) -> Result<(), DestinationError>;
    async fn object_exists(&self, key: &str) -> Result<bool, DestinationError>;
    async fn read_range(&self, key: &str, offset: u64, length: usize) -> Result<Vec<u8>, DestinationError>;
    async fn write_small(&self, key: &str, bytes: Vec<u8>) -> Result<PutResult, DestinationError>;
    async fn begin_upload(&self, key: &str, size: u64, resume_from: Option<u64>) -> Result<UploadSession, DestinationError>;
    async fn put_part(&self, session: &mut UploadSession, chunk: bytes::Bytes) -> Result<UploadedPart, DestinationError>;
    async fn complete_upload(&self, session: UploadSession) -> Result<PutResult, DestinationError>;
    async fn delete(&self, key: &str) -> Result<(), DestinationError>;
}
```

`write_small` is compile-time-guarded by `max_inline_bytes` (5 MiB by default) and is only
for probes and metadata/manifest documents. Recording bytes MUST use
`begin_upload`/`put_part`/`complete_upload`. Providers return a normalizable
transient-or-permanent error classification so the queue does not encode provider-specific
exceptions. Multipart or resumable uploads are used where the service supports them; simple
providers use the same session contract with a single part. The app layer stores only
provider identifiers and secret references in JSON; secret values are read from and stored
in the OS keychain through the `keyring` adapter in the agent/application layer.

Dependency choices favor a small headless build: `reqwest` uses rustls, SQLite is bundled
once for deterministic behavior, and object-store support is enabled only for AWS and Azure.
FTP/TLS and SSH are isolated in the remote provider module.

All direct HTTP destinations share `destinations::http`: rustls, a 15-second connection
timeout, and a 60-second idle-read timeout. The S3 and Azure builders apply the same
15-second connection bound through `object_store::ClientOptions`; because that API exposes
a whole-request timeout rather than a separate idle-read timeout, they use the 60-second
bound there instead. FTP and SFTP use their own protocols and do not use this client.

MVP providers:

| Provider | Authentication | Notes |
|---|---|---|
| Local / network folder | Filesystem permissions | Atomic temp file then rename; append resumes |
| Amazon S3 / compatible | Access key ID and secret | Custom endpoint, region, path-style, prefix, multipart |
| Google Drive | OAuth user consent; refresh token in keychain | App folder or selected folder; Drive resumable session |
| Microsoft OneDrive | Microsoft user OAuth; refresh token in keychain | Selected Drive item; upload session |
| Azure Blob | Storage account key or shared key; later Entra ID | Container, prefix, block upload |
| FTP / SFTP | Username/password or key; secret in keychain | Explicit TLS for FTP; host-key prompt stored after user approval |

Local OAuth uses a short-lived loopback redirect and never writes tokens to config or
logs. Token refresh is owned by the app layer, with the core accepting a valid credential.

## Queue, retries, and idempotency

The SQLite ledger is the source of truth. Core tables are `destinations`, `meetings`,
`assets`, `upload_jobs`, and `attempts`. Every job has a unique
`destination_id + asset_fingerprint` key, where the fingerprint includes stable path,
size, mtime, and content hash when known. States are `discovered`, `queued`,
`uploading`, `paused`, `failed`, `verified`, and `manifested`.

Before enqueue, reconciliation checks the ledger and the destination metadata. A job
already verified by manifest or object read-back is skipped. A partial upload resumes
when the provider supports it and restarts from a known offset otherwise. Retries use
exponential backoff with jitter, per-destination concurrency, a global worker limit,
cancellation tokens, and a token-bucket bandwidth limiter. Attempts record error class,
bytes transferred, duration, and provider request identity without secrets.

An upload is complete only after the remote bytes are read back and the size and SHA-256
match the local value. Metadata is updated after verification; a metadata failure leaves
the job verified but not manifested, so the next run resumes at manifest writing instead of
reuploading media. Per-job retained attempts are capped at 50
(`MAX_ATTEMPTS_RETAINED_PER_JOB`); `upload_jobs.attempts` retains the aggregate count.

## Destination layout

The reusable metadata writer follows the Nimbus contract:

```text
<configured root>/
  index.json
  README.md
  YYYY/MM/DD/<meeting-id>-<asset-id>.<ext>
  YYYY/MM/DD/<meeting-id>.json
```

The root index is cumulative and organized by meeting UTC start month. The dated manifest
is idempotent by stable source asset ID and records meeting metadata, relative path,
provider object identifier, size, SHA-256, source file type, and completed status. The
README explains the layout and duplicate-prevention fields. Existing documents are merged
rather than replaced.

## User experience and background operation

The tray menu opens Review, Uploads, Settings, Pause All, Resume All, and Quit. Review
groups meetings and assets with filters for type, date, meeting text, and readiness.
Uploads shows per-file state, progress, retries, and history. Settings manage folders,
destinations, concurrency, bandwidth, auto-upload, and credential tests. Auto-watch uses
the same queue and ledger; it never deletes source recordings.

The agent mode can scan on an interval, enqueue selected or eligible assets, and honor
the same pause and bandwidth settings. It is intended for users who prefer a background
service; the Tauri app remains the default interactive entry point.

## Testing

Tests are deterministic and do not touch real recordings or external accounts:

1. Unit tests for path parsing, asset classification, stability, hashing, manifest merge,
   ledger migrations and transitions, retry policy, and queue idempotency.
2. Trait mocks for destination behavior, including transient failures, partial uploads,
   missing metadata, and read-back mismatch.
3. Local filesystem integration tests for the complete discover → enqueue → upload →
   verify → manifest cycle.
4. HTTP mocks for provider request shapes and OAuth token refresh. Container-based S3 and
   SFTP tests run where CI supports them and are otherwise mocked.
5. A headless smoke run using generated fixture recordings only.

All fixtures are created under the repository or system temporary directory. The product
must not move, rename, or delete real Zoom recordings.

## CI and packaging

GitHub Actions runs on `ubuntu-22.04`, `macos-latest`, and `windows-latest`: formatting,
Clippy with warnings denied, headless tests, the static UI copy, and a non-publishing
debug Tauri build. Linux jobs install the required WebKit/GTK packages. macOS and Windows jobs
exercise unsigned developer builds initially.

Release signing is documented but not invented: macOS requires Developer ID
Application/Installer identities plus notarization credentials; Windows requires an EV or
OV code-signing certificate and configurable signing step; Linux artifacts can be AppImage
and platform packages, with signing added when keys are supplied.

## MVP acceptance

The PM acceptance gate is the headless test suite, local end-to-end fixture, six destination
families, README coverage, and a three-OS CI workflow. The first real Actions run closes
desktop-shell verification; release signing is documented separately. Later increments can
add Entra ID OAuth, extra providers, advanced schedules, richer settings UI, and platform
signing.
