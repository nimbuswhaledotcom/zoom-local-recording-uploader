# Zoom Local Recording Uploader

Cross-platform desktop uploader for Zoom **local** recordings. It discovers completed
recordings already on the computer, lets the user choose what may leave the machine, and
uploads it to storage the user controls. The reusable engine is separated from the Tauri UI
so the later Zoom Cloud Recording Exporter can share discovery, queueing, ledger, manifest,
and destination-provider logic.

## Current capabilities

- Discovers Zoom local-recording folders on Windows, macOS, and Linux from the platform
  default plus user-configured roots.
- Recognizes video, audio-only, transcript, chat, caption, and other files. The artifact
  list used to detect in-progress recordings is data, not hard-coded control flow.
- Uses a local SQLite ledger as the source of truth. Job identity is
  `(destination_id, fingerprint)`, so repeated scans or process restarts never create a
  second upload for an unchanged asset.
- Uploads with bounded concurrency and exponential backoff. The attempt history is capped
  at 50 rows per job; aggregate status remains in `upload_jobs`.
- Verifies every object by reading it back and comparing size and SHA-256 before marking
  it verified. Metadata is written only after verification; a `verified` job that has not
  yet been published resumes at manifest writing, not at byte one.
- Publishes a Nimbus-compatible `index.json`, explanatory `README.md`, dated media keys,
  and one `<meeting-id>.json` manifest per meeting.
- Supports local folders, S3 and S3-compatible stores, Azure Blob, Google Drive, OneDrive,
  FTP, FTPS, and SFTP.

## Repository layout

```text
crates/zoom-recording-core    Reusable, UI-independent engine
crates/zoom-uploader-agent    Headless agent, provider factory, request model
crates/zoom-local-uploader    Tauri desktop shell and commands
src/                          Minimal static review UI
docs/ARCHITECTURE.md          Boundaries, data model, and threat/trust notes
.github/workflows/ci.yml      Linux, macOS, and Windows verification
```

## Install build prerequisites

You need Rust through <https://rustup.rs>. The desktop shell uses Tauri 2.

### Windows

Install Visual Studio Build Tools with the Desktop Development with C++ workload and the
WebView2 Evergreen runtime. No npm package manager is required for this static UI.

### macOS

Install the Xcode Command Line Tools:

```sh
xcode-select --install
```

### Linux / Debian or Ubuntu 22.04

```sh
sudo apt update
sudo apt install -y build-essential curl wget file pkg-config \
  libssl-dev libgtk-3-dev libwebkit2gtk-4.1-dev \
  libayatana-appindicator3-dev librsvg2-dev patchelf
```

Other distributions need the equivalents of GTK 3, WebKitGTK 4.1, and appindicator
development packages. The CI file is the executable dependency list.

## Run the desktop app

From the repository root:

```sh
mkdir -p dist
cp index.html dist/index.html
cp -R src dist/src
cargo tauri dev
```

For a local non-bundled executable:

```sh
cargo tauri build --debug --no-bundle
```

The current UI can scan, select assets, and upload to one destination pasted as JSON. The
keychain commands are exposed to the UI; richer settings and credential capture continue in
the next UI increment. Agent configuration is the supported path for scripted or scheduled
uploads.

## Run the headless agent

With no arguments, the agent prints discovered recordings and exits:

```sh
cargo run -p zoom-uploader-agent --bin zoom-local-uploader-agent
```

With a JSON configuration, it runs one complete reconcile/upload cycle:

```sh
cargo run -p zoom-uploader-agent --bin zoom-local-uploader-agent -- agent.json
```

The request shape is:

```json
{
  "discovery": {
    "roots": ["/Users/me/Documents/Zoom"],
    "stability_seconds": 15,
    "max_depth": 5
  },
  "destination": {
    "id": "primary",
    "name": "Primary archive",
    "kind": local | s3 | azure_blob | google_drive | onedrive | ftp | ftps | sftp,
    "concurrency": 2,
    "config": {}
  },
  "selected": ["/absolute/path/zoom_recording.mp4"],
  "limits": {
    "max_attempts": 8,
    "global_concurrency": 4,
    "chunk_bytes": 1048576,
    "bytes_per_second": 2000000
  },
  "ledger_path": "/absolute/path/ledger.sqlite3"
}
```

Omitted fields use safe defaults. `selected` is a list of exact asset paths; when omitted,
every ready asset is eligible. `ZOOM_UPLOADER_LEDGER` can supply the ledger path instead of
`ledger_path`. The per-destination concurrency is independent of `global_concurrency`; the
effective worker count is the lower of the two.

## Destination configuration and credentials

Secrets belong in the OS keychain—Windows Credential Manager, macOS Keychain, or the
freedesktop Secret Service. Do not put them in repositories, logs, or shared config files.
The desktop layer owns keyring integration; the core accepts already-resolved values.
Non-secret routing fields are shown here because the provider needs them to connect.

In an agent config, replace any secret value shown below with a reference:

```json
{"$secret": "ZoomLocalUploader/primary/s3/secret_access_key"}
```

The desktop commands `store_credential` and `load_credential` use that `service/account`
keychain entry. Direct values are supported for ephemeral local testing; production
configurations should use references so the durable file contains no secret.

### Local or network folder

`config`: `{ "root": "/mnt/archive/zoom" }`

### S3 and S3-compatible

```json
{
  "bucket": "recordings",
  "region": "us-east-1",
  "access_key_id": "...",
  "secret_access_key": "...",
  "endpoint": "https://s3.example.com",
  "prefix": "zoom",
  "path_style": true,
  "allow_http": false,
  "session_token": null
}
```

Create a least-privilege key limited to the target bucket/prefix. For MinIO and other
private endpoints, set `endpoint` and usually `path_style: true`.

### Azure Blob

```json
{
  "account": "examplestorage",
  "container": "recordings",
  "access_key": "...",
  "prefix": "zoom"
}
```

Use a stored access key or SAS token scoped to this container. Microsoft Entra ID OAuth is
a later extension; the current MVP uses shared-key authentication.

### Google Drive

Create an OAuth client, request the `drive.file` scope, complete user consent offline, and
store the refresh token in the keychain.

```json
{
  "client_id": "...",
  "client_secret": "...",
  "refresh_token": "...",
  "root_folder_id": "..."
}
```

### OneDrive

Register a Microsoft public/confidential client, request `Files.ReadWrite` or the narrower
`Files.ReadWrite.All` scope appropriate to your tenant, complete consent offline, and store
the refresh token in the keychain.

```json
{
  "client_id": "...",
  "client_secret": "...",
  "refresh_token": "...",
  "drive_id": "...",
  "root_item_id": "root"
}
```

### FTP, FTPS, and SFTP

```json
{
  "protocol": "sftp",
  "host": "files.example.com",
  "port": 22,
  "username": "uploader",
  "password": "...",
  "private_key": "/Users/me/.ssh/id_ed25519",
  "passphrase": "...",
  "root": "/archive/zoom",
  "require_host_verification": true
}
```

For SFTP, either use `password` or `private_key` plus `passphrase`. With
`require_host_verification: true`, the known host must already be present in
`known_hosts` (or the platform default); startup fails closed rather than silently
trusting a changed key.

## Verification, retries, and idempotency

The ledger states progress as `discovered` → `queued` → `uploading` → `verified` →
`manifested`, with `paused` and `failed` as operational states. A job is verified only after
the remote object is read back and its size and SHA-256 match. The manifest/index update is
separate, so a crash after verify resumes at metadata publication. Partial uploads resume
when the destination exposes a resumable offset; otherwise the next attempt restarts from a
known-clean state. Attempts are capped by `max_attempts` and retained history is capped at
50 rows per job.

The manifest contains source identity, remote path, size, SHA-256, timestamps, and final
status. It is merged idempotently and never overwrites a good record with a partial one.

## Local development on low-memory hosts

The shared build host used for this project has limited RAM. Use:

```sh
/home/dreamtcs/happy/Bots/chief_of_staff/bin/lowram-build.sh \
  cargo test -p zoom-recording-core -- --test-threads=1
```

The workspace sets no debuginfo, one codegen unit, and one job by default. Do not run
Tauri/GTK/WebKit compilation locally on that host; GitHub Actions is the desktop-shell
check.

## CI and signing

`.github/workflows/ci.yml` runs formatting, Clippy with warnings denied, headless tests, and
a non-publishing debug Tauri build on `ubuntu-22.04`, `macos-latest`, and
`windows-latest`. It creates no release and signs nothing.

Release signing is configuration, not included secret material:

- **macOS:** Developer ID Application and Installer identities, secure timestamp, and
  notarization credentials/keychain profile. Then staple the ticket.
- **Windows:** an EV/OV code-signing certificate and a signing step for `.exe`/`.msi`;
  store the private key in the signing provider, not the repository.
- **Linux:** AppImage signing when a key is supplied; distribution packages may also need
  repository signatures.

No publisher, certificate, password, or account is invented here.

## Privacy and source safety

The product never deletes or renames source recordings. It reads files, calculates hashes,
uploads selected assets, and records metadata. Fixtures in tests are synthetic and created
under the repository or system temporary directory.
