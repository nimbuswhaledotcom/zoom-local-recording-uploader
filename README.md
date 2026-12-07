# Zoom Local Recording Uploader

Cross-platform desktop uploader for Zoom **local** recordings. It discovers completed
recordings already on the computer, lets the user choose what may leave the machine, and
uploads it to storage the user controls. The reusable engine is separated from the Tauri UI
so discovery, queueing, the ledger, manifest writing, and destination providers can be
reused by other tools.

## Current capabilities

- Discovers Zoom local-recording folders on Windows, macOS, and Linux from the platform
  default plus user-configured roots.
- Recognizes video, audio-only (including the per-participant files in a meeting's
  `Audio Record` folder), transcript, chat, caption, and other files, and ignores operating
  system files such as `.DS_Store` and `Thumbs.db`. The artifact list used to detect
  in-progress recordings is data, not hard-coded control flow. Folder timestamps are read as
  local time and stored as UTC.
- Uses a local SQLite ledger as the source of truth. Job identity is
  `(destination_id, fingerprint)`, so repeated scans or process restarts never create a
  second upload for an unchanged asset.
- Uploads with bounded concurrency. Transient failures are retried with exponential,
  jittered backoff inside the same run; permanent failures (rejected credentials, missing
  source file, forbidden requests) are not. The attempt history is capped at 50 rows per
  job; aggregate status remains in `upload_jobs`.
- Verifies every object by reading it back and comparing size and SHA-256 before marking
  it verified. Metadata is written only after verification; a `verified` job that has not
  yet been published resumes at manifest writing, not at byte one.
- Publishes a versioned `index.json` listing every meeting and file, an explanatory
  `README.md`, dated media keys, and one `<meeting-id>.json` manifest per meeting.
- Supports local folders, S3 and S3-compatible stores, Azure Blob, Google Drive, OneDrive,
  FTP, FTPS, and SFTP.

## Repository layout

```text
crates/zoom-recording-core    Reusable, UI-independent engine
crates/zoom-uploader-agent    Headless agent, provider factory, request model
crates/zoom-local-uploader    Tauri desktop shell and commands
ui/                           Minimal static review UI served by the desktop shell
docs/ARCHITECTURE.md          Boundaries, data model, and threat/trust notes
LICENSE                       MIT
```

A plain `cargo build`, `cargo test`, or `cargo clippy` at the repository root covers only
the two headless crates (`default-members`). The desktop shell is built explicitly, see
below.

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
development packages. The headless crates (core and agent) need only a C toolchain,
`pkg-config`, and OpenSSL development headers on Linux.

## Run the desktop app

Install the Tauri CLI once, then run it from the desktop crate. The static UI in `ui/` is
served directly; there is no frontend build or copy step.

```sh
cargo install tauri-cli --version "^2" --locked
cd crates/zoom-local-uploader
cargo tauri dev
```

For a local non-bundled executable (still from `crates/zoom-local-uploader`):

```sh
cargo tauri build --debug --no-bundle
```

The current UI can scan, select assets, test a destination's connection, and upload to one
destination pasted as JSON. It can store, check, and delete keychain secrets; it can never
read one back, because secrets are resolved only inside the Rust process. The desktop app
has no tray icon, folder watching, or live progress display. Agent configuration is the
supported path for scripted or scheduled uploads.

## Run the headless agent

`--help` lists the options. With no arguments, the agent prints discovered recordings and
exits:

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
    "kind": "local",
    "concurrency": 2,
    "config": { "root": "/mnt/archive/zoom" }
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

`kind` is one of `local`, `s3`, `azure_blob`, `google_drive`, `onedrive`, `ftp`, `ftps`, or
`sftp`; the `config` object for each kind is described below. Omitted fields use safe
defaults: `discovery` scans the platform default Zoom folder, `concurrency` is 2, and every
`limits` field falls back to its default. Unknown keys at the top level, in `discovery`, and
in `limits` are rejected with an error that names the key, so a typo never silently falls
back to a default. `chunk_bytes` must be between 1 and 268435456 (256 MiB). `selected` is a list of exact asset paths; when omitted,
every ready asset is eligible. `ZOOM_UPLOADER_LEDGER` can supply the ledger path instead of
`ledger_path`; on Unix the ledger directory and file are created readable by the current
user only. Ctrl-C (SIGINT) or SIGTERM stops the run gracefully: transfers are paused, their
progress is saved, and the next run resumes them (a second signal quits immediately). The
exit status is 0 when every file is uploaded, 1 when the run could not complete, 2 for bad
usage, 3 when the run finished but some files are still failed (the next run retries them),
and 130/143 when interrupted.
Secret values in a destination's `config` are replaced with placeholders before the
configuration is stored in the ledger, and URLs and tokens are removed from stored error
messages. The per-destination concurrency is independent of `global_concurrency`; the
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

A reference is always `ZoomLocalUploader/<account>`: the application only reads and writes
keychain entries under that service name and rejects any other reference.

The desktop commands `store_credential`, `credential_exists`, and `delete_credential`
manage that `service/account` keychain entry; there is deliberately no command that returns
a stored secret to the UI. Direct values are supported for ephemeral local testing;
production configurations should use references so the durable file contains no secret.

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

Create a least-privilege key limited to the target bucket/prefix. It needs `PutObject`,
`GetObject`, `DeleteObject` (for the connection test), and `AbortMultipartUpload`;
`ListBucket` is not required.
`path_style` defaults to `true` when `endpoint` is set (MinIO and most compatible stores)
and `false` for AWS. Plain-HTTP endpoints are refused unless `allow_http` is `true`.

Files are sent as multipart uploads in parts of at least 8 MiB (S3 rejects smaller ones),
and a failed or stopped upload aborts its multipart upload. A crash can still leave an
incomplete multipart upload behind; add a bucket lifecycle rule that aborts incomplete
multipart uploads after a few days.

### Azure Blob

```json
{
  "account": "examplestorage",
  "container": "recordings",
  "access_key": "...",
  "prefix": "zoom"
}
```

Use a storage account access key scoped to this container. The current version signs every
request with shared-key authentication; a SAS token is not accepted, and Microsoft Entra ID
OAuth is a later extension.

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

Register a Microsoft public/confidential client, request the `Files.ReadWrite` and
`offline_access` scopes, complete consent offline, and store the refresh token in the
keychain. `Files.ReadWrite` covers the signed-in user's own OneDrive; the broader
`Files.ReadWrite.All` is needed only to write to a drive owned by someone else, so avoid it
unless you must.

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

Plain `ftp` sends the password and the recordings unencrypted, so it is refused unless the
configuration sets `"allow_insecure_ftp": true`; prefer `ftps` or `sftp`. Connections are
reused between operations and every network call has a connect and an I/O timeout. `root`
and remote keys may not contain backslashes, control characters, or `.`/`..` segments.

## Verification, retries, and idempotency

The ledger states progress as `discovered` → `queued` → `uploading` → `verified` →
`manifested`, with `paused` and `failed` as operational states. A job is verified only after
the remote object is read back and its size and SHA-256 match. The manifest/index update is
separate, so a crash after verify resumes at metadata publication. Partial uploads resume
when the destination exposes a resumable offset; otherwise the next attempt restarts from a
known-clean state. Attempts are capped by `max_attempts` and retained history is capped at
50 rows per job. A run waits out the backoff of failed jobs and retries them until they
succeed or run out of attempts; stopping the run cancels the wait. Jobs a previous run left
`uploading` or `paused` are put back in the queue when the next run starts.

The remote key a file was written to is stored with its job, and the manifest always lists
that key. Publishing never replaces `index.json` or a manifest it could not read or parse:
it stops with an error and leaves the job `verified` so the next run retries it.

The v1 index format keeps every meeting and file in one `index.json` of at most 32 MiB
(33554432 bytes). That is roughly 60,000 files, or about 15,000 meetings with four files
each. An `index.json` that is larger than the limit, or that does not parse, makes
publishing stop with an error naming the file and explaining the limit; the existing
`index.json` is left untouched, and the verified jobs stay verified so the next run retries
publishing once the file is fixed. Removing `index.json` is safe: the next run rebuilds it
from the ledger, including meetings published in earlier runs. A destination that outgrows
the limit needs fewer files or a separate destination/prefix for older months.

The manifest contains source identity, remote path, size, SHA-256, timestamps, and final
status. It is merged idempotently and never overwrites a good record with a partial one.

## Development

From the repository root, these cover the headless crates:

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

The desktop crate pulls in GTK/WebKit on Linux, so it is excluded from the default
members; build it explicitly with the Tauri CLI as described above.

## Release signing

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
