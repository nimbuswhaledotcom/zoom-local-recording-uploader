//! FTP, FTPS, and SFTP destinations.
//!
//! Connections are pooled and reused across calls, every network operation has a connect
//! and an I/O timeout, and a stale pooled connection is replaced transparently.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::io::{Read, Seek, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::{
    DestinationFailure, DestinationProvider, DestinationResult, PutResult, TestConnectionReport,
    UploadSession,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const IO_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_IDLE_CONNECTIONS: usize = 4;
/// Verification reads this much per request; every ranged FTP read costs a data connection.
const READ_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferProtocol {
    Ftp,
    Ftps,
    Sftp,
}

impl TransferProtocol {
    fn default_port(self) -> u16 {
        match self {
            Self::Ftp | Self::Ftps => 21,
            Self::Sftp => 22,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct FileTransferConfig {
    pub protocol: TransferProtocol,
    pub host: String,
    #[serde(default)]
    pub port: Option<u16>,
    pub username: String,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub private_key: Option<PathBuf>,
    #[serde(default)]
    pub passphrase: Option<String>,
    #[serde(default)]
    pub root: String,
    #[serde(default = "default_true")]
    pub require_host_verification: bool,
    #[serde(default)]
    pub known_hosts: Option<PathBuf>,
    /// Plain FTP sends the password and the recordings unencrypted. It is refused unless
    /// this is explicitly set; prefer `ftps` or `sftp`.
    #[serde(default)]
    pub allow_insecure_ftp: bool,
}

impl std::fmt::Debug for FileTransferConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileTransferConfig")
            .field("protocol", &self.protocol)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("private_key", &self.private_key)
            .field(
                "passphrase",
                &self.passphrase.as_ref().map(|_| "<redacted>"),
            )
            .field("root", &self.root)
            .field("require_host_verification", &self.require_host_verification)
            .field("known_hosts", &self.known_hosts)
            .field("allow_insecure_ftp", &self.allow_insecure_ftp)
            .finish()
    }
}

fn default_true() -> bool {
    true
}

fn permanent<E: std::fmt::Display>(error: E) -> DestinationFailure {
    DestinationFailure::permanent(error.to_string())
}

fn transient<E: std::fmt::Display>(error: E) -> DestinationFailure {
    DestinationFailure::transient(error.to_string())
}

/// Reject anything that could change the meaning of a path or smuggle a protocol command:
/// control characters (FTP is line based, so CR/LF would inject commands), backslashes,
/// and `.`/`..` segments.
fn validate_remote_text(value: &str, what: &str) -> DestinationResult<()> {
    if value.chars().any(|c| c.is_control() || c == '\\') {
        return Err(permanent(format!(
            "{what} contains a control character or backslash"
        )));
    }
    if value
        .split('/')
        .any(|segment| segment == "." || segment == "..")
    {
        return Err(permanent(format!("{what} contains a '.' or '..' segment")));
    }
    Ok(())
}

fn remote_path(root: &str, key: &str) -> DestinationResult<String> {
    validate_remote_text(root, "remote root")?;
    validate_remote_text(key, "remote path")?;
    let key = key.trim_matches('/');
    if key.is_empty() {
        return Err(permanent("remote path is empty"));
    }
    let root = root.trim_end_matches('/');
    // With no configured root, paths are relative to the login directory.
    Ok(if root.is_empty() {
        key.to_owned()
    } else {
        format!("{root}/{key}")
    })
}

fn parent(path: &str) -> Option<String> {
    path.rsplit_once('/')
        .map(|(parent, _)| parent.to_owned())
        .filter(|parent| !parent.is_empty())
}

/// Read until `length` bytes are collected or the stream ends; a single `read` may return
/// fewer bytes than requested long before end of file.
fn read_fill<R: Read + ?Sized>(reader: &mut R, length: usize) -> std::io::Result<Vec<u8>> {
    let mut buffer = vec![0_u8; length];
    let mut filled = 0;
    while filled < length {
        match reader.read(&mut buffer[filled..]) {
            Ok(0) => break,
            Ok(count) => filled += count,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    buffer.truncate(filled);
    Ok(buffer)
}

fn home_known_hosts() -> Option<PathBuf> {
    if let Some(home) = std::env::var_os("HOME") {
        let path = PathBuf::from(home).join(".ssh/known_hosts");
        if path.is_file() {
            return Some(path);
        }
    }
    std::env::var_os("USERPROFILE").map(|home| PathBuf::from(home).join(".ssh/known_hosts"))
}

fn tcp_connect(
    host: &str,
    port: u16,
    connect: Duration,
    io: Duration,
) -> DestinationResult<TcpStream> {
    let addresses = (host, port)
        .to_socket_addrs()
        .map_err(|error| transient(format!("resolve {host}: {error}")))?;
    let mut last = None;
    for address in addresses {
        match TcpStream::connect_timeout(&address, connect) {
            Ok(stream) => {
                stream.set_read_timeout(Some(io)).map_err(transient)?;
                stream.set_write_timeout(Some(io)).map_err(transient)?;
                return Ok(stream);
            }
            Err(error) => last = Some(error),
        }
    }
    Err(transient(match last {
        Some(error) => format!("connect {host}:{port}: {error}"),
        None => format!("connect {host}:{port}: no addresses"),
    }))
}

// ---------------------------------------------------------------------------------------
// FTP

fn ftp_err(error: suppaftp::FtpError) -> DestinationFailure {
    use suppaftp::FtpError;
    match &error {
        // 4xx replies are temporary conditions; 5xx (login refused, file unavailable,
        // command rejected) will fail the same way again.
        FtpError::UnexpectedResponse(response) if (400..500).contains(&response.status.code()) => {
            transient(error)
        }
        FtpError::UnexpectedResponse(_) | FtpError::SecureError(_) => permanent(error),
        _ => transient(error),
    }
}

fn ftp_missing(error: &suppaftp::FtpError) -> bool {
    matches!(error, suppaftp::FtpError::UnexpectedResponse(response)
        if response.status == suppaftp::Status::FileUnavailable)
}

fn ftp_size<T: suppaftp::TlsStream>(
    ftp: &mut suppaftp::ImplFtpStream<T>,
    path: &str,
) -> DestinationResult<Option<u64>> {
    match ftp.size(path) {
        Ok(size) => Ok(Some(size as u64)),
        Err(error) if ftp_missing(&error) => Ok(None),
        Err(error) => Err(ftp_err(error)),
    }
}

fn ftp_offset(offset: u64) -> DestinationResult<usize> {
    usize::try_from(offset).map_err(|_| permanent("file offset does not fit on this platform"))
}

fn ftp_mkdirs<T: suppaftp::TlsStream>(ftp: &mut suppaftp::ImplFtpStream<T>, path: &str) {
    let mut current = String::new();
    if path.starts_with('/') {
        current.push('/');
    }
    for component in path.split('/').filter(|part| !part.is_empty()) {
        if !current.is_empty() && !current.ends_with('/') {
            current.push('/');
        }
        current.push_str(component);
        // An existing directory is reported as an error; a real failure shows up on the
        // transfer that follows, with a clearer message.
        let _ = ftp.mkdir(&current);
    }
}

fn ftp_read_range<T: suppaftp::TlsStream>(
    ftp: &mut suppaftp::ImplFtpStream<T>,
    path: &str,
    offset: u64,
    length: usize,
) -> DestinationResult<Vec<u8>> {
    let Some(total) = ftp_size(ftp, path)? else {
        return Err(permanent(format!("remote file not found: {path}")));
    };
    if offset >= total {
        return Ok(Vec::new());
    }
    let wanted = (length as u64).min(total - offset) as usize;
    ftp.resume_transfer(ftp_offset(offset)?).map_err(ftp_err)?;
    let mut stream = ftp.retr_as_stream(path).map_err(ftp_err)?;
    let data = match read_fill(&mut stream, wanted) {
        Ok(data) => data,
        Err(error) => {
            let _ = ftp.abort(stream);
            return Err(transient(format!("read failed: {error}")));
        }
    };
    // Closing the data connection ends the transfer. If the whole file was not consumed the
    // server may answer with "transfer aborted" instead of "complete", which is expected
    // here: either way it sends exactly one reply, so the control connection stays in sync
    // and can be reused. (ABOR is avoided on purpose: when the transfer has already finished
    // servers answer it with a second, unsolicited-looking 226 that desynchronizes the
    // connection.)
    let consumed_everything = offset + data.len() as u64 >= total;
    match stream.finish() {
        Ok(()) => {}
        Err(suppaftp::FtpError::UnexpectedResponse(response))
            if !consumed_everything && matches!(response.status.code(), 426 | 450 | 451) => {}
        Err(error) => return Err(ftp_err(error)),
    }
    Ok(data)
}

fn ftp_write_at<T: suppaftp::TlsStream>(
    ftp: &mut suppaftp::ImplFtpStream<T>,
    path: &str,
    offset: u64,
    data: &[u8],
) -> DestinationResult<()> {
    if let Some(parent) = parent(path) {
        ftp_mkdirs(ftp, &parent);
    }
    let mut stream = if offset == 0 {
        // STOR replaces any existing file, so a restart never appends to stale data.
        ftp.put_with_stream(path).map_err(ftp_err)?
    } else {
        let remote = ftp_size(ftp, path)?.unwrap_or(0);
        if remote != offset {
            return Err(transient(format!(
                "remote file has {remote} bytes but the upload is at {offset}"
            )));
        }
        ftp.append_with_stream(path).map_err(ftp_err)?
    };
    stream
        .write_all(data)
        .map_err(|error| transient(format!("write failed: {error}")))?;
    stream.finish().map_err(ftp_err)
}

enum FtpConnection {
    Plain(suppaftp::FtpStream),
    Tls(suppaftp::NativeTlsFtpStream),
}

macro_rules! ftp {
    ($connection:expr, $inner:ident => $body:expr) => {
        match $connection {
            FtpConnection::Plain($inner) => $body,
            FtpConnection::Tls($inner) => $body,
        }
    };
}

// ---------------------------------------------------------------------------------------
// SFTP

fn sftp_err(error: ssh2::Error) -> DestinationFailure {
    match error.code() {
        // 2 = no such file, 3 = permission denied, 8 = operation unsupported.
        ssh2::ErrorCode::SFTP(2) | ssh2::ErrorCode::SFTP(3) | ssh2::ErrorCode::SFTP(8) => {
            permanent(error)
        }
        // -18 = authentication failed, -19 = public key rejected.
        ssh2::ErrorCode::Session(-18) | ssh2::ErrorCode::Session(-19) => permanent(error),
        _ => transient(error),
    }
}

fn sftp_missing(error: &ssh2::Error) -> bool {
    matches!(error.code(), ssh2::ErrorCode::SFTP(2))
}

fn sftp_size(sftp: &ssh2::Sftp, path: &str) -> DestinationResult<Option<u64>> {
    match sftp.stat(std::path::Path::new(path)) {
        Ok(stat) => Ok(Some(stat.size.unwrap_or(0))),
        Err(error) if sftp_missing(&error) => Ok(None),
        Err(error) => Err(sftp_err(error)),
    }
}

fn sftp_mkdirs(sftp: &ssh2::Sftp, path: &str) -> DestinationResult<()> {
    let mut current = String::new();
    if path.starts_with('/') {
        current.push('/');
    }
    for component in path.split('/').filter(|part| !part.is_empty()) {
        if !current.is_empty() && !current.ends_with('/') {
            current.push('/');
        }
        current.push_str(component);
        let path = std::path::Path::new(&current);
        if sftp.stat(path).is_err() {
            if let Err(error) = sftp.mkdir(path, 0o755) {
                // Another writer may have created it in the meantime.
                if sftp.stat(path).is_err() {
                    return Err(sftp_err(error));
                }
            }
        }
    }
    Ok(())
}

struct SftpConnection {
    session: ssh2::Session,
    sftp: ssh2::Sftp,
}

// ---------------------------------------------------------------------------------------

/// Idle connections kept for reuse.
struct Pool<C> {
    idle: Mutex<Vec<C>>,
}

impl<C> Pool<C> {
    fn new() -> Self {
        Self {
            idle: Mutex::new(Vec::new()),
        }
    }

    fn take(&self) -> Option<C> {
        self.idle.lock().unwrap_or_else(|e| e.into_inner()).pop()
    }

    fn put(&self, connection: C) {
        let mut idle = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        if idle.len() < MAX_IDLE_CONNECTIONS {
            idle.push(connection);
        }
    }
}

struct Pools {
    ftp: Pool<FtpConnection>,
    sftp: Pool<SftpConnection>,
}

/// FTP/FTPS/SFTP engine with pooled, reusable connections.
#[derive(Clone)]
pub struct FileTransferDestination {
    config: FileTransferConfig,
    connect_timeout: Duration,
    io_timeout: Duration,
    pools: Arc<Pools>,
}

impl std::fmt::Debug for FileTransferDestination {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileTransferDestination")
            .field("config", &self.config)
            .finish()
    }
}

impl FileTransferDestination {
    pub fn new(config: FileTransferConfig) -> Self {
        Self::with_timeouts(config, CONNECT_TIMEOUT, IO_TIMEOUT)
    }

    /// Like [`Self::new`] with explicit connect and per-operation I/O timeouts.
    pub fn with_timeouts(
        config: FileTransferConfig,
        connect_timeout: Duration,
        io_timeout: Duration,
    ) -> Self {
        Self {
            config,
            connect_timeout,
            io_timeout,
            pools: Arc::new(Pools {
                ftp: Pool::new(),
                sftp: Pool::new(),
            }),
        }
    }

    fn address(&self) -> (String, u16) {
        (
            self.config.host.clone(),
            self.config
                .port
                .unwrap_or(self.config.protocol.default_port()),
        )
    }

    fn connect_ftp(&self) -> DestinationResult<FtpConnection> {
        if self.config.protocol == TransferProtocol::Ftp && !self.config.allow_insecure_ftp {
            return Err(permanent(
                "plain FTP sends credentials and recordings unencrypted; use ftps or sftp, \
                 or set allow_insecure_ftp to true to accept the risk",
            ));
        }
        let (host, port) = self.address();
        let (connect, io) = (self.connect_timeout, self.io_timeout);
        let tcp = tcp_connect(&host, port, connect, io)?;
        let builder = move |address: std::net::SocketAddr| -> suppaftp::FtpResult<TcpStream> {
            let stream = TcpStream::connect_timeout(&address, connect)
                .map_err(suppaftp::FtpError::ConnectionError)?;
            stream
                .set_read_timeout(Some(io))
                .and_then(|_| stream.set_write_timeout(Some(io)))
                .map_err(suppaftp::FtpError::ConnectionError)?;
            Ok(stream)
        };
        let password = self.config.password.clone().unwrap_or_default();
        let username = self.config.username.clone();
        let mut connection = match self.config.protocol {
            TransferProtocol::Ftps => {
                let plain =
                    suppaftp::NativeTlsFtpStream::connect_with_stream(tcp).map_err(ftp_err)?;
                let connector = native_tls::TlsConnector::new().map_err(transient)?;
                FtpConnection::Tls(
                    plain
                        .into_secure(suppaftp::NativeTlsConnector::from(connector), &host)
                        .map_err(ftp_err)?
                        .passive_stream_builder(builder),
                )
            }
            _ => FtpConnection::Plain(
                suppaftp::FtpStream::connect_with_stream(tcp)
                    .map_err(ftp_err)?
                    .passive_stream_builder(builder),
            ),
        };
        ftp!(&mut connection, ftp => {
            ftp.login(&username, &password).map_err(ftp_err)?;
            ftp.transfer_type(suppaftp::types::FileType::Binary).map_err(ftp_err)?;
        });
        Ok(connection)
    }

    fn connect_sftp(&self) -> DestinationResult<SftpConnection> {
        let config = &self.config;
        let (host, port) = self.address();
        let tcp = tcp_connect(&host, port, self.connect_timeout, self.io_timeout)?;
        let mut session = ssh2::Session::new().map_err(permanent)?;
        session.set_timeout(self.io_timeout.as_millis().min(u32::MAX as u128) as u32);
        session.set_tcp_stream(tcp);
        session.handshake().map_err(transient)?;
        if config.require_host_verification {
            let (key, _) = session
                .host_key()
                .ok_or_else(|| permanent("SSH host did not present a key"))?;
            let known_hosts = config
                .known_hosts
                .clone()
                .or_else(home_known_hosts)
                .ok_or_else(|| {
                    permanent(
                        "SSH host verification requested but no known_hosts file is available",
                    )
                })?;
            let mut known = session.known_hosts().map_err(permanent)?;
            known
                .read_file(&known_hosts, ssh2::KnownHostFileKind::OpenSSH)
                .map_err(|error| permanent(format!("could not read SSH known_hosts: {error}")))?;
            match known.check_port(&host, port, key) {
                ssh2::CheckResult::Match => {}
                ssh2::CheckResult::NotFound => {
                    return Err(permanent(format!(
                        "SSH host {host}:{port} is not in known_hosts"
                    )));
                }
                ssh2::CheckResult::Mismatch => {
                    return Err(permanent(format!(
                        "SSH host key mismatch for {host}:{port}"
                    )));
                }
                ssh2::CheckResult::Failure => {
                    return Err(permanent("could not verify SSH host key"));
                }
            }
        }
        if let Some(path) = &config.private_key {
            session
                .userauth_pubkey_memory(
                    &config.username,
                    None,
                    std::str::from_utf8(&std::fs::read(path).map_err(transient)?)
                        .map_err(permanent)?,
                    config.passphrase.as_deref(),
                )
                .map_err(sftp_err)?;
        } else {
            let password = config.password.clone().unwrap_or_default();
            session
                .userauth_password(&config.username, &password)
                .map_err(sftp_err)?;
        }
        let sftp = session.sftp().map_err(sftp_err)?;
        Ok(SftpConnection { session, sftp })
    }

    /// Run `operation` on a pooled (or new) FTP connection. A failure on a reused
    /// connection may only mean the server closed it while idle, so it is retried once on a
    /// fresh connection. Connections are returned to the pool only after success.
    async fn with_ftp<T, F>(&self, operation: F) -> DestinationResult<T>
    where
        F: Fn(&mut FtpConnection) -> DestinationResult<T> + Send + 'static,
        T: Send + 'static,
    {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            if let Some(mut connection) = this.pools.ftp.take() {
                match operation(&mut connection) {
                    Ok(value) => {
                        this.pools.ftp.put(connection);
                        return Ok(value);
                    }
                    Err(DestinationFailure::Transient(_)) => {}
                    Err(error) => return Err(error),
                }
            }
            let mut connection = this.connect_ftp()?;
            let value = operation(&mut connection)?;
            this.pools.ftp.put(connection);
            Ok(value)
        })
        .await
        .map_err(transient)?
    }

    async fn with_sftp<T, F>(&self, operation: F) -> DestinationResult<T>
    where
        F: Fn(&ssh2::Sftp) -> DestinationResult<T> + Send + 'static,
        T: Send + 'static,
    {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            if let Some(connection) = this.pools.sftp.take() {
                match operation(&connection.sftp) {
                    Ok(value) => {
                        this.pools.sftp.put(connection);
                        return Ok(value);
                    }
                    Err(DestinationFailure::Transient(_)) => {
                        let _ = connection.session.disconnect(None, "retry", None);
                    }
                    Err(error) => return Err(error),
                }
            }
            let connection = this.connect_sftp()?;
            let value = operation(&connection.sftp)?;
            this.pools.sftp.put(connection);
            Ok(value)
        })
        .await
        .map_err(transient)?
    }

    fn is_sftp(&self) -> bool {
        self.config.protocol == TransferProtocol::Sftp
    }

    async fn size_of(&self, path: String) -> DestinationResult<Option<u64>> {
        if self.is_sftp() {
            self.with_sftp(move |sftp| sftp_size(sftp, &path)).await
        } else {
            self.with_ftp(move |ftp| ftp!(ftp, ftp => ftp_size(ftp, &path)))
                .await
        }
    }
}

#[async_trait]
impl DestinationProvider for FileTransferDestination {
    fn name(&self) -> &'static str {
        match self.config.protocol {
            TransferProtocol::Ftp => "ftp",
            TransferProtocol::Ftps => "ftps",
            TransferProtocol::Sftp => "sftp",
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
                message: "temporary write/read/delete succeeded".into(),
            })
        } else {
            Err(DestinationFailure::permanent("probe read-back mismatch"))
        }
    }

    async fn ensure_root(&self) -> DestinationResult<()> {
        validate_remote_text(&self.config.root, "remote root")?;
        let root = self.config.root.trim_end_matches('/').to_owned();
        if self.is_sftp() {
            self.with_sftp(move |sftp| sftp_mkdirs(sftp, &root)).await
        } else {
            self.with_ftp(move |ftp| {
                ftp!(ftp, ftp => ftp_mkdirs(ftp, &root));
                Ok(())
            })
            .await
        }
    }

    async fn object_exists(&self, key: &str) -> DestinationResult<bool> {
        let path = remote_path(&self.config.root, key)?;
        Ok(self.size_of(path).await?.is_some())
    }

    async fn remote_size(&self, key: &str) -> DestinationResult<Option<u64>> {
        let path = remote_path(&self.config.root, key)?;
        self.size_of(path).await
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
        let path = remote_path(&self.config.root, key)?;
        if self.is_sftp() {
            return self
                .with_sftp(move |sftp| {
                    let mut file = sftp.open(std::path::Path::new(&path)).map_err(sftp_err)?;
                    file.seek(std::io::SeekFrom::Start(offset))
                        .map_err(|error| transient(format!("seek failed: {error}")))?;
                    read_fill(&mut file, length)
                        .map_err(|error| transient(format!("read failed: {error}")))
                })
                .await;
        }
        self.with_ftp(move |ftp| ftp!(ftp, ftp => ftp_read_range(ftp, &path, offset, length)))
            .await
    }

    fn preferred_read_bytes(&self) -> usize {
        READ_BYTES
    }

    async fn write_small_unchecked(
        &self,
        key: &str,
        bytes: Vec<u8>,
    ) -> DestinationResult<PutResult> {
        let path = remote_path(&self.config.root, key)?;
        if self.is_sftp() {
            self.with_sftp(move |sftp| {
                if let Some(parent) = parent(&path) {
                    sftp_mkdirs(sftp, &parent)?;
                }
                let mut file = sftp
                    .open_mode(
                        std::path::Path::new(&path),
                        ssh2::OpenFlags::WRITE
                            | ssh2::OpenFlags::CREATE
                            | ssh2::OpenFlags::TRUNCATE,
                        0o644,
                        ssh2::OpenType::File,
                    )
                    .map_err(sftp_err)?;
                file.write_all(&bytes)
                    .map_err(|error| transient(format!("write failed: {error}")))?;
                Ok(PutResult::default())
            })
            .await
        } else {
            self.with_ftp(move |ftp| {
                ftp!(ftp, ftp => ftp_write_at(ftp, &path, 0, &bytes))?;
                Ok(PutResult::default())
            })
            .await
        }
    }

    async fn begin_upload(
        &self,
        key: &str,
        size: u64,
        resume_from: Option<u64>,
    ) -> DestinationResult<UploadSession> {
        let path = remote_path(&self.config.root, key)?;
        // The remote file is the source of truth for how much of an interrupted upload
        // survived; start over when asked to, or when it cannot be a prefix of this file.
        let existing = self.size_of(path.clone()).await?.unwrap_or(0);
        let wants_resume = resume_from.unwrap_or(0) > 0;
        let next_offset = if wants_resume && existing > 0 && existing <= size {
            existing
        } else {
            if existing > 0 {
                self.delete(key).await?;
            }
            0
        };
        Ok(UploadSession {
            key: key.to_owned(),
            next_offset,
            parts: Vec::new(),
            state: serde_json::json!({ "path": path }),
        })
    }

    async fn put_part(
        &self,
        session: &mut UploadSession,
        chunk: bytes::Bytes,
    ) -> DestinationResult<super::UploadedPart> {
        let path = session
            .state
            .get("path")
            .and_then(|value| value.as_str())
            .ok_or_else(|| permanent("transfer session has no path"))?
            .to_owned();
        let offset = session.next_offset;
        let data = chunk.clone();
        if self.is_sftp() {
            self.with_sftp(move |sftp| {
                if let Some(parent) = parent(&path) {
                    sftp_mkdirs(sftp, &parent)?;
                }
                // Positioned writes: no APPEND flag, which would ignore the seek.
                let mut flags = ssh2::OpenFlags::WRITE | ssh2::OpenFlags::CREATE;
                if offset == 0 {
                    flags |= ssh2::OpenFlags::TRUNCATE;
                }
                let mut file = sftp
                    .open_mode(
                        std::path::Path::new(&path),
                        flags,
                        0o644,
                        ssh2::OpenType::File,
                    )
                    .map_err(sftp_err)?;
                file.seek(std::io::SeekFrom::Start(offset))
                    .map_err(|error| transient(format!("seek failed: {error}")))?;
                file.write_all(&data)
                    .map_err(|error| transient(format!("write failed: {error}")))?;
                Ok(())
            })
            .await?;
        } else {
            self.with_ftp(move |ftp| ftp!(ftp, ftp => ftp_write_at(ftp, &path, offset, &data)))
                .await?;
        }
        let part = super::UploadedPart {
            number: session.parts.len() + 1,
            size: chunk.len() as u64,
            identifier: None,
        };
        session.next_offset += part.size;
        session.parts.push(part.clone());
        Ok(part)
    }

    async fn complete_upload(&self, _session: UploadSession) -> DestinationResult<PutResult> {
        Ok(PutResult::default())
    }

    async fn delete(&self, key: &str) -> DestinationResult<()> {
        let path = remote_path(&self.config.root, key)?;
        if self.is_sftp() {
            self.with_sftp(move |sftp| match sftp.unlink(std::path::Path::new(&path)) {
                Ok(()) => Ok(()),
                Err(error) if sftp_missing(&error) => Ok(()),
                Err(error) => Err(sftp_err(error)),
            })
            .await
        } else {
            self.with_ftp(move |ftp| {
                ftp!(ftp, ftp => match ftp.rm(&path) {
                    Ok(()) => Ok(()),
                    // 550 means both "no such file" and "not allowed"; tell them apart.
                    Err(error) if ftp_missing(&error) => match ftp_size(ftp, &path)? {
                        None => Ok(()),
                        Some(_) => Err(ftp_err(error)),
                    },
                    Err(error) => Err(ftp_err(error)),
                })
            })
            .await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reader that returns one byte per call, like a slow network socket.
    struct Trickle(Vec<u8>, usize);

    impl Read for Trickle {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.1 >= self.0.len() || buf.is_empty() {
                return Ok(0);
            }
            buf[0] = self.0[self.1];
            self.1 += 1;
            Ok(1)
        }
    }

    #[test]
    fn read_fill_collects_short_reads_until_full_or_eof() {
        let mut reader = Trickle(b"abcdefgh".to_vec(), 0);
        assert_eq!(read_fill(&mut reader, 5).unwrap(), b"abcde");
        // Fewer bytes left than requested: returns what remains, then empty.
        assert_eq!(read_fill(&mut reader, 10).unwrap(), b"fgh");
        assert!(read_fill(&mut reader, 10).unwrap().is_empty());
    }

    #[test]
    fn remote_paths_reject_traversal_and_injection() {
        assert_eq!(
            remote_path("/archive", "a/b.mp4").unwrap(),
            "/archive/a/b.mp4"
        );
        assert_eq!(remote_path("", "a/b.mp4").unwrap(), "a/b.mp4");
        for key in ["../x", "a/../x", "a/./x", "a\\b", "a\r\nDELE x", "a\0b"] {
            assert!(
                remote_path("/archive", key).is_err(),
                "{key:?} should be rejected"
            );
        }
        for root in ["/a/../b", "C:\\data", "/a\nb"] {
            assert!(
                remote_path(root, "k").is_err(),
                "root {root:?} should be rejected"
            );
        }
        assert!(remote_path("/archive", "").is_err());
    }

    #[test]
    fn sftp_error_codes_are_classified() {
        let missing = ssh2::Error::new(ssh2::ErrorCode::SFTP(2), "no such file");
        assert!(sftp_missing(&missing));
        assert!(matches!(
            sftp_err(missing),
            DestinationFailure::Permanent(_)
        ));
        let lost = ssh2::Error::new(ssh2::ErrorCode::SFTP(7), "connection lost");
        assert!(!sftp_missing(&lost));
        assert!(matches!(sftp_err(lost), DestinationFailure::Transient(_)));
        let auth = ssh2::Error::new(ssh2::ErrorCode::Session(-18), "auth failed");
        assert!(matches!(sftp_err(auth), DestinationFailure::Permanent(_)));
    }

    #[test]
    fn ftp_replies_are_classified() {
        use suppaftp::{FtpError, Status};
        let response = |status| {
            FtpError::UnexpectedResponse(suppaftp::types::Response {
                status,
                body: Vec::new(),
            })
        };
        assert!(matches!(
            ftp_err(response(Status::FileUnavailable)),
            DestinationFailure::Permanent(_)
        ));
        assert!(matches!(
            ftp_err(response(Status::NotLoggedIn)),
            DestinationFailure::Permanent(_)
        ));
        assert!(matches!(
            ftp_err(response(Status::NotAvailable)),
            DestinationFailure::Transient(_)
        ));
        assert!(matches!(
            ftp_err(FtpError::ConnectionError(std::io::Error::other("reset"))),
            DestinationFailure::Transient(_)
        ));
    }

    // ---- in-process FTP server ----------------------------------------------------------

    use std::collections::HashMap;
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;

    #[derive(Default)]
    struct FtpState {
        files: HashMap<String, Vec<u8>>,
        /// A file of this size whose bytes are generated on demand (never stored).
        huge: Option<(String, u64)>,
        deny_delete: bool,
        /// Reply to every SIZE with this line instead of answering normally.
        size_reply: Option<&'static str>,
        /// Send RETR data in segments of this many bytes, pausing between them.
        trickle: Option<usize>,
        connections: usize,
    }

    fn huge_byte(offset: u64) -> u8 {
        (offset % 251) as u8
    }

    fn start_ftp(state: Arc<Mutex<FtpState>>) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for control in listener.incoming().flatten() {
                state.lock().unwrap().connections += 1;
                let state = state.clone();
                std::thread::spawn(move || {
                    let _ = serve_ftp(control, state);
                });
            }
        });
        port
    }

    fn serve_ftp(control: TcpStream, state: Arc<Mutex<FtpState>>) -> std::io::Result<()> {
        let mut writer = control.try_clone()?;
        let mut reader = BufReader::new(control);
        writer.write_all(b"220 test server ready\r\n")?;
        let mut rest = 0_u64;
        let mut data_listener: Option<TcpListener> = None;
        let mut line = String::new();
        loop {
            line.clear();
            if reader.read_line(&mut line)? == 0 {
                return Ok(());
            }
            let text = line.trim_end().to_owned();
            let (command, argument) = text.split_once(' ').unwrap_or((text.as_str(), ""));
            let argument = argument.to_owned();
            let reply = |writer: &mut TcpStream, text: &str| {
                writer.write_all(format!("{text}\r\n").as_bytes())
            };
            match command.to_ascii_uppercase().as_str() {
                "USER" => reply(&mut writer, "331 password please")?,
                "PASS" => reply(&mut writer, "230 logged in")?,
                "TYPE" => reply(&mut writer, "200 binary")?,
                "NOOP" => reply(&mut writer, "200 ok")?,
                "MKD" => reply(&mut writer, "257 created")?,
                "EPSV" | "PASV" => {
                    let listener = TcpListener::bind("127.0.0.1:0")?;
                    let port = listener.local_addr()?.port();
                    data_listener = Some(listener);
                    if command.eq_ignore_ascii_case("EPSV") {
                        reply(
                            &mut writer,
                            &format!("229 Entering Extended Passive Mode (|||{port}|)"),
                        )?;
                    } else {
                        reply(
                            &mut writer,
                            &format!(
                                "227 Entering Passive Mode (127,0,0,1,{},{})",
                                port / 256,
                                port % 256
                            ),
                        )?;
                    }
                }
                "REST" => {
                    rest = argument.parse().unwrap_or(0);
                    reply(&mut writer, "350 restarting")?;
                }
                "SIZE" => {
                    let size_reply = state.lock().unwrap().size_reply;
                    if let Some(raw) = size_reply {
                        reply(&mut writer, raw)?;
                        continue;
                    }
                    let state = state.lock().unwrap();
                    let size = match &state.huge {
                        Some((name, size)) if *name == argument => Some(*size),
                        _ => state.files.get(&argument).map(|data| data.len() as u64),
                    };
                    match size {
                        Some(size) => reply(&mut writer, &format!("213 {size}"))?,
                        None => reply(&mut writer, "550 no such file")?,
                    }
                }
                "RETR" => {
                    let (content, huge, trickle) = {
                        let state = state.lock().unwrap();
                        let huge = state.huge.clone().filter(|(name, _)| *name == argument);
                        (state.files.get(&argument).cloned(), huge, state.trickle)
                    };
                    if content.is_none() && huge.is_none() {
                        reply(&mut writer, "550 no such file")?;
                        continue;
                    }
                    reply(&mut writer, "150 opening data connection")?;
                    let (mut data, _) = data_listener.take().unwrap().accept()?;
                    let start = rest;
                    rest = 0;
                    let total = huge
                        .as_ref()
                        .map(|(_, size)| *size)
                        .unwrap_or_else(|| content.as_ref().unwrap().len() as u64);
                    let mut position = start;
                    let mut failed = false;
                    while position < total {
                        let take = trickle
                            .unwrap_or(64 * 1024)
                            .min((total - position) as usize);
                        let segment: Vec<u8> = match &content {
                            Some(content) => {
                                content[position as usize..position as usize + take].to_vec()
                            }
                            None => (0..take as u64).map(|n| huge_byte(position + n)).collect(),
                        };
                        if data.write_all(&segment).is_err() {
                            failed = true;
                            break;
                        }
                        position += take as u64;
                        if trickle.is_some() {
                            std::thread::sleep(std::time::Duration::from_millis(2));
                        }
                    }
                    drop(data);
                    if failed {
                        reply(&mut writer, "426 transfer aborted")?;
                    } else {
                        reply(&mut writer, "226 transfer complete")?;
                    }
                }
                "STOR" | "APPE" => {
                    reply(&mut writer, "150 ready for data")?;
                    let (mut data, _) = data_listener.take().unwrap().accept()?;
                    let mut received = Vec::new();
                    data.read_to_end(&mut received)?;
                    let mut state = state.lock().unwrap();
                    let entry = state.files.entry(argument.clone()).or_default();
                    if command.eq_ignore_ascii_case("STOR") {
                        entry.truncate(rest as usize);
                    }
                    rest = 0;
                    entry.extend_from_slice(&received);
                    drop(state);
                    reply(&mut writer, "226 stored")?;
                }
                "DELE" => {
                    let mut state = state.lock().unwrap();
                    if state.deny_delete {
                        reply(&mut writer, "550 permission denied")?;
                    } else if state.files.remove(&argument).is_some() {
                        reply(&mut writer, "250 deleted")?;
                    } else {
                        reply(&mut writer, "550 no such file")?;
                    }
                }
                "ABOR" => reply(&mut writer, "226 abort successful")?,
                "QUIT" => {
                    reply(&mut writer, "221 bye")?;
                    return Ok(());
                }
                _ => reply(&mut writer, "502 not implemented")?,
            }
        }
    }

    fn ftp_destination(port: u16) -> FileTransferDestination {
        FileTransferDestination::with_timeouts(
            FileTransferConfig {
                protocol: TransferProtocol::Ftp,
                host: "127.0.0.1".into(),
                port: Some(port),
                username: "u".into(),
                password: Some("p".into()),
                private_key: None,
                passphrase: None,
                root: "/archive".into(),
                require_host_verification: true,
                known_hosts: None,
                allow_insecure_ftp: true,
            },
            Duration::from_secs(5),
            Duration::from_secs(10),
        )
    }

    fn ftp_fixture() -> (Arc<Mutex<FtpState>>, FileTransferDestination) {
        let state = Arc::new(Mutex::new(FtpState::default()));
        let port = start_ftp(state.clone());
        (state, ftp_destination(port))
    }

    #[tokio::test]
    async fn ftp_operations_reuse_one_connection() {
        let (state, destination) = ftp_fixture();
        destination
            .write_small("a/doc.json", b"0123456789".to_vec())
            .await
            .unwrap();
        assert!(destination.object_exists("a/doc.json").await.unwrap());
        assert_eq!(
            destination.remote_size("a/doc.json").await.unwrap(),
            Some(10)
        );
        assert_eq!(
            destination.read_range("a/doc.json", 2, 4).await.unwrap(),
            b"2345"
        );
        assert!(destination
            .read_range("a/doc.json", 10, 4)
            .await
            .unwrap()
            .is_empty());
        assert!(!destination.object_exists("a/absent").await.unwrap());
        destination.delete("a/doc.json").await.unwrap();
        // Six operations, one TCP + login handshake.
        assert_eq!(state.lock().unwrap().connections, 1);
    }

    #[tokio::test]
    async fn a_slow_data_connection_still_yields_the_full_range() {
        let (state, destination) = ftp_fixture();
        let data: Vec<u8> = (0..500_u32).map(|n| (n % 251) as u8).collect();
        state
            .lock()
            .unwrap()
            .files
            .insert("/archive/slow.bin".into(), data.clone());
        // The server sends 7 bytes at a time; one socket read never returns the whole range.
        state.lock().unwrap().trickle = Some(7);
        assert_eq!(
            destination.read_range("slow.bin", 0, 300).await.unwrap(),
            data[..300]
        );
        assert_eq!(
            destination.read_range("slow.bin", 300, 1000).await.unwrap(),
            data[300..]
        );
    }

    #[tokio::test]
    async fn stopping_a_read_part_way_aborts_the_transfer_cleanly() {
        let (state, destination) = ftp_fixture();
        // 64 MiB, far more than the socket buffers can hold, so the server is mid-transfer.
        state.lock().unwrap().huge = Some(("/archive/big.bin".into(), 64 * 1024 * 1024));
        for round in 0..3_u64 {
            let offset = round * 65_536;
            let chunk = destination
                .read_range("big.bin", offset, 65_536)
                .await
                .unwrap();
            assert_eq!(chunk.len(), 65_536);
            assert!(chunk
                .iter()
                .enumerate()
                .all(|(n, byte)| *byte == huge_byte(offset + n as u64)));
        }
        // The control connection is still in sync afterwards.
        assert_eq!(
            destination.remote_size("big.bin").await.unwrap(),
            Some(64 * 1024 * 1024)
        );
    }

    #[tokio::test]
    async fn uploads_resume_from_the_size_the_server_reports() {
        let (state, destination) = ftp_fixture();
        let data: Vec<u8> = (0..20_u8).collect();
        let key = "2026/12/05/a.mp4";

        let mut first = destination.begin_upload(key, 20, Some(0)).await.unwrap();
        assert_eq!(first.next_offset, 0);
        destination
            .put_part(&mut first, bytes::Bytes::copy_from_slice(&data[..8]))
            .await
            .unwrap();

        // New session after an interruption: continues at the server's length, not at zero.
        let mut resumed = destination.begin_upload(key, 20, Some(8)).await.unwrap();
        assert_eq!(resumed.next_offset, 8);
        destination
            .put_part(&mut resumed, bytes::Bytes::copy_from_slice(&data[8..]))
            .await
            .unwrap();
        destination.complete_upload(resumed).await.unwrap();
        assert_eq!(
            state.lock().unwrap().files["/archive/2026/12/05/a.mp4"],
            data
        );

        // Restarting from zero replaces what is there instead of appending to it.
        let mut again = destination.begin_upload(key, 20, Some(0)).await.unwrap();
        assert_eq!(again.next_offset, 0);
        destination
            .put_part(&mut again, bytes::Bytes::copy_from_slice(&data[..5]))
            .await
            .unwrap();
        assert_eq!(
            state.lock().unwrap().files["/archive/2026/12/05/a.mp4"],
            &data[..5]
        );

        // A leftover longer than the file cannot be its prefix: start over.
        state
            .lock()
            .unwrap()
            .files
            .insert("/archive/b.mp4".into(), vec![9; 50]);
        assert_eq!(
            destination
                .begin_upload("b.mp4", 20, Some(30))
                .await
                .unwrap()
                .next_offset,
            0
        );
    }

    #[tokio::test]
    async fn a_chunk_that_does_not_line_up_with_the_remote_file_is_refused() {
        let (state, destination) = ftp_fixture();
        state
            .lock()
            .unwrap()
            .files
            .insert("/archive/a.bin".into(), vec![1; 6]);
        let mut session = UploadSession {
            key: "a.bin".into(),
            next_offset: 10,
            parts: Vec::new(),
            state: serde_json::json!({ "path": "/archive/a.bin" }),
        };
        let error = destination
            .put_part(&mut session, bytes::Bytes::from_static(b"xx"))
            .await
            .unwrap_err();
        assert!(
            matches!(error, DestinationFailure::Transient(_)),
            "{error:?}"
        );
        assert_eq!(
            state.lock().unwrap().files["/archive/a.bin"],
            vec![1; 6],
            "nothing appended"
        );
    }

    #[tokio::test]
    async fn delete_reports_real_failures_but_not_a_missing_file() {
        let (state, destination) = ftp_fixture();
        destination.delete("never-existed.bin").await.unwrap();
        state
            .lock()
            .unwrap()
            .files
            .insert("/archive/locked.bin".into(), vec![1]);
        state.lock().unwrap().deny_delete = true;
        let error = destination.delete("locked.bin").await.unwrap_err();
        assert!(
            matches!(error, DestinationFailure::Permanent(_)),
            "{error:?}"
        );
        assert!(state
            .lock()
            .unwrap()
            .files
            .contains_key("/archive/locked.bin"));
    }

    #[tokio::test]
    async fn server_errors_are_not_mistaken_for_a_missing_file() {
        let (state, destination) = ftp_fixture();
        state.lock().unwrap().size_reply = Some("421 service not available");
        let error = destination.object_exists("a.bin").await.unwrap_err();
        assert!(
            matches!(error, DestinationFailure::Transient(_)),
            "{error:?}"
        );
        assert!(destination.remote_size("a.bin").await.is_err());
    }

    /// A server that accepts connections and then says nothing, as a hung network would.
    fn silent_server() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for stream in listener.incoming().flatten() {
                held.push(stream);
            }
        });
        port
    }

    #[tokio::test]
    async fn a_silent_server_times_out_instead_of_hanging() {
        for protocol in [TransferProtocol::Ftp, TransferProtocol::Sftp] {
            let destination = FileTransferDestination::with_timeouts(
                FileTransferConfig {
                    protocol,
                    host: "127.0.0.1".into(),
                    port: Some(silent_server()),
                    username: "u".into(),
                    password: Some("p".into()),
                    private_key: None,
                    passphrase: None,
                    root: "/archive".into(),
                    require_host_verification: false,
                    known_hosts: None,
                    allow_insecure_ftp: true,
                },
                Duration::from_millis(300),
                Duration::from_millis(300),
            );
            let started = std::time::Instant::now();
            let result =
                tokio::time::timeout(Duration::from_secs(20), destination.object_exists("a.bin"))
                    .await
                    .expect("the operation must give up on its own");
            assert!(
                matches!(result, Err(DestinationFailure::Transient(_))),
                "{protocol:?}: {result:?}"
            );
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "{protocol:?} took {:?}",
                started.elapsed()
            );
        }
    }

    #[test]
    fn config_debug_output_never_contains_secrets() {
        let config = FileTransferConfig {
            protocol: TransferProtocol::Sftp,
            host: "files.example.com".into(),
            port: None,
            username: "uploader".into(),
            password: Some("hunter2-password".into()),
            private_key: None,
            passphrase: Some("key-passphrase".into()),
            root: String::new(),
            require_host_verification: true,
            known_hosts: None,
            allow_insecure_ftp: false,
        };
        let shown = format!("{config:?}");
        assert!(shown.contains("uploader"));
        assert!(!shown.contains("hunter2-password") && !shown.contains("key-passphrase"));
    }

    #[tokio::test]
    async fn plain_ftp_requires_explicit_opt_in() {
        let config = FileTransferConfig {
            protocol: TransferProtocol::Ftp,
            host: "127.0.0.1".into(),
            port: Some(1),
            username: "u".into(),
            password: Some("p".into()),
            private_key: None,
            passphrase: None,
            root: String::new(),
            require_host_verification: true,
            known_hosts: None,
            allow_insecure_ftp: false,
        };
        let destination = FileTransferDestination::new(config);
        let error = destination.ensure_root().await.unwrap_err();
        assert!(
            matches!(&error, DestinationFailure::Permanent(message) if message.contains("allow_insecure_ftp")),
            "unexpected error: {error:?}"
        );
    }
}
