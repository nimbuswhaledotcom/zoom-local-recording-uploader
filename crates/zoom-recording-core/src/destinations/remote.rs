//! FTP, FTPS, and SFTP destinations.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::io::{Cursor, Read, Seek, Write};
use std::path::PathBuf;

use super::{
    DestinationFailure, DestinationProvider, DestinationResult, PutResult, TestConnectionReport,
    UploadSession,
};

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

#[derive(Debug, Clone, Serialize, Deserialize)]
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

fn remote_path(root: &str, key: &str) -> DestinationResult<String> {
    if key
        .split('/')
        .any(|segment| segment == "." || segment == "..")
    {
        return Err(DestinationFailure::permanent(format!(
            "invalid remote path segment in {key}"
        )));
    }
    let root = root.trim_end_matches('/');
    let key = key.trim_start_matches('/');
    Ok(if root.is_empty() {
        format!("/{key}")
    } else {
        format!("{root}/{key}")
    })
}

fn parent(path: &str) -> Option<String> {
    path.rsplit_once('/').map(|(parent, _)| parent.to_owned())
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

/// FTP/FTPS/SFTP engine. Each operation opens a short-lived connection; this keeps
/// reconnects simple and avoids shared mutable session state across worker tasks.
#[derive(Debug, Clone)]
pub struct FileTransferDestination {
    config: FileTransferConfig,
}

enum FtpConnection {
    Plain(suppaftp::FtpStream),
    Tls(suppaftp::NativeTlsFtpStream),
}

impl FtpConnection {
    fn login(&mut self, user: &str, password: &str) -> suppaftp::FtpResult<()> {
        match self {
            Self::Plain(connection) => connection.login(user, password),
            Self::Tls(connection) => connection.login(user, password),
        }
    }

    fn transfer_type(&mut self, kind: suppaftp::types::FileType) -> suppaftp::FtpResult<()> {
        match self {
            Self::Plain(connection) => connection.transfer_type(kind),
            Self::Tls(connection) => connection.transfer_type(kind),
        }
    }

    fn quit(&mut self) -> suppaftp::FtpResult<()> {
        match self {
            Self::Plain(connection) => connection.quit(),
            Self::Tls(connection) => connection.quit(),
        }
    }

    fn mkdir(&mut self, path: &str) -> suppaftp::FtpResult<()> {
        match self {
            Self::Plain(connection) => connection.mkdir(path),
            Self::Tls(connection) => connection.mkdir(path),
        }
    }

    fn size(&mut self, path: &str) -> suppaftp::FtpResult<usize> {
        match self {
            Self::Plain(connection) => connection.size(path),
            Self::Tls(connection) => connection.size(path),
        }
    }

    fn resume_transfer(&mut self, offset: usize) -> suppaftp::FtpResult<()> {
        match self {
            Self::Plain(connection) => connection.resume_transfer(offset),
            Self::Tls(connection) => connection.resume_transfer(offset),
        }
    }

    fn retr<R, D>(&mut self, path: &str, read: R) -> suppaftp::FtpResult<D>
    where
        R: FnMut(&mut dyn std::io::Read) -> suppaftp::FtpResult<D>,
    {
        match self {
            Self::Plain(connection) => connection.retr(path, read),
            Self::Tls(connection) => connection.retr(path, read),
        }
    }

    fn put_file(&mut self, path: &str, reader: &mut Cursor<Vec<u8>>) -> suppaftp::FtpResult<u64> {
        match self {
            Self::Plain(connection) => connection.put_file(path, reader),
            Self::Tls(connection) => connection.put_file(path, reader),
        }
    }

    fn append_file(
        &mut self,
        path: &str,
        reader: &mut Cursor<Vec<u8>>,
    ) -> suppaftp::FtpResult<u64> {
        match self {
            Self::Plain(connection) => connection.append_file(path, reader),
            Self::Tls(connection) => connection.append_file(path, reader),
        }
    }

    fn rm(&mut self, path: &str) -> suppaftp::FtpResult<()> {
        match self {
            Self::Plain(connection) => connection.rm(path),
            Self::Tls(connection) => connection.rm(path),
        }
    }
}

impl FileTransferDestination {
    pub fn new(config: FileTransferConfig) -> Self {
        Self { config }
    }

    fn address(&self) -> (String, u16) {
        (
            self.config.host.clone(),
            self.config
                .port
                .unwrap_or(self.config.protocol.default_port()),
        )
    }

    async fn with_ftp<T, F>(&self, operation: F) -> DestinationResult<T>
    where
        F: FnOnce(&mut FtpConnection) -> DestinationResult<T> + Send + 'static,
        T: Send + 'static,
    {
        let config = self.config.clone();
        let (host, port) = self.address();
        tokio::task::spawn_blocking(move || {
            let mut ftp = match config.protocol {
                TransferProtocol::Ftps => {
                    let plain = suppaftp::NativeTlsFtpStream::connect((host.as_str(), port))
                        .map_err(transient)?;
                    let connector = native_tls::TlsConnector::new().map_err(transient)?;
                    FtpConnection::Tls(
                        plain
                            .into_secure(suppaftp::NativeTlsConnector::from(connector), &host)
                            .map_err(transient)?,
                    )
                }
                _ => FtpConnection::Plain(
                    suppaftp::FtpStream::connect((host.as_str(), port)).map_err(transient)?,
                ),
            };
            let password = config.password.clone().unwrap_or_default();
            ftp.login(&config.username, &password).map_err(transient)?;
            ftp.transfer_type(suppaftp::types::FileType::Binary)
                .map_err(transient)?;
            let result = operation(&mut ftp);
            let _ = ftp.quit();
            result
        })
        .await
        .map_err(transient)?
    }

    async fn with_sftp<T, F>(&self, operation: F) -> DestinationResult<T>
    where
        F: FnOnce(&mut ssh2::Sftp) -> DestinationResult<T> + Send + 'static,
        T: Send + 'static,
    {
        let config = self.config.clone();
        let (host, port) = self.address();
        tokio::task::spawn_blocking(move || {
            let tcp = std::net::TcpStream::connect((host.as_str(), port)).map_err(transient)?;
            let mut session = ssh2::Session::new().map_err(permanent)?;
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
                    .map_err(|error| {
                        permanent(format!("could not read SSH known_hosts: {error}"))
                    })?;
                match known.check_port(&host, port, key) {
                    ssh2::CheckResult::Match => {}
                    ssh2::CheckResult::NotFound => {
                        return Err(DestinationFailure::permanent(format!(
                            "SSH host {host}:{port} is not in known_hosts"
                        )));
                    }
                    ssh2::CheckResult::Mismatch => {
                        return Err(DestinationFailure::permanent(format!(
                            "SSH host key mismatch for {host}:{port}"
                        )));
                    }
                    ssh2::CheckResult::Failure => {
                        return Err(DestinationFailure::permanent(
                            "could not verify SSH host key".to_owned(),
                        ));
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
                    .map_err(transient)?;
            } else {
                let password = config.password.clone().unwrap_or_default();
                session
                    .userauth_password(&config.username, &password)
                    .map_err(transient)?;
            }
            let mut sftp = session.sftp().map_err(transient)?;
            let result = operation(&mut sftp);
            drop(sftp);
            let _ = session.disconnect(None, "finished", None);
            result
        })
        .await
        .map_err(transient)?
    }

    fn mkdirs_sftp(sftp: &mut ssh2::Sftp, path: &str) -> DestinationResult<()> {
        let mut current = String::new();
        for component in path.split('/').filter(|part| !part.is_empty()) {
            current.push('/');
            current.push_str(component);
            let pathbuf = PathBuf::from(&current);
            if sftp.stat(&pathbuf).is_err() {
                sftp.mkdir(&pathbuf, 0o755).map_err(transient)?;
            }
        }
        Ok(())
    }

    fn mkdirs_ftp(ftp: &mut FtpConnection, path: &str) -> DestinationResult<()> {
        let mut current = String::new();
        for component in path.split('/').filter(|part| !part.is_empty()) {
            current.push('/');
            current.push_str(component);
            if ftp.mkdir(&current).is_err() {
                // Existing directories commonly return an error; the later operation validates.
            }
        }
        Ok(())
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
        let root = self.config.root.clone();
        match self.config.protocol {
            TransferProtocol::Sftp => {
                self.with_sftp(move |sftp| Self::mkdirs_sftp(sftp, &root))
                    .await
            }
            _ => self.with_ftp(move |ftp| Self::mkdirs_ftp(ftp, &root)).await,
        }
    }

    async fn object_exists(&self, key: &str) -> DestinationResult<bool> {
        let path = remote_path(&self.config.root, key)?;
        match self.config.protocol {
            TransferProtocol::Sftp => {
                self.with_sftp(move |sftp| Ok(sftp.stat(PathBuf::from(path).as_path()).is_ok()))
                    .await
            }
            _ => self.with_ftp(move |ftp| Ok(ftp.size(&path).is_ok())).await,
        }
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
        match self.config.protocol {
            TransferProtocol::Sftp => {
                self.with_sftp(move |sftp| {
                    let mut file = sftp.open(PathBuf::from(&path)).map_err(transient)?;
                    file.seek(std::io::SeekFrom::Start(offset))
                        .map_err(transient)?;
                    let mut buffer = vec![0_u8; length];
                    let read = file.read(&mut buffer).map_err(transient)?;
                    buffer.truncate(read);
                    Ok(buffer)
                })
                .await
            }
            _ => {
                self.with_ftp(move |ftp| {
                    ftp.resume_transfer(offset.min(usize::MAX as u64) as usize)
                        .map_err(transient)?;
                    ftp.retr(&path, |stream| {
                        let mut buffer = vec![0_u8; length];
                        let mut read = 0;
                        while read < length {
                            let count = stream
                                .read(&mut buffer[read..])
                                .map_err(suppaftp::FtpError::ConnectionError)?;
                            if count == 0 {
                                break;
                            }
                            read += count;
                        }
                        buffer.truncate(read);
                        Ok(buffer)
                    })
                    .map_err(transient)
                })
                .await
            }
        }
    }

    async fn write_small_unchecked(
        &self,
        key: &str,
        bytes: Vec<u8>,
    ) -> DestinationResult<PutResult> {
        let path = remote_path(&self.config.root, key)?;
        match self.config.protocol {
            TransferProtocol::Sftp => {
                self.with_sftp(move |sftp| {
                    if let Some(parent) = parent(&path) {
                        Self::mkdirs_sftp(sftp, &parent)?;
                    }
                    let mut file = sftp
                        .open_mode(
                            PathBuf::from(&path),
                            ssh2::OpenFlags::WRITE
                                | ssh2::OpenFlags::CREATE
                                | ssh2::OpenFlags::TRUNCATE,
                            0o644,
                            ssh2::OpenType::File,
                        )
                        .map_err(transient)?;
                    file.write_all(&bytes).map_err(transient)?;
                    Ok(PutResult::default())
                })
                .await
            }
            _ => {
                self.with_ftp(move |ftp| {
                    if let Some(parent) = parent(&path) {
                        Self::mkdirs_ftp(ftp, &parent)?;
                    }
                    let mut cursor = Cursor::new(bytes);
                    ftp.put_file(&path, &mut cursor).map_err(transient)?;
                    Ok(PutResult::default())
                })
                .await
            }
        }
    }

    async fn begin_upload(
        &self,
        key: &str,
        _size: u64,
        resume_from: Option<u64>,
    ) -> DestinationResult<UploadSession> {
        let path = remote_path(&self.config.root, key)?;
        if resume_from.unwrap_or_default() == 0 {
            let _ = self.delete(key).await;
        }
        Ok(UploadSession {
            key: key.to_owned(),
            next_offset: resume_from.unwrap_or_default(),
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
            .ok_or_else(|| DestinationFailure::permanent("transfer session has no path"))?
            .to_owned();
        let offset = session.next_offset;
        match self.config.protocol {
            TransferProtocol::Sftp => {
                let written = self
                    .with_sftp(move |sftp| {
                        if let Some(parent) = parent(&path) {
                            Self::mkdirs_sftp(sftp, &parent)?;
                        }
                        let mut flags = ssh2::OpenFlags::WRITE | ssh2::OpenFlags::CREATE;
                        if offset == 0 {
                            flags |= ssh2::OpenFlags::TRUNCATE;
                        }
                        let mut file = sftp
                            .open_mode(PathBuf::from(&path), flags, 0o644, ssh2::OpenType::File)
                            .map_err(transient)?;
                        file.seek(std::io::SeekFrom::Start(offset))
                            .map_err(transient)?;
                        file.write_all(&chunk).map_err(transient)?;
                        Ok(chunk.len() as u64)
                    })
                    .await?;
                let part = super::UploadedPart {
                    number: session.parts.len() + 1,
                    size: written,
                    identifier: None,
                };
                session.next_offset += written;
                session.parts.push(part.clone());
                Ok(part)
            }
            _ => {
                let written = self
                    .with_ftp(move |ftp| {
                        if let Some(parent) = parent(&path) {
                            Self::mkdirs_ftp(ftp, &parent)?;
                        }
                        let mut cursor = Cursor::new(chunk.to_vec());
                        if offset == 0 {
                            ftp.put_file(&path, &mut cursor).map_err(transient)
                        } else {
                            ftp.resume_transfer(offset.min(usize::MAX as u64) as usize)
                                .map_err(transient)?;
                            ftp.append_file(&path, &mut cursor).map_err(transient)
                        }
                    })
                    .await?;
                let part = super::UploadedPart {
                    number: session.parts.len() + 1,
                    size: written,
                    identifier: None,
                };
                session.next_offset += written;
                session.parts.push(part.clone());
                Ok(part)
            }
        }
    }

    async fn complete_upload(&self, _session: UploadSession) -> DestinationResult<PutResult> {
        Ok(PutResult::default())
    }

    async fn delete(&self, key: &str) -> DestinationResult<()> {
        let path = remote_path(&self.config.root, key)?;
        match self.config.protocol {
            TransferProtocol::Sftp => {
                self.with_sftp(
                    move |sftp| match sftp.unlink(PathBuf::from(&path).as_path()) {
                        Ok(()) | Err(_) => Ok(()),
                    },
                )
                .await
            }
            _ => {
                self.with_ftp(move |ftp| {
                    let _ = ftp.rm(&path);
                    Ok(())
                })
                .await
            }
        }
    }
}
