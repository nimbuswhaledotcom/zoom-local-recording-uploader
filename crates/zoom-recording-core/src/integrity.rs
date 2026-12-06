use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

use crate::Result;

/// Hash a reader in fixed-size chunks without loading the recording into memory.
pub async fn hash_reader<R: tokio::io::AsyncRead + Unpin>(mut reader: R) -> Result<(u64, String)> {
    let mut hasher = Sha256::new();
    let mut count = 0_u64;
    let mut buffer = vec![0_u8; 256 * 1024];
    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        count += read as u64;
    }
    Ok((count, hex::encode(hasher.finalize())))
}

pub async fn hash_file(path: &std::path::Path) -> Result<(u64, String)> {
    let file = tokio::fs::File::open(path).await?;
    hash_reader(file).await
}

/// Constant-time-enough equality for lowercase hexadecimal SHA-256 values.
pub fn hashes_match(expected: &str, actual: &str) -> bool {
    expected.eq_ignore_ascii_case(actual)
}
