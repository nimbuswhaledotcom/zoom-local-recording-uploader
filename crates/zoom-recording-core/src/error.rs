use thiserror::Error;

pub type Result<T, E = CoreError> = std::result::Result<T, E>;

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("ledger error: {0}")]
    Ledger(String),
    #[error("pattern error: {0}")]
    Pattern(#[from] regex::Error),
    #[error("database error: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("destination error: {0}")]
    Destination(String),
    #[error("{0}")]
    Busy(String),
    #[error("queue is closed")]
    QueueClosed,
    #[error("integrity check failed for {path}: expected {expected}, actual {actual}")]
    HashMismatch {
        path: String,
        expected: String,
        actual: String,
    },
}
