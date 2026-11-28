use thiserror::Error;

/// Typed errors produced by the Mini KV Store storage engine.
#[derive(Debug, Error)]
pub enum KvError {
    #[error("key not found")]
    KeyNotFound,

    #[error("key has expired")]
    KeyExpired,

    #[error("invalid request: {0}")]
    InvalidRequest(String),

    #[error("invalid value: {0}")]
    InvalidValue(String),

    #[error("invalid configuration: {0}")]
    InvalidConfig(String),

    #[error("database is already initialized at '{0}'")]
    DatabaseAlreadyExists(String),

    #[error("database is not initialized at '{0}' (run `minikv init` first)")]
    DatabaseNotInitialized(String),

    #[error("database at '{0}' is currently locked by another process")]
    DatabaseLocked(String),

    #[error("WAL corruption detected at offset {offset}: {reason}")]
    Corruption { offset: u64, reason: String },

    #[error("incomplete or invalid WAL trailing record at offset {valid_offset} ({tail_bytes} trailing bytes); re-open with salvage/repair policy to preserve backup and recover")]
    TornTail { valid_offset: u64, tail_bytes: u64 },

    #[error("snapshot invalid: {0}")]
    SnapshotInvalid(String),

    #[error("storage I/O error: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, KvError>;
