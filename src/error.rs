use std::path::PathBuf;

/// Errors returned by strata.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// An operating-system level I/O failure.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// On-disk data failed validation (bad checksum, bad magic, truncated structure, ...).
    #[error("corruption: {0}")]
    Corruption(String),

    /// The caller passed something the engine cannot accept.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Another process (or another `Db` in this process) holds the directory lock.
    #[error("database directory is locked by another instance: {0}")]
    Locked(PathBuf),

    /// A background flush or compaction failed. The database refuses further writes until it
    /// is reopened, because the in-memory state may no longer match what is on disk.
    #[error("background error, reopen the database to recover: {0}")]
    Background(String),
}

impl Error {
    pub(crate) fn corruption(msg: impl Into<String>) -> Self {
        Error::Corruption(msg.into())
    }

    /// `true` for [`Error::Corruption`].
    pub fn is_corruption(&self) -> bool {
        matches!(self, Error::Corruption(_))
    }
}

/// Result alias used throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;
