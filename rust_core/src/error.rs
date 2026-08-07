use thiserror::Error;

/// Storage engine error types
#[derive(Error, Debug)]
pub enum StorageError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serialization(#[from] bincode::Error),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Configuration error: {0}")]
    Config(#[from] config::ConfigError),

    #[error("Compression error: {0}")]
    Compression(String),

    #[error("Encryption error: {0}")]
    Encryption(String),

    #[error("Storage tier error: {0}")]
    Tier(String),

    #[error("Backup error: {0}")]
    Backup(String),

    #[error("File not found: {0}")]
    FileNotFound(String),

    #[error("File already exists: {0}")]
    FileExists(String),

    #[error("Insufficient storage space: required {required}, available {available}")]
    InsufficientSpace { required: u64, available: u64 },

    #[error("Invalid file format: {0}")]
    InvalidFormat(String),

    #[error("Checksum mismatch: expected {expected}, got {actual}")]
    ChecksumMismatch { expected: String, actual: String },

    #[error("Permission denied: {0}")]
    PermissionDenied(String),

    #[error("Storage quota exceeded: {0}")]
    QuotaExceeded(String),

    #[error("Network error: {0}")]
    Network(#[from] reqwest::Error),

    #[error("Timeout error: operation timed out after {seconds} seconds")]
    Timeout { seconds: u64 },

    #[error("Concurrent access error: {0}")]
    ConcurrentAccess(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

impl StorageError {
    /// Check if the error is recoverable
    pub fn is_recoverable(&self) -> bool {
        match self {
            StorageError::Io(_) => true,
            StorageError::Network(_) => true,
            StorageError::Timeout { .. } => true,
            StorageError::InsufficientSpace { .. } => false,
            StorageError::PermissionDenied(_) => false,
            StorageError::FileNotFound(_) => false,
            StorageError::InvalidFormat(_) => false,
            StorageError::ChecksumMismatch { .. } => false,
            _ => true,
        }
    }

    /// Get error category for metrics and logging
    pub fn category(&self) -> &'static str {
        match self {
            StorageError::Io(_) => "io",
            StorageError::Serialization(_) => "serialization",
            StorageError::Json(_) => "json",
            StorageError::Config(_) => "config",
            StorageError::Compression(_) => "compression",
            StorageError::Encryption(_) => "encryption",
            StorageError::Tier(_) => "tier",
            StorageError::Backup(_) => "backup",
            StorageError::FileNotFound(_) => "file_not_found",
            StorageError::FileExists(_) => "file_exists",
            StorageError::InsufficientSpace { .. } => "insufficient_space",
            StorageError::InvalidFormat(_) => "invalid_format",
            StorageError::ChecksumMismatch { .. } => "checksum_mismatch",
            StorageError::PermissionDenied(_) => "permission_denied",
            StorageError::QuotaExceeded(_) => "quota_exceeded",
            StorageError::Network(_) => "network",
            StorageError::Timeout { .. } => "timeout",
            StorageError::ConcurrentAccess(_) => "concurrent_access",
            StorageError::Internal(_) => "internal",
        }
    }

    /// Convert to HTTP status code for API responses
    pub fn to_http_status(&self) -> u16 {
        match self {
            StorageError::FileNotFound(_) => 404,
            StorageError::FileExists(_) => 409,
            StorageError::PermissionDenied(_) => 403,
            StorageError::InsufficientSpace { .. } => 507,
            StorageError::QuotaExceeded(_) => 429,
            StorageError::InvalidFormat(_) => 400,
            StorageError::ChecksumMismatch { .. } => 400,
            StorageError::Config(_) => 400,
            StorageError::Timeout { .. } => 408,
            StorageError::Network(_) => 502,
            _ => 500,
        }
    }
}

/// Result type alias for storage operations
pub type StorageResult<T> = Result<T, StorageError>;

/// Macro to create internal errors with context
#[macro_export]
macro_rules! internal_error {
    ($msg:expr) => {
        StorageError::Internal(format!("{}:{}: {}", file!(), line!(), $msg))
    };
    ($fmt:expr, $($arg:tt)*) => {
        StorageError::Internal(format!("{}:{}: {}", file!(), line!(), format!($fmt, $($arg)*)))
    };
}

/// Macro to create tier errors with context
#[macro_export]
macro_rules! tier_error {
    ($msg:expr) => {
        StorageError::Tier(format!("{}:{}: {}", file!(), line!(), $msg))
    };
    ($fmt:expr, $($arg:tt)*) => {
        StorageError::Tier(format!("{}:{}: {}", file!(), line!(), format!($fmt, $($arg)*)))
    };
}

/// Macro to create backup errors with context
#[macro_export]
macro_rules! backup_error {
    ($msg:expr) => {
        StorageError::Backup(format!("{}:{}: {}", file!(), line!(), $msg))
    };
    ($fmt:expr, $($arg:tt)*) => {
        StorageError::Backup(format!("{}:{}: {}", file!(), line!(), format!($fmt, $($arg)*)))
    };
}
