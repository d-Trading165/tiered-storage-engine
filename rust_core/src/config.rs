use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;

/// Main storage configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    /// Base path for storage
    pub base_path: PathBuf,
    
    /// Maximum file size in bytes (default: 10GB)
    pub max_file_size: u64,
    
    /// Storage tiers configuration
    pub tiers: TierConfig,
    
    /// Backup configuration
    pub backup: BackupConfig,
    
    /// Compression settings
    pub compression: CompressionConfig,
    
    /// Encryption settings
    pub encryption: EncryptionConfig,
    
    /// Performance settings
    pub performance: PerformanceConfig,
    
    /// Cloud storage settings
    pub cloud: CloudConfig,
    
    /// Database settings
    pub database: DatabaseConfig,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            base_path: PathBuf::from("./storage"),
            max_file_size: 10 * 1024 * 1024 * 1024, // 10GB
            tiers: TierConfig::default(),
            backup: BackupConfig::default(),
            compression: CompressionConfig::default(),
            encryption: EncryptionConfig::default(),
            performance: PerformanceConfig::default(),
            cloud: CloudConfig::default(),
            database: DatabaseConfig::default(),
        }
    }
}

/// Storage tier configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TierConfig {
    /// Hot storage (SSD) configuration
    pub hot: TierSettings,
    
    /// Warm storage (HDD) configuration
    pub warm: TierSettings,
    
    /// Cold storage (external/cloud) configuration
    pub cold: TierSettings,
    
    /// Auto-tiering rules
    pub auto_tiering: AutoTieringConfig,
}

impl Default for TierConfig {
    fn default() -> Self {
        Self {
            hot: TierSettings {
                path: PathBuf::from("./storage/hot"),
                max_size_bytes: 100 * 1024 * 1024 * 1024, // 100GB
                access_time_threshold_days: 7,
                enabled: true,
            },
            warm: TierSettings {
                path: PathBuf::from("./storage/warm"),
                max_size_bytes: 1024 * 1024 * 1024 * 1024, // 1TB
                access_time_threshold_days: 30,
                enabled: true,
            },
            cold: TierSettings {
                path: PathBuf::from("./storage/cold"),
                max_size_bytes: 10 * 1024 * 1024 * 1024 * 1024, // 10TB
                access_time_threshold_days: 365,
                enabled: true,
            },
            auto_tiering: AutoTieringConfig::default(),
        }
    }
}

/// Individual tier settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TierSettings {
    /// Storage path for this tier
    pub path: PathBuf,
    
    /// Maximum size in bytes
    pub max_size_bytes: u64,
    
    /// Files not accessed for this many days move to next tier
    pub access_time_threshold_days: u32,
    
    /// Whether this tier is enabled
    pub enabled: bool,
}

/// Auto-tiering configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutoTieringConfig {
    /// Enable automatic tiering
    pub enabled: bool,
    
    /// Check interval in hours
    pub check_interval_hours: u32,
    
    /// Minimum free space percentage before moving files
    pub min_free_space_percent: f32,
    
    /// File size threshold for immediate cold storage (bytes)
    pub large_file_threshold: u64,
}

impl Default for AutoTieringConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            check_interval_hours: 24,
            min_free_space_percent: 10.0,
            // 100 MiB, the same cut-off the Python engine applies, so both
            // backends place a given object in the same tier.
            large_file_threshold: 100 * 1024 * 1024,
        }
    }
}

/// Backup configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackupConfig {
    /// Enable backups
    pub enabled: bool,
    
    /// Backup destinations
    pub destinations: Vec<BackupDestination>,
    
    /// Backup schedule (cron expression)
    pub schedule: String,
    
    /// Retention policy
    pub retention: RetentionPolicy,
    
    /// Compression for backups
    pub compression: bool,
    
    /// Encryption for backups
    pub encryption: bool,
    
    /// Parallel backup jobs
    pub parallel_jobs: usize,
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            destinations: vec![BackupDestination::Local {
                path: PathBuf::from("./backups"),
            }],
            schedule: "0 2 * * *".to_string(), // Daily at 2 AM
            retention: RetentionPolicy::default(),
            compression: true,
            encryption: true,
            parallel_jobs: num_cpus::get(),
        }
    }
}

/// Backup destination types
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum BackupDestination {
    Local { path: PathBuf },
    S3 { bucket: String, region: String, access_key: String, secret_key: String },
    Azure { account: String, container: String, key: String },
    GoogleCloud { bucket: String, credentials_path: PathBuf },
    NetworkShare { host: String, share: String, username: String, password: String },
}

impl BackupDestination {
    /// Name a destination is registered and looked up under
    pub fn name(&self) -> String {
        match self {
            BackupDestination::Local { path } => format!("local:{}", path.display()),
            BackupDestination::S3 { bucket, .. } => format!("s3:{}", bucket),
            BackupDestination::Azure { account, container, .. } => format!("azure:{}/{}", account, container),
            BackupDestination::GoogleCloud { bucket, .. } => format!("gcs:{}", bucket),
            BackupDestination::NetworkShare { host, share, .. } => format!("share:{}/{}", host, share),
        }
    }
}

/// Backup retention policy
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetentionPolicy {
    /// Keep daily backups for this many days
    pub daily_retention_days: u32,
    
    /// Keep weekly backups for this many weeks
    pub weekly_retention_weeks: u32,
    
    /// Keep monthly backups for this many months
    pub monthly_retention_months: u32,
    
    /// Keep yearly backups for this many years
    pub yearly_retention_years: u32,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            daily_retention_days: 7,
            weekly_retention_weeks: 4,
            monthly_retention_months: 12,
            yearly_retention_years: 5,
        }
    }
}

/// Compression configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompressionConfig {
    /// Enable compression
    pub enabled: bool,
    
    /// Compression algorithm
    pub algorithm: CompressionAlgorithm,
    
    /// Compression level (0-21 for zstd)
    pub level: i32,
    
    /// Minimum file size to compress (bytes)
    pub min_file_size: u64,
    
    /// File types to exclude from compression
    pub exclude_extensions: Vec<String>,

    /// Pick an algorithm per payload instead of always using `algorithm`
    pub auto_select_algorithm: bool,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            algorithm: CompressionAlgorithm::Zstd,
            level: 3,
            min_file_size: 1024, // 1KB
            exclude_extensions: vec![
                "zip".to_string(),
                "gz".to_string(),
                "bz2".to_string(),
                "xz".to_string(),
                "7z".to_string(),
                "rar".to_string(),
                "mp4".to_string(),
                "mkv".to_string(),
                "mp3".to_string(),
                "jpg".to_string(),
                "jpeg".to_string(),
                "png".to_string(),
                "webp".to_string(),
            ],
            auto_select_algorithm: true,
        }
    }
}

/// Compression algorithms
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CompressionAlgorithm {
    Zstd,
    Gzip,
    Lz4,
    Brotli,
}

/// Encryption configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EncryptionConfig {
    /// Enable encryption
    pub enabled: bool,
    
    /// Encryption algorithm
    pub algorithm: EncryptionAlgorithm,
    
    /// Key derivation settings
    pub key_derivation: KeyDerivationConfig,
    
    /// File types that must be encrypted
    pub mandatory_extensions: Vec<String>,
    
    /// Minimum file size to encrypt (bytes)
    pub min_file_size: u64,

    /// Generate an RSA keypair for asymmetric encryption
    pub asymmetric_enabled: bool,

    /// RSA key size in bits
    pub rsa_key_size: usize,

    /// Pre-derive and cache commonly used keys
    pub key_caching_enabled: bool,

    /// Schedule periodic key rotation
    pub key_rotation_enabled: bool,

    /// Days between key rotations
    pub key_rotation_interval_days: u32,
}

impl Default for EncryptionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            algorithm: EncryptionAlgorithm::Aes256Gcm,
            key_derivation: KeyDerivationConfig::default(),
            mandatory_extensions: vec![
                "key".to_string(),
                "pem".to_string(),
                "p12".to_string(),
                "pfx".to_string(),
            ],
            min_file_size: 0,
            asymmetric_enabled: false,
            rsa_key_size: 2048,
            key_caching_enabled: true,
            key_rotation_enabled: false,
            key_rotation_interval_days: 90,
        }
    }
}

/// Encryption algorithms
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EncryptionAlgorithm {
    Aes256Gcm,
    ChaCha20Poly1305,
    Aes256Ctr,
}

/// Key derivation configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeyDerivationConfig {
    /// Key derivation function
    pub kdf: KeyDerivationFunction,
    
    /// Number of iterations
    pub iterations: u32,
    
    /// Salt size in bytes
    pub salt_size: usize,
}

impl Default for KeyDerivationConfig {
    fn default() -> Self {
        Self {
            kdf: KeyDerivationFunction::Pbkdf2,
            iterations: 100_000,
            salt_size: 32,
        }
    }
}

/// Key derivation functions
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum KeyDerivationFunction {
    Pbkdf2,
    Scrypt,
    Argon2,
}

/// Performance configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerformanceConfig {
    /// Number of worker threads
    pub worker_threads: usize,
    
    /// Buffer size for I/O operations
    pub buffer_size: usize,
    
    /// Maximum concurrent operations
    pub max_concurrent_ops: usize,
    
    /// Enable memory mapping for large files
    pub memory_mapping: bool,
    
    /// Prefetch settings
    pub prefetch: PrefetchConfig,
}

impl Default for PerformanceConfig {
    fn default() -> Self {
        Self {
            worker_threads: num_cpus::get(),
            buffer_size: 64 * 1024, // 64KB
            max_concurrent_ops: 100,
            memory_mapping: true,
            prefetch: PrefetchConfig::default(),
        }
    }
}

/// Prefetch configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrefetchConfig {
    /// Enable prefetching
    pub enabled: bool,
    
    /// Prefetch window size
    pub window_size: usize,
    
    /// Prefetch threshold (bytes)
    pub threshold: u64,
}

impl Default for PrefetchConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            window_size: 10,
            threshold: 1024 * 1024, // 1MB
        }
    }
}

/// Cloud storage configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloudConfig {
    /// Enable cloud storage
    pub enabled: bool,
    
    /// Cloud providers
    pub providers: HashMap<String, CloudProvider>,
    
    /// Default provider
    pub default_provider: Option<String>,
    
    /// Upload settings
    pub upload: CloudUploadConfig,
}

impl Default for CloudConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            providers: HashMap::new(),
            default_provider: None,
            upload: CloudUploadConfig::default(),
        }
    }
}

/// Cloud provider configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum CloudProvider {
    S3 {
        access_key: String,
        secret_key: String,
        region: String,
        bucket: String,
        endpoint: Option<String>,
    },
    Azure {
        account_name: String,
        account_key: String,
        container: String,
        endpoint: Option<String>,
    },
    GoogleCloud {
        credentials_path: PathBuf,
        bucket: String,
        project_id: String,
    },
}

/// Cloud upload configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloudUploadConfig {
    /// Multipart upload threshold (bytes)
    pub multipart_threshold: u64,
    
    /// Chunk size for multipart uploads
    pub chunk_size: u64,
    
    /// Maximum concurrent uploads
    pub max_concurrent: usize,
    
    /// Retry attempts
    pub max_retries: u32,
    
    /// Timeout in seconds
    pub timeout_seconds: u64,
}

impl Default for CloudUploadConfig {
    fn default() -> Self {
        Self {
            multipart_threshold: 100 * 1024 * 1024, // 100MB
            chunk_size: 10 * 1024 * 1024,          // 10MB
            max_concurrent: 4,
            max_retries: 3,
            timeout_seconds: 300, // 5 minutes
        }
    }
}

/// Database configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseConfig {
    /// Database URL
    pub url: String,
    
    /// Connection pool settings
    pub pool: PoolConfig,
    
    /// Query timeout in seconds
    pub query_timeout_seconds: u64,
    
    /// Enable connection encryption
    pub ssl_mode: SslMode,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            url: "sqlite://./storage/metadata.db".to_string(),
            pool: PoolConfig::default(),
            query_timeout_seconds: 30,
            ssl_mode: SslMode::Prefer,
        }
    }
}

/// Database connection pool configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolConfig {
    /// Maximum number of connections
    pub max_connections: u32,
    
    /// Minimum number of connections
    pub min_connections: u32,
    
    /// Connection timeout in seconds
    pub connect_timeout_seconds: u64,
    
    /// Idle timeout in seconds
    pub idle_timeout_seconds: u64,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_connections: 10,
            min_connections: 1,
            connect_timeout_seconds: 10,
            idle_timeout_seconds: 600, // 10 minutes
        }
    }
}

/// SSL mode for database connections
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SslMode {
    Disable,
    Allow,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl StorageConfig {
    /// Default configuration rooted at `base_path`.
    ///
    /// Every on-disk location the engine uses (the three tier directories, the
    /// metadata sidecars and the local backup destination) is placed under
    /// `base_path`, so an engine built for a temporary directory never writes
    /// outside it. This is the layout the pure-Python engine uses too:
    /// `<base>/hot`, `<base>/warm`, `<base>/cold`, `<base>/metadata`.
    pub fn from_path(base_path: PathBuf) -> Result<Self, String> {
        if base_path.as_os_str().is_empty() {
            return Err("base_path must not be empty".to_string());
        }

        let mut config = Self::default();
        config.tiers.hot.path = base_path.join("hot");
        config.tiers.warm.path = base_path.join("warm");
        config.tiers.cold.path = base_path.join("cold");
        config.backup.destinations = vec![BackupDestination::Local {
            path: base_path.join("backups"),
        }];
        config.base_path = base_path;
        Ok(config)
    }

    /// Directory holding one JSON metadata sidecar per stored object.
    pub fn metadata_path(&self) -> PathBuf {
        self.base_path.join("metadata")
    }

    /// Load configuration from file
    pub fn from_file<P: AsRef<std::path::Path>>(path: P) -> Result<Self, config::ConfigError> {
        let settings = config::Config::builder()
            .add_source(config::File::with_name(path.as_ref().to_str().unwrap()))
            .add_source(config::Environment::with_prefix("STORAGE"))
            .build()?;
        
        settings.try_deserialize()
    }

    /// Save configuration to file
    pub fn to_file<P: AsRef<std::path::Path>>(&self, path: P) -> Result<(), std::io::Error> {
        let toml_string = toml::to_string_pretty(self)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        
        std::fs::write(path, toml_string)
    }

    /// Validate configuration
    pub fn validate(&self) -> Result<(), String> {
        // Validate paths exist or can be created
        for tier in [&self.tiers.hot, &self.tiers.warm, &self.tiers.cold] {
            if !tier.enabled {
                continue;
            }
            
            if let Some(parent) = tier.path.parent() {
                if !parent.exists() {
                    return Err(format!("Parent directory does not exist: {}", parent.display()));
                }
            }
        }

        // Validate backup destinations
        if self.backup.enabled {
            if self.backup.destinations.is_empty() {
                return Err("No backup destinations configured".to_string());
            }
        }

        // Validate compression settings
        if self.compression.enabled {
            if self.compression.level < 0 || self.compression.level > 21 {
                return Err("Invalid compression level (must be 0-21)".to_string());
            }
        }

        // Validate cloud configuration
        if self.cloud.enabled {
            if self.cloud.providers.is_empty() {
                return Err("No cloud providers configured".to_string());
            }
            
            if let Some(default_provider) = &self.cloud.default_provider {
                if !self.cloud.providers.contains_key(default_provider) {
                    return Err(format!("Default cloud provider '{}' not found in providers", default_provider));
                }
            }
        }

        Ok(())
    }
}
