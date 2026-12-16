pub mod error;
pub mod file_ops;
pub mod serialization;
pub mod storage_tier;
pub mod backup;
pub mod config;
pub mod crypto;
pub mod compression;
pub mod monitoring;
pub mod types;

#[cfg(feature = "python-bindings")]
pub mod python_bindings;

pub use error::{StorageError, StorageResult};
pub use file_ops::FileOperations;
pub use serialization::{Serializer, SerializationFormat};
pub use storage_tier::TierManager;
pub use backup::BackupManager;
pub use config::StorageConfig;
pub use types::{StorageTier, FileRecord, FileQuery, FileSortField};

use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{info, instrument};

/// Main storage engine that coordinates all operations
#[derive(Clone)]
pub struct StorageEngine {
    config: Arc<StorageConfig>,
    file_ops: Arc<FileOperations>,
    tier_manager: Arc<RwLock<TierManager>>,
    backup_manager: Arc<BackupManager>,
    crypto_manager: Arc<RwLock<Option<crypto::CryptoManager>>>,
    compression_manager: Arc<RwLock<compression::CompressionManager>>,
}

impl StorageEngine {
    /// Create a new storage engine instance
    #[instrument]
    pub async fn new(config: StorageConfig) -> StorageResult<Self> {
        info!("Initializing storage engine");
        
        let config = Arc::new(config);
        let file_ops = Arc::new(FileOperations::new(config.clone()));
        let tier_manager = Arc::new(RwLock::new(TierManager::new(config.clone(), file_ops.clone()).await?));
        let backup_manager = Arc::new(BackupManager::new(config.clone()).await?);
        
        // Initialize crypto manager if encryption is enabled
        let crypto_manager = if config.encryption.enabled {
            Some(crypto::CryptoManager::new(config.clone(), None).await?)
        } else {
            None
        };
        let crypto_manager = Arc::new(RwLock::new(crypto_manager));
        
        // Initialize compression manager
        let compression_manager = Arc::new(RwLock::new(
            compression::CompressionManager::new(config.clone())
        ));

        Ok(Self {
            config,
            file_ops,
            tier_manager,
            backup_manager,
            crypto_manager,
            compression_manager,
        })
    }

    /// Get the storage configuration
    pub fn config(&self) -> &StorageConfig {
        &self.config
    }

    /// Get file operations handler
    pub fn file_ops(&self) -> &FileOperations {
        &self.file_ops
    }

    /// Get tier manager (async read access)
    pub async fn tier_manager(&self) -> tokio::sync::RwLockReadGuard<'_, TierManager> {
        self.tier_manager.read().await
    }

    /// Get mutable tier manager (async write access)
    pub async fn tier_manager_mut(&self) -> tokio::sync::RwLockWriteGuard<'_, TierManager> {
        self.tier_manager.write().await
    }

    /// Get backup manager
    pub fn backup_manager(&self) -> &BackupManager {
        &self.backup_manager
    }

    /// Get crypto manager (async read access)
    pub async fn crypto_manager(&self) -> tokio::sync::RwLockReadGuard<'_, Option<crypto::CryptoManager>> {
        self.crypto_manager.read().await
    }

    /// Get mutable crypto manager (async write access)
    pub async fn crypto_manager_mut(&self) -> tokio::sync::RwLockWriteGuard<'_, Option<crypto::CryptoManager>> {
        self.crypto_manager.write().await
    }

    /// Get compression manager (async read access)
    pub async fn compression_manager(&self) -> tokio::sync::RwLockReadGuard<'_, compression::CompressionManager> {
        self.compression_manager.read().await
    }

    /// Get mutable compression manager (async write access)
    pub async fn compression_manager_mut(&self) -> tokio::sync::RwLockWriteGuard<'_, compression::CompressionManager> {
        self.compression_manager.write().await
    }

    /// Initialize the storage engine and create necessary directories
    #[instrument(skip(self))]
    pub async fn initialize(&self) -> StorageResult<()> {
        info!("Initializing storage engine");
        
        // Create base directories
        self.file_ops.ensure_directories().await?;
        
        // Initialize tier manager
        let mut tier_manager = self.tier_manager.write().await;
        tier_manager.initialize().await?;
        drop(tier_manager);
        
        // Initialize backup manager
        self.backup_manager.initialize().await?;
        
        // Initialize crypto manager if enabled
        if let Some(ref mut crypto) = *self.crypto_manager.write().await {
            crypto.initialize().await?;
        }
        
        // Initialize compression manager
        let mut compression = self.compression_manager.write().await;
        compression.initialize().await?;
        drop(compression);
        
        info!("Storage engine initialized successfully");
        Ok(())
    }

    /// Shutdown the storage engine gracefully
    #[instrument(skip(self))]
    pub async fn shutdown(&self) -> StorageResult<()> {
        info!("Shutting down storage engine");
        
        // Ensure all pending operations complete
        let tier_manager = self.tier_manager.read().await;
        tier_manager.flush_pending_operations().await?;
        
        info!("Storage engine shutdown complete");
        Ok(())
    }

    /// Get engine statistics
    pub async fn stats(&self) -> StorageResult<serde_json::Value> {
        let tier_manager = self.tier_manager.read().await;
        let tier_stats = tier_manager.get_statistics().await?;
        
        let backup_stats = self.backup_manager.get_backup_statistics().await?;
        
        Ok(serde_json::json!({
            "tiers": tier_stats,
            "backups": backup_stats,
            "config": {
                "base_path": self.config.base_path,
                "max_file_size": self.config.max_file_size,
                "compression_enabled": self.config.compression.enabled,
                "encryption_enabled": self.config.encryption.enabled,
            }
        }))
    }
}
