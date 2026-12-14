use crate::{StorageError, StorageResult, StorageConfig, FileRecord, StorageTier};
use rayon::prelude::*;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{debug, info, instrument, warn};
use uuid::Uuid;
use blake3::Hasher;

/// High-performance file operations engine
pub struct FileOperations {
    config: Arc<StorageConfig>,
}

impl FileOperations {
    /// Create new file operations instance
    pub fn new(config: Arc<StorageConfig>) -> Self {
        Self { config }
    }

    /// Ensure all required directories exist
    #[instrument(skip(self))]
    pub async fn ensure_directories(&self) -> StorageResult<()> {
        let dirs = vec![
            &self.config.base_path,
            &self.config.tiers.hot.path,
            &self.config.tiers.warm.path,
            &self.config.tiers.cold.path,
        ];

        for dir in dirs {
            if !dir.exists() {
                info!("Creating directory: {}", dir.display());
                fs::create_dir_all(dir).await?;
            }
        }

        Ok(())
    }

    /// Store file with automatic optimization and checksumming
    #[instrument(skip(self, data))]
    pub async fn store_file(
        &self,
        relative_path: &Path,
        data: &[u8],
        metadata: Option<serde_json::Value>,
    ) -> StorageResult<FileRecord> {
        // Generate unique file ID
        let file_id = Uuid::new_v4();
        
        // Calculate checksum
        let checksum = self.calculate_checksum(data);
        
        // Determine storage tier based on file size and type
        let tier = self.determine_initial_tier(data.len(), relative_path);
        
        // Create full path
        let full_path = self.get_tier_path(tier).join(&file_id.to_string())
            .with_extension(relative_path.extension().unwrap_or_default());

        // Ensure parent directory exists
        if let Some(parent) = full_path.parent() {
            fs::create_dir_all(parent).await?;
        }

        // Write file with optimization
        let final_size = if self.should_compress(data.len(), relative_path) {
            self.write_compressed(data, &full_path).await?
        } else {
            fs::write(&full_path, data).await?;
            data.len() as u64
        };

        let mut record = FileRecord::new(
            relative_path.to_path_buf(),
            full_path,
            tier,
            data.len() as u64,
            final_size,
            checksum,
        );
        
        // Set additional properties
        record.mime_type = Some(self.detect_mime_type(relative_path, data));
        record.metadata = metadata;
        record.is_compressed = self.should_compress(data.len(), relative_path);

        info!(
            "Stored file: {} -> {} ({})",
            relative_path.display(),
            record.storage_path.display(),
            bytesize::ByteSize::b(final_size)
        );

        Ok(record)
    }

    /// Retrieve file data
    #[instrument(skip(self))]
    pub async fn retrieve_file(&self, record: &FileRecord) -> StorageResult<Vec<u8>> {
        if !record.storage_path.exists() {
            return Err(StorageError::FileNotFound(
                record.storage_path.display().to_string(),
            ));
        }

        let data = if record.is_compressed {
            self.read_compressed(&record.storage_path).await?
        } else {
            fs::read(&record.storage_path).await?
        };

        // Verify checksum
        let checksum = self.calculate_checksum(&data);
        if checksum != record.checksum {
            return Err(StorageError::ChecksumMismatch {
                expected: record.checksum.clone(),
                actual: checksum,
            });
        }

        debug!("Retrieved file: {} ({})", record.original_path.display(), bytesize::ByteSize::b(data.len() as u64));
        
        Ok(data)
    }

    /// Move file between storage tiers
    #[instrument(skip(self))]
    pub async fn move_to_tier(
        &self,
        record: &mut FileRecord,
        target_tier: StorageTier,
    ) -> StorageResult<()> {
        if record.tier == target_tier {
            return Ok(()); // Already in target tier
        }

        let target_path = self.get_tier_path(target_tier)
            .join(&record.id.to_string())
            .with_extension(record.original_path.extension().unwrap_or_default());

        // Ensure target directory exists
        if let Some(parent) = target_path.parent() {
            fs::create_dir_all(parent).await?;
        }

        // Move file
        fs::rename(&record.storage_path, &target_path).await?;

        // Update record
        let old_path = record.storage_path.clone();
        record.storage_path = target_path;
        record.tier = target_tier;

        info!(
            "Moved file from {} to {} (tier: {:?} -> {:?})",
            old_path.display(),
            record.storage_path.display(),
            record.tier,
            target_tier
        );

        Ok(())
    }

    /// Copy file to external location (backup)
    #[instrument(skip(self))]
    pub async fn copy_to_external(
        &self,
        record: &FileRecord,
        destination: &Path,
    ) -> StorageResult<u64> {
        // Ensure destination directory exists
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent).await?;
        }

        // High-performance copy
        let bytes_copied = self.fast_copy(&record.storage_path, destination).await?;

        debug!(
            "Copied file: {} -> {} ({})",
            record.storage_path.display(),
            destination.display(),
            bytesize::ByteSize::b(bytes_copied)
        );

        Ok(bytes_copied)
    }

    /// Parallel batch operations
    #[instrument(skip(self, records))]
    pub async fn batch_copy(
        &self,
        records: &[FileRecord],
        destination_base: &Path,
    ) -> StorageResult<Vec<StorageResult<u64>>> {
        let semaphore = Arc::new(tokio::sync::Semaphore::new(
            self.config.performance.max_concurrent_ops,
        ));

        let results = futures::future::join_all(
            records.iter().map(|record| {
                let semaphore = semaphore.clone();
                let destination = destination_base.join(&record.id.to_string())
                    .with_extension(record.original_path.extension().unwrap_or_default());
                
                async move {
                    let _permit = semaphore.acquire().await.unwrap();
                    self.copy_to_external(record, &destination).await
                }
            })
        ).await;

        Ok(results)
    }

    /// Delete file and cleanup
    #[instrument(skip(self))]
    pub async fn delete_file(&self, record: &FileRecord) -> StorageResult<()> {
        if record.storage_path.exists() {
            fs::remove_file(&record.storage_path).await?;
            info!("Deleted file: {}", record.storage_path.display());
        } else {
            warn!("File already deleted: {}", record.storage_path.display());
        }

        Ok(())
    }

    /// Get storage statistics
    pub async fn get_storage_stats(&self) -> StorageResult<StorageStats> {
        let mut stats = StorageStats::default();

        for (tier_name, tier_path) in [
            ("hot", &self.config.tiers.hot.path),
            ("warm", &self.config.tiers.warm.path),
            ("cold", &self.config.tiers.cold.path),
        ] {
            if tier_path.exists() {
                let tier_stats = self.calculate_directory_stats(tier_path).await?;
                match tier_name {
                    "hot" => stats.hot = tier_stats,
                    "warm" => stats.warm = tier_stats,
                    "cold" => stats.cold = tier_stats,
                    _ => unreachable!(),
                }
            }
        }

        Ok(stats)
    }

    // Private helper methods

    fn determine_initial_tier(&self, file_size: usize, path: &Path) -> StorageTier {
        // Large files go directly to cold storage
        if file_size as u64 >= self.config.tiers.auto_tiering.large_file_threshold {
            return StorageTier::Cold;
        }

        // Check file extension for automatic tiering
        if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
            match ext.to_lowercase().as_str() {
                // Archive formats -> cold storage
                "zip" | "tar" | "gz" | "bz2" | "7z" | "rar" => StorageTier::Cold,
                // Large media -> warm storage
                "mp4" | "mkv" | "avi" | "mov" | "flac" | "wav" => StorageTier::Warm,
                // Documents and configs -> hot storage
                "json" | "toml" | "yaml" | "txt" | "md" | "csv" => StorageTier::Hot,
                // Everything else -> hot storage by default
                _ => StorageTier::Hot,
            }
        } else {
            StorageTier::Hot
        }
    }

    fn get_tier_path(&self, tier: StorageTier) -> &PathBuf {
        match tier {
            StorageTier::Hot => &self.config.tiers.hot.path,
            StorageTier::Warm => &self.config.tiers.warm.path,
            StorageTier::Cold => &self.config.tiers.cold.path,
        }
    }

    fn should_compress(&self, file_size: usize, path: &Path) -> bool {
        if !self.config.compression.enabled {
            return false;
        }

        if file_size < self.config.compression.min_file_size as usize {
            return false;
        }

        if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
            if self.config.compression.exclude_extensions.contains(&ext.to_lowercase()) {
                return false;
            }
        }

        true
    }

    fn calculate_checksum(&self, data: &[u8]) -> String {
        let mut hasher = Hasher::new();
        hasher.update(data);
        hasher.finalize().to_hex().to_string()
    }

    fn detect_mime_type(&self, path: &Path, data: &[u8]) -> String {
        // Simple MIME type detection based on extension
        if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
            match ext.to_lowercase().as_str() {
                "json" => "application/json",
                "csv" => "text/csv",
                "txt" | "md" => "text/plain",
                "pdf" => "application/pdf",
                "jpg" | "jpeg" => "image/jpeg",
                "png" => "image/png",
                "gif" => "image/gif",
                "webp" => "image/webp",
                "mp4" => "video/mp4",
                "avi" => "video/x-msvideo",
                "mov" => "video/quicktime",
                "mp3" => "audio/mpeg",
                "wav" => "audio/wav",
                "flac" => "audio/flac",
                _ => "application/octet-stream",
            }
        } else {
            // Try to detect from content (simplified)
            if data.starts_with(b"\x89PNG") {
                "image/png"
            } else if data.starts_with(&[0xFF, 0xD8, 0xFF]) {
                "image/jpeg"
            } else if data.starts_with(b"GIF8") {
                "image/gif"
            } else if data.starts_with(b"%PDF") {
                "application/pdf"
            } else {
                "application/octet-stream"
            }
        }.to_string()
    }

    async fn write_compressed(&self, data: &[u8], path: &Path) -> StorageResult<u64> {
        let compressed = zstd::encode_all(data, self.config.compression.level)?;
        fs::write(path, &compressed).await?;
        Ok(compressed.len() as u64)
    }

    async fn read_compressed(&self, path: &Path) -> StorageResult<Vec<u8>> {
        let compressed_data = fs::read(path).await?;
        let decompressed = zstd::decode_all(&compressed_data[..])?;
        Ok(decompressed)
    }

    async fn fast_copy(&self, source: &Path, destination: &Path) -> StorageResult<u64> {
        let mut src_file = fs::File::open(source).await?;
        let mut dst_file = fs::File::create(destination).await?;
        
        let bytes_copied = tokio::io::copy(&mut src_file, &mut dst_file).await?;
        dst_file.sync_all().await?;
        
        Ok(bytes_copied)
    }

    async fn calculate_directory_stats(&self, path: &Path) -> StorageResult<TierStats> {
        let mut stats = TierStats::default();
        
        if !path.exists() {
            return Ok(stats);
        }

        let mut entries = fs::read_dir(path).await?;
        while let Some(entry) = entries.next_entry().await? {
            let metadata = entry.metadata().await?;
            if metadata.is_file() {
                stats.file_count += 1;
                stats.total_size += metadata.len();
            }
        }

        // Calculate available space
        if let Ok(disk_space) = fs4::available_space(path) {
            stats.available_space = disk_space;
        }

        Ok(stats)
    }

    /// Retrieve file by UUID (for Python bindings)
    #[instrument(skip(self))]
    pub async fn retrieve_file_by_id(&self, file_id: Uuid) -> StorageResult<Vec<u8>> {
        // In a full implementation, this would query a database to get the FileRecord
        // For now, this is a placeholder that searches through storage directories
        todo!("Implement file retrieval by UUID - requires database integration")
    }

    /// Delete file by UUID (for Python bindings)  
    #[instrument(skip(self))]
    pub async fn delete_file_by_id(&self, file_id: Uuid) -> StorageResult<()> {
        // In a full implementation, this would query a database to get the FileRecord
        // For now, this is a placeholder
        todo!("Implement file deletion by UUID - requires database integration")
    }
}

// Types are now imported from the types module

/// Storage tier statistics
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct TierStats {
    pub file_count: u64,
    pub total_size: u64,
    pub available_space: u64,
}

/// Overall storage statistics
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct StorageStats {
    pub hot: TierStats,
    pub warm: TierStats,
    pub cold: TierStats,
}

impl StorageStats {
    pub fn total_files(&self) -> u64 {
        self.hot.file_count + self.warm.file_count + self.cold.file_count
    }

    pub fn total_size(&self) -> u64 {
        self.hot.total_size + self.warm.total_size + self.cold.total_size
    }

    pub fn total_available(&self) -> u64 {
        self.hot.available_space + self.warm.available_space + self.cold.available_space
    }
}
