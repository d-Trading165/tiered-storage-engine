use crate::{StorageError, StorageResult, StorageConfig, FileRecord, StorageTier};
use rayon::prelude::*;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use tokio::fs;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{debug, info, instrument, warn};
use uuid::Uuid;
use blake3::Hasher;

/// High-performance file operations engine
pub struct FileOperations {
    config: Arc<StorageConfig>,
    /// Every record, by ID: the in-memory copy of the metadata sidecars.
    ///
    /// The sidecars on disk are the durable copy and are written on every
    /// change; this index is what lookups read, as the Python engine reads its
    /// `self.records` dict. Without it each retrieve re-read a sidecar the
    /// previous retrieve had just rewritten, and on Windows opening a freshly
    /// written file cost ~10 ms -- more than the rest of the retrieve combined.
    /// The lock is never held across an `.await`.
    index: RwLock<HashMap<Uuid, FileRecord>>,
}

impl FileOperations {
    /// Create new file operations instance, loading every existing record.
    pub fn new(config: Arc<StorageConfig>) -> Self {
        let index = load_index(&config.metadata_path());
        Self {
            config,
            index: RwLock::new(index),
        }
    }

    /// Ensure all required directories exist
    #[instrument(skip(self))]
    pub async fn ensure_directories(&self) -> StorageResult<()> {
        let metadata_path = self.config.metadata_path();
        let dirs = vec![
            &self.config.base_path,
            &self.config.tiers.hot.path,
            &self.config.tiers.warm.path,
            &self.config.tiers.cold.path,
            &metadata_path,
        ];

        for dir in dirs {
            if !dir.exists() {
                info!("Creating directory: {}", dir.display());
                fs::create_dir_all(dir).await?;
            }
        }

        Ok(())
    }

    /// Store file with automatic optimization and checksumming, in the tier
    /// the shared placement rules choose (see `StorageTier::for_new_object`).
    #[instrument(skip(self, data))]
    pub async fn store_file(
        &self,
        relative_path: &Path,
        data: &[u8],
        metadata: Option<serde_json::Value>,
    ) -> StorageResult<FileRecord> {
        let tier = StorageTier::for_new_object(
            data.len() as u64,
            relative_path,
            metadata.as_ref(),
            self.config.tiers.auto_tiering.large_file_threshold,
        )
        .map_err(StorageError::Tier)?;

        self.store_file_in_tier(relative_path, data, metadata, tier).await
    }

    /// Store file in a tier the caller has already chosen, and write its
    /// metadata sidecar so it can later be found by ID alone.
    #[instrument(skip(self, data, metadata))]
    pub async fn store_file_in_tier(
        &self,
        relative_path: &Path,
        data: &[u8],
        metadata: Option<serde_json::Value>,
        tier: StorageTier,
    ) -> StorageResult<FileRecord> {
        // Generate unique file ID
        let file_id = Uuid::new_v4();

        // Calculate checksum
        let checksum = self.calculate_checksum(data);

        // Create full path
        let full_path = self.get_tier_path(tier).join(file_id.to_string())
            .with_extension(relative_path.extension().unwrap_or_default());

        // Write file with optimization
        let compress = self.should_compress(data.len(), relative_path);
        let final_size = if compress {
            self.write_compressed(data, &full_path).await?
        } else {
            write_creating_parent(&full_path, data).await?;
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

        // FileRecord::new mints its own UUID. The record has to carry the one
        // the storage path was named after, or nothing can find the file by ID.
        record.id = file_id;

        // Set additional properties
        record.mime_type = Some(self.detect_mime_type(relative_path, data));
        record.metadata = metadata;
        record.is_compressed = compress;
        record.compression_algorithm = if compress { Some("zstd".to_string()) } else { None };

        self.save_record(&record).await?;

        debug!(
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
        // Read directly and translate NotFound, rather than checking exists()
        // first, which costs an extra filesystem call on every read.
        let not_found = |e: std::io::Error| -> StorageError {
            if e.kind() == std::io::ErrorKind::NotFound {
                StorageError::FileNotFound(record.storage_path.display().to_string())
            } else {
                e.into()
            }
        };
        let stored = fs::read(&record.storage_path).await.map_err(not_found)?;

        let data = if record.is_compressed {
            zstd::decode_all(&stored[..])?
        } else {
            stored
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
        write_creating_parent(path, &compressed).await?;
        Ok(compressed.len() as u64)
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

    // --- Metadata sidecars ---------------------------------------------------
    //
    // One JSON file per object under `<base>/metadata/<id>.json`, the layout
    // the Python engine uses. This is the index that lookups by ID need; before
    // it existed, retrieve-by-ID and delete-by-ID were `todo!()` stubs.

    fn record_path(&self, file_id: Uuid) -> PathBuf {
        self.config.metadata_path().join(format!("{}.json", file_id))
    }

    /// Write (or overwrite) the metadata sidecar for `record`, then update the
    /// in-memory index.
    pub async fn save_record(&self, record: &FileRecord) -> StorageResult<()> {
        let json = serde_json::to_vec_pretty(record)?;
        write_creating_parent(&self.record_path(record.id), &json).await?;
        self.index_write().insert(record.id, record.clone());
        Ok(())
    }

    /// The record for `file_id`, or `None` if no such object exists.
    ///
    /// Served from the index. A miss falls back to the sidecar on disk, so an
    /// object stored by another engine on the same directory since this one
    /// loaded is still found.
    pub async fn load_record(&self, file_id: Uuid) -> StorageResult<Option<FileRecord>> {
        if let Some(record) = self.index_read().get(&file_id) {
            return Ok(Some(record.clone()));
        }

        match fs::read(self.record_path(file_id)).await {
            Ok(bytes) => {
                let record: FileRecord = serde_json::from_slice(&bytes)?;
                self.index_write().insert(file_id, record.clone());
                Ok(Some(record))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Every record this engine knows of: those on disk when it started, plus
    /// those stored or found since.
    pub async fn list_records(&self) -> StorageResult<Vec<FileRecord>> {
        Ok(self.index_read().values().cloned().collect())
    }

    fn index_read(&self) -> std::sync::RwLockReadGuard<'_, HashMap<Uuid, FileRecord>> {
        // A panic while holding the lock cannot leave a half-written map (every
        // write is a single insert or remove), so a poisoned lock is still valid.
        self.index.read().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn index_write(&self) -> std::sync::RwLockWriteGuard<'_, HashMap<Uuid, FileRecord>> {
        self.index.write().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Retrieve file by UUID. `Ok(None)` if no object has that ID.
    ///
    /// Like the Python engine, a successful read counts as an access: the
    /// record's access count and last-access time are updated and saved.
    #[instrument(skip(self))]
    pub async fn retrieve_file_by_id(&self, file_id: Uuid) -> StorageResult<Option<Vec<u8>>> {
        let Some(mut record) = self.load_record(file_id).await? else {
            return Ok(None);
        };

        let data = self.retrieve_file(&record).await?;

        record.update_access();
        self.save_record(&record).await?;

        Ok(Some(data))
    }

    /// Delete file by UUID, data and sidecar both. `Ok(false)` if no object has
    /// that ID.
    #[instrument(skip(self))]
    pub async fn delete_file_by_id(&self, file_id: Uuid) -> StorageResult<bool> {
        let Some(record) = self.load_record(file_id).await? else {
            return Ok(false);
        };

        self.delete_file(&record).await?;

        match fs::remove_file(self.record_path(file_id)).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        self.index_write().remove(&file_id);

        Ok(true)
    }

    /// Per-tier counts and byte totals over every record, in the shape the
    /// Python engine's `get_statistics()` returns.
    pub async fn record_statistics(&self) -> StorageResult<serde_json::Value> {
        let records = self.list_records().await?;

        let mut total_original: u64 = 0;
        let mut total_stored: u64 = 0;
        let mut tiers = serde_json::Map::new();

        for tier in StorageTier::all() {
            let in_tier: Vec<&FileRecord> = records.iter().filter(|r| r.tier == tier).collect();
            let original: u64 = in_tier.iter().map(|r| r.original_size).sum();
            let stored: u64 = in_tier.iter().map(|r| r.stored_size).sum();
            total_original += original;
            total_stored += stored;
            tiers.insert(
                tier.as_str().to_string(),
                serde_json::json!({
                    "files": in_tier.len(),
                    "original_size": original,
                    "stored_size": stored,
                }),
            );
        }

        let ratio = if total_stored > 0 {
            total_original as f64 / total_stored as f64
        } else {
            1.0
        };

        Ok(serde_json::json!({
            "total_files": records.len(),
            "total_original_size": total_original,
            "total_stored_size": total_stored,
            "total_compression_ratio": ratio,
            "tiers": tiers,
        }))
    }

    /// Re-place every object by its access history, using the same rule as the
    /// Python engine's `optimize_tiers()`. Returns how many objects moved.
    pub async fn optimize_tiers_by_access(&self) -> StorageResult<usize> {
        let now = chrono::Utc::now();
        let mut moved = 0;

        for mut record in self.list_records().await? {
            let days_since_access = now.signed_duration_since(record.last_accessed).num_days();

            let suggested = if record.access_count > 10 && days_since_access < 7 {
                StorageTier::Hot
            } else if record.access_count > 2 && days_since_access < 30 {
                StorageTier::Warm
            } else if days_since_access > 90 || record.access_count == 0 {
                StorageTier::Cold
            } else {
                record.tier
            };

            if suggested == record.tier {
                continue;
            }

            // A failed move is skipped, not fatal, as in the Python engine.
            match self.move_to_tier(&mut record, suggested).await {
                Ok(()) => match self.save_record(&record).await {
                    Ok(()) => moved += 1,
                    Err(e) => warn!("Moved {} but could not save its record: {}", record.id, e),
                },
                Err(e) => warn!("Could not move {} to {:?}: {}", record.id, suggested, e),
            }
        }

        Ok(moved)
    }
}

/// Read every metadata sidecar in `dir`. Unreadable or corrupt sidecars are
/// skipped, as the Python engine skips them when it loads its records.
fn load_index(dir: &Path) -> HashMap<Uuid, FileRecord> {
    let mut index = HashMap::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return index; // no metadata directory yet: nothing stored
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        match std::fs::read(&path).map(|bytes| serde_json::from_slice::<FileRecord>(&bytes)) {
            Ok(Ok(record)) => {
                index.insert(record.id, record);
            }
            Ok(Err(e)) => warn!("Skipping corrupt record {}: {}", path.display(), e),
            Err(e) => warn!("Skipping unreadable record {}: {}", path.display(), e),
        }
    }

    index
}

/// Write `data` to `path`, creating the parent directory only if it is missing.
/// Checking first would cost a filesystem call on every write.
async fn write_creating_parent(path: &Path, data: &[u8]) -> StorageResult<()> {
    match fs::write(path, data).await {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).await?;
            }
            fs::write(path, data).await?;
            Ok(())
        }
        other => Ok(other?),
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

#[cfg(test)]
mod tests {
    use super::*;

    fn ops(dir: &tempfile::TempDir) -> FileOperations {
        let config = StorageConfig::from_path(dir.path().join("store")).unwrap();
        FileOperations::new(Arc::new(config))
    }

    fn payload(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 % 251) as u8).collect()
    }

    #[tokio::test]
    async fn a_stored_object_can_be_found_and_read_by_id_alone() {
        let dir = tempfile::tempdir().unwrap();
        let ops = ops(&dir);
        let data = payload(64 * 1024);

        let record = ops.store_file(Path::new("rows.json"), &data, None).await.unwrap();

        assert!(record.storage_path.to_string_lossy().contains(&record.id.to_string()));
        assert!(record.is_compressed);
        assert_eq!(record.compression_algorithm.as_deref(), Some("zstd"));
        assert_eq!(ops.retrieve_file_by_id(record.id).await.unwrap(), Some(data));

        let reloaded = ops.load_record(record.id).await.unwrap().unwrap();
        assert_eq!(reloaded.access_count, 1);
    }

    #[tokio::test]
    async fn unknown_ids_are_none_not_errors() {
        let dir = tempfile::tempdir().unwrap();
        let ops = ops(&dir);
        let id = Uuid::new_v4();

        assert!(ops.retrieve_file_by_id(id).await.unwrap().is_none());
        assert!(ops.load_record(id).await.unwrap().is_none());
        assert!(!ops.delete_file_by_id(id).await.unwrap());
    }

    #[tokio::test]
    async fn delete_by_id_removes_the_data_and_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let ops = ops(&dir);
        let record = ops.store_file(Path::new("a.bin"), &payload(5000), None).await.unwrap();

        assert!(ops.delete_file_by_id(record.id).await.unwrap());
        assert!(!record.storage_path.exists());
        assert!(ops.load_record(record.id).await.unwrap().is_none());
        assert!(!ops.delete_file_by_id(record.id).await.unwrap());
    }

    #[tokio::test]
    async fn a_corrupted_object_fails_its_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let ops = ops(&dir);
        // .png is excluded from compression, so the stored bytes are the payload.
        let record = ops.store_file(Path::new("a.png"), &payload(4096), None).await.unwrap();
        let mut stored = std::fs::read(&record.storage_path).unwrap();
        stored[10] ^= 0xFF;
        std::fs::write(&record.storage_path, stored).unwrap();

        let err = ops.retrieve_file_by_id(record.id).await.unwrap_err();
        assert!(matches!(err, StorageError::ChecksumMismatch { .. }), "{err}");
    }

    #[tokio::test]
    async fn statistics_and_access_based_tiering_cover_every_record() {
        let dir = tempfile::tempdir().unwrap();
        let ops = ops(&dir);
        let read = ops.store_file(Path::new("a.json"), &payload(2000), None).await.unwrap();
        ops.store_file(Path::new("b.png"), &payload(3000), None).await.unwrap();
        ops.retrieve_file_by_id(read.id).await.unwrap();

        let stats = ops.record_statistics().await.unwrap();
        assert_eq!(stats["total_files"], 2);
        assert_eq!(stats["total_original_size"], 5000);
        assert_eq!(stats["tiers"]["warm"]["files"], 1);

        // b.png was never read, so it goes cold; a.json was read once and stays.
        assert_eq!(ops.optimize_tiers_by_access().await.unwrap(), 1);
        let tiers: Vec<_> = ops.list_records().await.unwrap().into_iter()
            .map(|r| (r.original_path, r.tier)).collect();
        assert!(tiers.contains(&(PathBuf::from("b.png"), StorageTier::Cold)));
        assert!(tiers.contains(&(PathBuf::from("a.json"), StorageTier::Hot)));
    }
}
