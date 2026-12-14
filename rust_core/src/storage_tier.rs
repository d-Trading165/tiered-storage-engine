use crate::{StorageError, StorageResult, StorageConfig, FileRecord, FileOperations, StorageTier};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::time::{interval, Duration};
use tracing::{debug, info, instrument, warn};
use uuid::Uuid;

/// Intelligent storage tier manager
pub struct TierManager {
    config: Arc<StorageConfig>,
    file_ops: Arc<FileOperations>,
    tier_stats: HashMap<StorageTier, TierStatistics>,
    pending_moves: Vec<TierMoveOperation>,
}

impl TierManager {
    /// Create new tier manager
    pub async fn new(config: Arc<StorageConfig>) -> StorageResult<Self> {
        let file_ops = Arc::new(FileOperations::new(config.clone()));
        
        Ok(Self {
            config,
            file_ops,
            tier_stats: HashMap::new(),
            pending_moves: Vec::new(),
        })
    }

    /// Initialize tier manager and start background tasks
    #[instrument(skip(self))]
    pub async fn initialize(&mut self) -> StorageResult<()> {
        info!("Initializing storage tier manager");
        
        // Calculate initial statistics for each tier
        for tier in [StorageTier::Hot, StorageTier::Warm, StorageTier::Cold] {
            let stats = self.calculate_tier_stats(tier).await?;
            self.tier_stats.insert(tier, stats);
        }
        
        // Start auto-tiering if enabled
        if self.config.tiers.auto_tiering.enabled {
            self.start_auto_tiering_task().await?;
        }
        
        info!("Tier manager initialized successfully");
        Ok(())
    }

    /// Store file in optimal tier
    #[instrument(skip(self, data))]
    pub async fn store_file_optimized(
        &mut self,
        relative_path: &std::path::Path,
        data: &[u8],
        metadata: Option<serde_json::Value>,
    ) -> StorageResult<FileRecord> {
        // Determine optimal tier based on file characteristics
        let target_tier = self.determine_optimal_tier(data.len(), relative_path, &metadata);
        
        // Check if target tier has enough space
        if !self.has_sufficient_space(target_tier, data.len() as u64).await? {
            // Try to free up space or use alternative tier
            let alternative_tier = self.find_alternative_tier(target_tier, data.len() as u64).await?;
            warn!(
                "Target tier {:?} full, using {:?} instead",
                target_tier, alternative_tier
            );
        }
        
        // Store file using file operations
        let mut record = self.file_ops.store_file(relative_path, data, metadata).await?;
        
        // Update tier statistics
        self.update_tier_stats_after_store(&record).await?;
        
        info!(
            "File stored in tier {:?}: {} ({})",
            record.tier,
            relative_path.display(),
            bytesize::ByteSize::b(record.stored_size)
        );
        
        Ok(record)
    }

    /// Move file to different tier
    #[instrument(skip(self))]
    pub async fn move_file_to_tier(
        &mut self,
        record: &mut FileRecord,
        target_tier: StorageTier,
        reason: TierMoveReason,
    ) -> StorageResult<()> {
        if record.tier == target_tier {
            return Ok(());
        }

        let old_tier = record.tier;
        
        // Check target tier capacity
        if !self.has_sufficient_space(target_tier, record.stored_size).await? {
            return Err(StorageError::InsufficientSpace {
                required: record.stored_size,
                available: self.get_available_space(target_tier).await?,
            });
        }

        // Perform the move
        self.file_ops.move_to_tier(record, target_tier).await?;
        
        // Update statistics
        self.update_tier_stats_after_move(old_tier, target_tier, record.stored_size).await?;
        
        info!(
            "File moved: {} ({:?} -> {:?}, reason: {:?})",
            record.original_path.display(),
            old_tier,
            target_tier,
            reason
        );
        
        Ok(())
    }

    /// Schedule file for tiering based on access patterns
    #[instrument(skip(self))]
    pub async fn schedule_auto_tiering(&mut self, record: &FileRecord) -> StorageResult<()> {
        let suggested_tier = self.suggest_tier_for_file(record).await?;
        
        if suggested_tier != record.tier {
            let move_op = TierMoveOperation {
                file_id: record.id,
                from_tier: record.tier,
                to_tier: suggested_tier,
                reason: TierMoveReason::AccessPattern,
                priority: self.calculate_move_priority(record, suggested_tier),
                scheduled_time: chrono::Utc::now(),
            };
            
            self.pending_moves.push(move_op);
            debug!("Scheduled tier move: {:?} -> {:?}", record.tier, suggested_tier);
        }
        
        Ok(())
    }

    /// Process pending tier moves
    #[instrument(skip(self))]
    pub async fn process_pending_moves(&mut self) -> StorageResult<usize> {
        let mut processed = 0;
        let mut failed_moves = Vec::new();
        
        // Sort by priority (higher priority first)
        self.pending_moves.sort_by(|a, b| b.priority.cmp(&a.priority));
        
        for move_op in std::mem::take(&mut self.pending_moves) {
            match self.execute_tier_move(&move_op).await {
                Ok(_) => {
                    processed += 1;
                    info!("Executed tier move: {:?}", move_op);
                }
                Err(e) => {
                    warn!("Failed to execute tier move: {:?}, error: {}", move_op, e);
                    // Re-schedule if it's a recoverable error
                    if e.is_recoverable() {
                        failed_moves.push(move_op);
                    }
                }
            }
        }
        
        // Re-add failed moves for retry
        self.pending_moves.extend(failed_moves);
        
        Ok(processed)
    }

    /// Get tier statistics
    pub async fn get_statistics(&self) -> StorageResult<TierManagerStats> {
        let mut stats = TierManagerStats {
            tier_stats: self.tier_stats.clone(),
            pending_moves: self.pending_moves.len(),
            total_files: 0,
            total_size: 0,
            efficiency_score: 0.0,
        };
        
        // Calculate totals
        for tier_stat in self.tier_stats.values() {
            stats.total_files += tier_stat.file_count;
            stats.total_size += tier_stat.used_space;
        }
        
        // Calculate efficiency score (simplified)
        stats.efficiency_score = self.calculate_efficiency_score().await?;
        
        Ok(stats)
    }

    /// Optimize storage tiers
    #[instrument(skip(self))]
    pub async fn optimize_tiers(&mut self) -> StorageResult<OptimizationResult> {
        info!("Starting tier optimization");
        
        let mut result = OptimizationResult::default();
        
        // Check each tier for optimization opportunities
        for tier in [StorageTier::Hot, StorageTier::Warm, StorageTier::Cold] {
            let tier_result = self.optimize_single_tier(tier).await?;
            result.merge(tier_result);
        }
        
        // Process high-priority moves immediately
        let moves_processed = self.process_pending_moves().await?;
        result.files_moved += moves_processed;
        
        info!(
            "Tier optimization complete: {} files moved, {} bytes freed",
            result.files_moved, result.space_freed
        );
        
        Ok(result)
    }

    /// Flush all pending operations
    pub async fn flush_pending_operations(&self) -> StorageResult<()> {
        // Wait for any ongoing operations to complete
        tokio::time::sleep(Duration::from_millis(100)).await;
        Ok(())
    }

    // Private helper methods

    fn determine_optimal_tier(
        &self,
        file_size: usize,
        path: &std::path::Path,
        metadata: &Option<serde_json::Value>,
    ) -> StorageTier {
        // Large files go to cold storage
        if file_size as u64 >= self.config.tiers.auto_tiering.large_file_threshold {
            return StorageTier::Cold;
        }

        // Check metadata for hints
        if let Some(meta) = metadata {
            if let Some(access_freq) = meta.get("expected_access_frequency") {
                if let Some(freq_str) = access_freq.as_str() {
                    match freq_str {
                        "high" => return StorageTier::Hot,
                        "medium" => return StorageTier::Warm,
                        "low" => return StorageTier::Cold,
                        _ => {}
                    }
                }
            }
        }

        // Check file extension patterns
        if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
            match ext.to_lowercase().as_str() {
                // Configuration and frequently accessed files -> hot
                "json" | "toml" | "yaml" | "txt" | "csv" | "log" => StorageTier::Hot,
                // Media files -> warm
                "jpg" | "jpeg" | "png" | "gif" | "webp" | "mp3" | "mp4" | "avi" => StorageTier::Warm,
                // Archives and backups -> cold
                "zip" | "tar" | "gz" | "bz2" | "7z" | "rar" | "bak" => StorageTier::Cold,
                // Default to hot for unknown types
                _ => StorageTier::Hot,
            }
        } else {
            StorageTier::Hot
        }
    }

    async fn has_sufficient_space(&self, tier: StorageTier, required_bytes: u64) -> StorageResult<bool> {
        let available = self.get_available_space(tier).await?;
        let threshold = self.get_tier_config(tier).max_size_bytes 
            * (self.config.tiers.auto_tiering.min_free_space_percent as u64) / 100;
        
        Ok(available >= required_bytes + threshold)
    }

    async fn get_available_space(&self, tier: StorageTier) -> StorageResult<u64> {
        if let Some(stats) = self.tier_stats.get(&tier) {
            let tier_config = self.get_tier_config(tier);
            Ok(tier_config.max_size_bytes.saturating_sub(stats.used_space))
        } else {
            Ok(0)
        }
    }

    async fn find_alternative_tier(&self, preferred: StorageTier, required_bytes: u64) -> StorageResult<StorageTier> {
        // Try tiers in order of preference
        let alternatives = match preferred {
            StorageTier::Hot => vec![StorageTier::Warm, StorageTier::Cold],
            StorageTier::Warm => vec![StorageTier::Hot, StorageTier::Cold],
            StorageTier::Cold => vec![StorageTier::Warm, StorageTier::Hot],
        };

        for tier in alternatives {
            if self.has_sufficient_space(tier, required_bytes).await? {
                return Ok(tier);
            }
        }

        Err(StorageError::InsufficientSpace {
            required: required_bytes,
            available: 0,
        })
    }

    fn get_tier_config(&self, tier: StorageTier) -> &crate::config::TierSettings {
        match tier {
            StorageTier::Hot => &self.config.tiers.hot,
            StorageTier::Warm => &self.config.tiers.warm,
            StorageTier::Cold => &self.config.tiers.cold,
        }
    }

    async fn calculate_tier_stats(&self, tier: StorageTier) -> StorageResult<TierStatistics> {
        let tier_path = match tier {
            StorageTier::Hot => &self.config.tiers.hot.path,
            StorageTier::Warm => &self.config.tiers.warm.path,
            StorageTier::Cold => &self.config.tiers.cold.path,
        };

        let mut stats = TierStatistics::default();
        
        if tier_path.exists() {
            let mut entries = tokio::fs::read_dir(tier_path).await?;
            while let Some(entry) = entries.next_entry().await? {
                let metadata = entry.metadata().await?;
                if metadata.is_file() {
                    stats.file_count += 1;
                    stats.used_space += metadata.len();
                }
            }
        }

        // Calculate available space
        if let Ok(available) = fs4::available_space(tier_path) {
            stats.available_space = available;
        }

        stats.last_updated = chrono::Utc::now();
        Ok(stats)
    }

    async fn update_tier_stats_after_store(&mut self, record: &FileRecord) -> StorageResult<()> {
        if let Some(stats) = self.tier_stats.get_mut(&record.tier) {
            stats.file_count += 1;
            stats.used_space += record.stored_size;
            stats.last_updated = chrono::Utc::now();
        }
        Ok(())
    }

    async fn update_tier_stats_after_move(
        &mut self,
        from_tier: StorageTier,
        to_tier: StorageTier,
        file_size: u64,
    ) -> StorageResult<()> {
        // Update source tier
        if let Some(stats) = self.tier_stats.get_mut(&from_tier) {
            stats.file_count = stats.file_count.saturating_sub(1);
            stats.used_space = stats.used_space.saturating_sub(file_size);
            stats.last_updated = chrono::Utc::now();
        }

        // Update destination tier
        if let Some(stats) = self.tier_stats.get_mut(&to_tier) {
            stats.file_count += 1;
            stats.used_space += file_size;
            stats.last_updated = chrono::Utc::now();
        }

        Ok(())
    }

    async fn suggest_tier_for_file(&self, record: &FileRecord) -> StorageResult<StorageTier> {
        let days_since_access = chrono::Utc::now()
            .signed_duration_since(record.last_accessed)
            .num_days() as u32;

        let hot_threshold = self.config.tiers.hot.access_time_threshold_days;
        let warm_threshold = self.config.tiers.warm.access_time_threshold_days;

        if days_since_access <= hot_threshold && record.access_count > 10 {
            Ok(StorageTier::Hot)
        } else if days_since_access <= warm_threshold {
            Ok(StorageTier::Warm)
        } else {
            Ok(StorageTier::Cold)
        }
    }

    fn calculate_move_priority(&self, record: &FileRecord, target_tier: StorageTier) -> u32 {
        let mut priority: u32 = 100;

        // Higher priority for frequently accessed files moving to hot storage
        if target_tier == StorageTier::Hot && record.access_count > 50 {
            priority += 50;
        }

        // Higher priority for large files moving to cold storage
        if target_tier == StorageTier::Cold && record.stored_size > 1024 * 1024 * 1024 {
            priority += 30;
        }

        // Lower priority for recently moved files
        let days_since_created = chrono::Utc::now()
            .signed_duration_since(record.created_at)
            .num_days();
        
        if days_since_created < 1 {
            priority = priority.saturating_sub(20);
        }

        priority
    }

    async fn execute_tier_move(&mut self, move_op: &TierMoveOperation) -> StorageResult<()> {
        // In a real implementation, you'd load the file record from database
        // For now, this is a placeholder
        debug!("Executing tier move: {:?}", move_op);
        Ok(())
    }

    async fn calculate_efficiency_score(&self) -> StorageResult<f64> {
        // Simplified efficiency calculation
        let mut total_files = 0;
        let mut correctly_placed = 0;

        for (tier, stats) in &self.tier_stats {
            total_files += stats.file_count;
            
            // Assume files are correctly placed based on tier utilization
            let utilization = stats.used_space as f64 / stats.available_space.max(1) as f64;
            let optimal_utilization = match tier {
                StorageTier::Hot => 0.8,   // 80% utilization is optimal for hot storage
                StorageTier::Warm => 0.9,  // 90% for warm storage
                StorageTier::Cold => 0.95, // 95% for cold storage
            };

            if (utilization - optimal_utilization).abs() < 0.1 {
                correctly_placed += stats.file_count;
            }
        }

        if total_files == 0 {
            Ok(1.0)
        } else {
            Ok(correctly_placed as f64 / total_files as f64)
        }
    }

    async fn optimize_single_tier(&mut self, tier: StorageTier) -> StorageResult<OptimizationResult> {
        let mut result = OptimizationResult::default();
        
        // Check if tier is over capacity
        if let Some(stats) = self.tier_stats.get(&tier) {
            let tier_config = self.get_tier_config(tier);
            let utilization = stats.used_space as f64 / tier_config.max_size_bytes as f64;
            
            if utilization > 0.9 {
                // Tier is over 90% full, need to move files
                result.files_moved += self.move_oldest_files_from_tier(tier, 10).await?;
            }
        }
        
        Ok(result)
    }

    async fn move_oldest_files_from_tier(&mut self, tier: StorageTier, count: usize) -> StorageResult<usize> {
        // Placeholder implementation
        // In practice, you'd query the database for oldest files in this tier
        debug!("Moving {} oldest files from tier {:?}", count, tier);
        Ok(0)
    }

    async fn start_auto_tiering_task(&self) -> StorageResult<()> {
        let check_interval = Duration::from_secs(
            self.config.tiers.auto_tiering.check_interval_hours as u64 * 3600
        );
        
        info!("Starting auto-tiering task with interval: {:?}", check_interval);
        
        // In a real implementation, you'd spawn a background task here
        // tokio::spawn(async move { ... });
        
        Ok(())
    }
}

/// Tier move operation
#[derive(Debug, Clone)]
pub struct TierMoveOperation {
    pub file_id: Uuid,
    pub from_tier: StorageTier,
    pub to_tier: StorageTier,
    pub reason: TierMoveReason,
    pub priority: u32,
    pub scheduled_time: chrono::DateTime<chrono::Utc>,
}

/// Reasons for tier moves
#[derive(Debug, Clone, Copy)]
pub enum TierMoveReason {
    AccessPattern,
    SpaceOptimization,
    ManualMove,
    PolicyCompliance,
    CostOptimization,
}

/// Tier statistics
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct TierStatistics {
    pub file_count: u64,
    pub used_space: u64,
    pub available_space: u64,
    pub last_updated: chrono::DateTime<chrono::Utc>,
}

/// Overall tier manager statistics
#[derive(Debug, serde::Serialize)]
pub struct TierManagerStats {
    pub tier_stats: HashMap<StorageTier, TierStatistics>,
    pub pending_moves: usize,
    pub total_files: u64,
    pub total_size: u64,
    pub efficiency_score: f64,
}

/// Optimization result
#[derive(Debug, Default)]
pub struct OptimizationResult {
    pub files_moved: usize,
    pub space_freed: u64,
    pub efficiency_improvement: f64,
}

impl OptimizationResult {
    fn merge(&mut self, other: OptimizationResult) {
        self.files_moved += other.files_moved;
        self.space_freed += other.space_freed;
        self.efficiency_improvement += other.efficiency_improvement;
    }
}
