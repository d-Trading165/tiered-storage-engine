use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use uuid::Uuid;

/// Storage tier enum for file organization
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")] // "hot" / "warm" / "cold", as the Python engine writes them
pub enum StorageTier {
    /// High-performance storage for frequently accessed files
    Hot,
    /// Medium-performance storage for moderately accessed files
    Warm,
    /// Long-term storage for rarely accessed files
    Cold,
}

impl StorageTier {
    /// Get the string representation of the tier
    pub fn as_str(&self) -> &'static str {
        match self {
            StorageTier::Hot => "hot",
            StorageTier::Warm => "warm",
            StorageTier::Cold => "cold",
        }
    }

    /// Parse tier from string
    pub fn from_str(s: &str) -> Result<Self, String> {
        match s.to_lowercase().as_str() {
            "hot" => Ok(StorageTier::Hot),
            "warm" => Ok(StorageTier::Warm),
            "cold" => Ok(StorageTier::Cold),
            _ => Err(format!("Invalid storage tier: {}", s)),
        }
    }

    /// Get all available tiers
    pub fn all() -> Vec<StorageTier> {
        vec![StorageTier::Hot, StorageTier::Warm, StorageTier::Cold]
    }

    /// Tier a new object is placed in, by the same rules the Python engine
    /// applies in `RustStorageCore._determine_tier`, in the same order:
    ///
    /// 1. larger than `large_file_threshold` bytes -> cold;
    /// 2. an explicit `metadata["tier"]` hint, which must name a real tier;
    /// 3. (Rust only) a `metadata["expected_access_frequency"]` hint;
    /// 4. the file extension; anything unrecognised -> hot.
    ///
    /// Before this was shared, the tier manager and `FileOperations` each had
    /// their own extension table, they disagreed (`.png` was warm in one and hot
    /// in the other), and the one that decided the placement ignored the
    /// metadata hint the Python engine honours.
    pub fn for_new_object(
        file_size: u64,
        path: &std::path::Path,
        metadata: Option<&serde_json::Value>,
        large_file_threshold: u64,
    ) -> Result<Self, String> {
        if file_size > large_file_threshold {
            return Ok(StorageTier::Cold);
        }

        if let Some(meta) = metadata {
            if let Some(hint) = meta.get("tier") {
                let hint = hint
                    .as_str()
                    .ok_or_else(|| format!("Invalid storage tier: {}", hint))?;
                return StorageTier::from_str(hint);
            }
            if let Some(freq) = meta.get("expected_access_frequency").and_then(|v| v.as_str()) {
                match freq {
                    "high" => return Ok(StorageTier::Hot),
                    "medium" => return Ok(StorageTier::Warm),
                    "low" => return Ok(StorageTier::Cold),
                    _ => {}
                }
            }
        }

        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.to_lowercase())
            .unwrap_or_default();

        Ok(match ext.as_str() {
            // Frequently accessed file types -> hot
            "json" | "toml" | "yaml" | "txt" | "csv" | "log" => StorageTier::Hot,
            // Media files -> warm
            "jpg" | "jpeg" | "png" | "gif" | "webp" | "mp3" | "mp4" | "avi" => StorageTier::Warm,
            // Archives and backups -> cold
            "zip" | "tar" | "gz" | "bz2" | "7z" | "rar" | "bak" => StorageTier::Cold,
            // Default to hot for unknown types
            _ => StorageTier::Hot,
        })
    }

    /// Get tier priority (higher number = higher priority)
    pub fn priority(&self) -> u8 {
        match self {
            StorageTier::Hot => 3,
            StorageTier::Warm => 2,
            StorageTier::Cold => 1,
        }
    }
}

impl std::fmt::Display for StorageTier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// File record containing metadata and storage information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileRecord {
    /// Unique identifier for the file
    pub id: Uuid,
    
    /// Original file path relative to base directory
    pub original_path: PathBuf,
    
    /// Current storage path (absolute)
    pub storage_path: PathBuf,
    
    /// Current storage tier
    pub tier: StorageTier,
    
    /// Original file size in bytes
    pub original_size: u64,
    
    /// Stored size in bytes (after compression)
    pub stored_size: u64,
    
    /// File checksum (Blake3 hash)
    pub checksum: String,
    
    /// File MIME type
    pub mime_type: Option<String>,
    
    /// Whether file is compressed
    pub is_compressed: bool,
    
    /// Whether file is encrypted
    pub is_encrypted: bool,
    
    /// Compression algorithm used
    pub compression_algorithm: Option<String>,
    
    /// Compression ratio (original_size / stored_size)
    pub compression_ratio: f64,
    
    /// Number of times file has been accessed
    pub access_count: u64,
    
    /// When the file was created
    pub created_at: chrono::DateTime<chrono::Utc>,
    
    /// When the file was last modified
    pub modified_at: chrono::DateTime<chrono::Utc>,
    
    /// When the file was last accessed
    pub last_accessed: chrono::DateTime<chrono::Utc>,
    
    /// Additional metadata
    pub metadata: Option<serde_json::Value>,
    
    /// File tags for organization
    pub tags: Vec<String>,
    
    /// File version (for versioning support)
    pub version: u32,
}

impl FileRecord {
    /// Create a new file record
    pub fn new(
        original_path: PathBuf,
        storage_path: PathBuf,
        tier: StorageTier,
        original_size: u64,
        stored_size: u64,
        checksum: String,
    ) -> Self {
        let now = chrono::Utc::now();
        
        Self {
            id: Uuid::new_v4(),
            original_path,
            storage_path,
            tier,
            original_size,
            stored_size,
            checksum,
            mime_type: None,
            is_compressed: false,
            is_encrypted: false,
            compression_algorithm: None,
            compression_ratio: if stored_size > 0 {
                original_size as f64 / stored_size as f64
            } else {
                1.0
            },
            access_count: 0,
            created_at: now,
            modified_at: now,
            last_accessed: now,
            metadata: None,
            tags: Vec::new(),
            version: 1,
        }
    }

    /// Update access information
    pub fn update_access(&mut self) {
        self.access_count += 1;
        self.last_accessed = chrono::Utc::now();
    }

    /// Update modification information
    pub fn update_modification(&mut self) {
        self.modified_at = chrono::Utc::now();
        self.version += 1;
    }

    /// Get file age in days
    pub fn age_days(&self) -> i64 {
        chrono::Utc::now()
            .signed_duration_since(self.created_at)
            .num_days()
    }

    /// Get days since last access
    pub fn days_since_access(&self) -> i64 {
        chrono::Utc::now()
            .signed_duration_since(self.last_accessed)
            .num_days()
    }

    /// Get compression savings in bytes
    pub fn compression_savings(&self) -> u64 {
        self.original_size.saturating_sub(self.stored_size)
    }

    /// Get compression efficiency percentage
    pub fn compression_efficiency(&self) -> f64 {
        if self.original_size == 0 {
            0.0
        } else {
            (self.compression_savings() as f64 / self.original_size as f64) * 100.0
        }
    }

    /// Check if file should be moved to a different tier based on access patterns
    pub fn suggest_tier(&self) -> StorageTier {
        let days_since_access = self.days_since_access();
        let access_frequency = self.access_count as f64 / self.age_days().max(1) as f64;

        // High access frequency or recent access -> Hot storage
        if access_frequency > 1.0 || days_since_access < 7 {
            StorageTier::Hot
        }
        // Moderate access -> Warm storage
        else if access_frequency > 0.1 || days_since_access < 30 {
            StorageTier::Warm
        }
        // Low access -> Cold storage
        else {
            StorageTier::Cold
        }
    }

    /// Add a tag to the file
    pub fn add_tag(&mut self, tag: String) {
        if !self.tags.contains(&tag) {
            self.tags.push(tag);
        }
    }

    /// Remove a tag from the file
    pub fn remove_tag(&mut self, tag: &str) -> bool {
        if let Some(pos) = self.tags.iter().position(|t| t == tag) {
            self.tags.remove(pos);
            true
        } else {
            false
        }
    }

    /// Check if file has a specific tag
    pub fn has_tag(&self, tag: &str) -> bool {
        self.tags.contains(&tag.to_string())
    }

    /// Get file extension
    pub fn extension(&self) -> Option<&str> {
        self.original_path
            .extension()
            .and_then(|ext| ext.to_str())
    }

    /// Get file stem (name without extension)
    pub fn stem(&self) -> Option<&str> {
        self.original_path
            .file_stem()
            .and_then(|stem| stem.to_str())
    }

    /// Serialize to JSON
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }

    /// Deserialize from JSON
    pub fn from_json(json: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(json)
    }
}

/// File query parameters for searching records
#[derive(Debug, Clone, Default)]
pub struct FileQuery {
    /// Filter by tier
    pub tier: Option<StorageTier>,
    
    /// Filter by file extension
    pub extension: Option<String>,
    
    /// Filter by tags
    pub tags: Vec<String>,
    
    /// Minimum file size
    pub min_size: Option<u64>,
    
    /// Maximum file size
    pub max_size: Option<u64>,
    
    /// Files created after this date
    pub created_after: Option<chrono::DateTime<chrono::Utc>>,
    
    /// Files created before this date
    pub created_before: Option<chrono::DateTime<chrono::Utc>>,
    
    /// Files accessed after this date
    pub accessed_after: Option<chrono::DateTime<chrono::Utc>>,
    
    /// Files accessed before this date
    pub accessed_before: Option<chrono::DateTime<chrono::Utc>>,
    
    /// Minimum access count
    pub min_access_count: Option<u64>,
    
    /// Maximum access count
    pub max_access_count: Option<u64>,
    
    /// Search text in file name
    pub name_contains: Option<String>,
    
    /// Limit number of results
    pub limit: Option<usize>,
    
    /// Offset for pagination
    pub offset: Option<usize>,
    
    /// Sort field
    pub sort_by: Option<FileSortField>,
    
    /// Sort direction
    pub sort_desc: bool,
}

/// Fields available for sorting file queries
#[derive(Debug, Clone, Copy)]
pub enum FileSortField {
    Name,
    Size,
    CreatedAt,
    ModifiedAt,
    AccessedAt,
    AccessCount,
    Tier,
    CompressionRatio,
}

impl FileQuery {
    /// Create a new empty query
    pub fn new() -> Self {
        Self::default()
    }

    /// Filter by storage tier
    pub fn tier(mut self, tier: StorageTier) -> Self {
        self.tier = Some(tier);
        self
    }

    /// Filter by file extension
    pub fn extension(mut self, ext: impl Into<String>) -> Self {
        self.extension = Some(ext.into());
        self
    }

    /// Filter by tag
    pub fn tag(mut self, tag: impl Into<String>) -> Self {
        self.tags.push(tag.into());
        self
    }

    /// Filter by size range
    pub fn size_range(mut self, min: Option<u64>, max: Option<u64>) -> Self {
        self.min_size = min;
        self.max_size = max;
        self
    }

    /// Sort by field
    pub fn sort(mut self, field: FileSortField, descending: bool) -> Self {
        self.sort_by = Some(field);
        self.sort_desc = descending;
        self
    }

    /// Limit number of results
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Set offset for pagination
    pub fn offset(mut self, offset: usize) -> Self {
        self.offset = Some(offset);
        self
    }

    /// Check if a file record matches this query
    pub fn matches(&self, record: &FileRecord) -> bool {
        // Check tier filter
        if let Some(tier) = self.tier {
            if record.tier != tier {
                return false;
            }
        }

        // Check extension filter
        if let Some(ref ext) = self.extension {
            if record.extension() != Some(ext) {
                return false;
            }
        }

        // Check tags filter (all tags must be present)
        for tag in &self.tags {
            if !record.has_tag(tag) {
                return false;
            }
        }

        // Check size filters
        if let Some(min_size) = self.min_size {
            if record.original_size < min_size {
                return false;
            }
        }

        if let Some(max_size) = self.max_size {
            if record.original_size > max_size {
                return false;
            }
        }

        // Check date filters
        if let Some(created_after) = self.created_after {
            if record.created_at < created_after {
                return false;
            }
        }

        if let Some(created_before) = self.created_before {
            if record.created_at > created_before {
                return false;
            }
        }

        if let Some(accessed_after) = self.accessed_after {
            if record.last_accessed < accessed_after {
                return false;
            }
        }

        if let Some(accessed_before) = self.accessed_before {
            if record.last_accessed > accessed_before {
                return false;
            }
        }

        // Check access count filters
        if let Some(min_count) = self.min_access_count {
            if record.access_count < min_count {
                return false;
            }
        }

        if let Some(max_count) = self.max_access_count {
            if record.access_count > max_count {
                return false;
            }
        }

        // Check name filter
        if let Some(ref name_filter) = self.name_contains {
            if let Some(filename) = record.original_path.file_name() {
                if let Some(filename_str) = filename.to_str() {
                    if !filename_str.to_lowercase().contains(&name_filter.to_lowercase()) {
                        return false;
                    }
                } else {
                    return false;
                }
            } else {
                return false;
            }
        }

        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    const THRESHOLD: u64 = 100 * 1024 * 1024;

    fn place(size: u64, path: &str, meta: Option<serde_json::Value>) -> Result<StorageTier, String> {
        StorageTier::for_new_object(size, Path::new(path), meta.as_ref(), THRESHOLD)
    }

    #[test]
    fn extension_rules_match_the_python_engine() {
        assert_eq!(place(10, "a.json", None), Ok(StorageTier::Hot));
        assert_eq!(place(10, "a.LOG", None), Ok(StorageTier::Hot));
        assert_eq!(place(10, "a.png", None), Ok(StorageTier::Warm));
        assert_eq!(place(10, "a.tar.gz", None), Ok(StorageTier::Cold));
        assert_eq!(place(10, "a.bak", None), Ok(StorageTier::Cold));
        assert_eq!(place(10, "a.xyz", None), Ok(StorageTier::Hot));
        assert_eq!(place(10, "no_extension", None), Ok(StorageTier::Hot));
    }

    #[test]
    fn size_beats_the_hint_and_the_hint_beats_the_extension() {
        let hint = serde_json::json!({"tier": "warm"});
        assert_eq!(place(THRESHOLD + 1, "a.json", Some(hint.clone())), Ok(StorageTier::Cold));
        assert_eq!(place(THRESHOLD, "a.json", None), Ok(StorageTier::Hot));
        assert_eq!(place(10, "a.json", Some(hint)), Ok(StorageTier::Warm));
        assert_eq!(place(10, "a.json", Some(serde_json::json!({"tier": "COLD"}))), Ok(StorageTier::Cold));
    }

    #[test]
    fn an_invalid_tier_hint_is_an_error() {
        assert!(place(10, "a.json", Some(serde_json::json!({"tier": "lukewarm"}))).is_err());
        assert!(place(10, "a.json", Some(serde_json::json!({"tier": 3}))).is_err());
    }

    #[test]
    fn tiers_serialise_in_lowercase() {
        assert_eq!(serde_json::to_string(&StorageTier::Warm).unwrap(), "\"warm\"");
        assert_eq!(serde_json::from_str::<StorageTier>("\"cold\"").unwrap(), StorageTier::Cold);
    }
}
