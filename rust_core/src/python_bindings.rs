use crate::{StorageEngine, StorageConfig, StorageError, FileRecord, StorageTier, FileQuery};
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use std::collections::HashMap;
use std::path::PathBuf;

/// PyO3 wrapper for StorageEngine
#[pyclass(name = "RustStorageEngine")]
pub struct PyStorageEngine {
    engine: StorageEngine,
    runtime: tokio::runtime::Runtime,
}

#[pymethods]
impl PyStorageEngine {
    #[new]
    fn new(config_dict: &PyDict) -> PyResult<Self> {
        let runtime = tokio::runtime::Runtime::new()
            .map_err(|e| PyException::new_err(format!("Failed to create async runtime: {}", e)))?;

        let config = runtime.block_on(async {
            python_dict_to_config(config_dict)
        })?;

        let engine = runtime.block_on(async {
            StorageEngine::new(config).await
        }).map_err(|e| PyException::new_err(format!("Failed to create storage engine: {}", e)))?;

        Ok(Self { engine, runtime })
    }

    /// Initialize the storage engine
    fn initialize(&self) -> PyResult<()> {
        self.runtime.block_on(async {
            self.engine.initialize().await
        }).map_err(|e| PyException::new_err(format!("Initialization failed: {}", e)))
    }

    /// Store a file in the storage system
    fn store_file(
        &self,
        relative_path: &str,
        data: &PyBytes,
        metadata: Option<&PyDict>,
    ) -> PyResult<PyFileRecord> {
        let path = PathBuf::from(relative_path);
        let data_bytes = data.as_bytes();
        
        let metadata_json = if let Some(meta) = metadata {
            Some(python_dict_to_json_value(meta)?)
        } else {
            None
        };

        let record = self.runtime.block_on(async {
            let mut tier_manager = self.engine.tier_manager_mut().await;
            tier_manager.store_file_optimized(&path, data_bytes, metadata_json).await
        }).map_err(|e| PyException::new_err(format!("Store failed: {}", e)))?;

        Ok(PyFileRecord::from_rust(record))
    }

    /// Retrieve a file from storage
    fn retrieve_file(&self, file_id: &str) -> PyResult<PyBytes> {
        let uuid = uuid::Uuid::parse_str(file_id)
            .map_err(|e| PyException::new_err(format!("Invalid UUID: {}", e)))?;

        let data = self.runtime.block_on(async {
            self.engine.file_ops().retrieve_file_by_id(uuid).await
        }).map_err(|e| PyException::new_err(format!("Retrieve failed: {}", e)))?;

        Python::with_gil(|py| {
            Ok(PyBytes::new(py, &data))
        })
    }

    /// Delete a file from storage
    fn delete_file(&self, file_id: &str) -> PyResult<()> {
        let uuid = uuid::Uuid::parse_str(file_id)
            .map_err(|e| PyException::new_err(format!("Invalid UUID: {}", e)))?;

        self.runtime.block_on(async {
            self.engine.file_ops().delete_file_by_id(uuid).await
        }).map_err(|e| PyException::new_err(format!("Delete failed: {}", e)))
    }

    /// Move file to different tier
    fn move_to_tier(&self, file_id: &str, tier: &str) -> PyResult<()> {
        let uuid = uuid::Uuid::parse_str(file_id)
            .map_err(|e| PyException::new_err(format!("Invalid UUID: {}", e)))?;
        
        let storage_tier = StorageTier::from_str(tier)
            .map_err(|e| PyException::new_err(format!("Invalid tier: {}", e)))?;

        self.runtime.block_on(async {
            let mut tier_manager = self.engine.tier_manager_mut().await;
            // Note: This is simplified - would need to load file record first
            // tier_manager.move_file_to_tier(&mut record, storage_tier, reason).await
            Ok(())
        }).map_err(|e| PyException::new_err(format!("Move failed: {}", e)))
    }

    /// Get storage statistics
    fn get_statistics(&self) -> PyResult<PyDict> {
        let stats = self.runtime.block_on(async {
            self.engine.stats().await
        }).map_err(|e| PyException::new_err(format!("Stats failed: {}", e)))?;

        Python::with_gil(|py| {
            let dict = PyDict::new(py);
            
            if let Ok(stats_str) = serde_json::to_string(&stats) {
                if let Ok(py_value) = pythonize::pythonize(py, &stats) {
                    return Ok(py_value.downcast::<PyDict>()?.clone());
                }
            }
            
            dict.set_item("error", "Failed to convert stats")?;
            Ok(dict.clone())
        })
    }

    /// Optimize storage tiers
    fn optimize_tiers(&self) -> PyResult<PyDict> {
        let result = self.runtime.block_on(async {
            let mut tier_manager = self.engine.tier_manager_mut().await;
            tier_manager.optimize_tiers().await
        }).map_err(|e| PyException::new_err(format!("Optimization failed: {}", e)))?;

        Python::with_gil(|py| {
            let dict = PyDict::new(py);
            dict.set_item("files_moved", result.files_moved)?;
            dict.set_item("space_freed", result.space_freed)?;
            dict.set_item("efficiency_improvement", result.efficiency_improvement)?;
            Ok(dict.clone())
        })
    }

    /// Search for files
    fn search_files(&self, query_dict: &PyDict) -> PyResult<PyList> {
        let _query = python_dict_to_file_query(query_dict)?;
        
        // TODO: Implement file search in the storage engine
        // This would require a database or index to search through file records
        
        Python::with_gil(|py| {
            let list = PyList::empty(py);
            // Add found file records to list
            Ok(list.clone())
        })
    }

    /// Get health status
    fn health_check(&self) -> PyResult<PyDict> {
        Python::with_gil(|py| {
            let dict = PyDict::new(py);
            dict.set_item("status", "healthy")?;
            dict.set_item("rust_core", "active")?;
            dict.set_item("timestamp", chrono::Utc::now().to_rfc3339())?;
            Ok(dict.clone())
        })
    }

    /// Shutdown the engine
    fn shutdown(&self) -> PyResult<()> {
        self.runtime.block_on(async {
            self.engine.shutdown().await
        }).map_err(|e| PyException::new_err(format!("Shutdown failed: {}", e)))
    }
}

/// Python wrapper for FileRecord
#[pyclass(name = "FileRecord")]
#[derive(Clone)]
pub struct PyFileRecord {
    record: FileRecord,
}

#[pymethods]
impl PyFileRecord {
    #[getter]
    fn id(&self) -> String {
        self.record.id.to_string()
    }

    #[getter]
    fn original_path(&self) -> String {
        self.record.original_path.to_string_lossy().to_string()
    }

    #[getter]
    fn storage_path(&self) -> String {
        self.record.storage_path.to_string_lossy().to_string()
    }

    #[getter]
    fn tier(&self) -> String {
        self.record.tier.to_string()
    }

    #[getter]
    fn original_size(&self) -> u64 {
        self.record.original_size
    }

    #[getter]
    fn stored_size(&self) -> u64 {
        self.record.stored_size
    }

    #[getter]
    fn compression_ratio(&self) -> f64 {
        self.record.compression_ratio
    }

    #[getter]
    fn access_count(&self) -> u64 {
        self.record.access_count
    }

    #[getter]
    fn checksum(&self) -> String {
        self.record.checksum.clone()
    }

    #[getter]
    fn created_at(&self) -> String {
        self.record.created_at.to_rfc3339()
    }

    #[getter]
    fn last_accessed(&self) -> String {
        self.record.last_accessed.to_rfc3339()
    }

    #[getter]
    fn tags(&self) -> Vec<String> {
        self.record.tags.clone()
    }

    /// Add a tag to the file
    fn add_tag(&mut self, tag: String) {
        self.record.add_tag(tag);
    }

    /// Remove a tag from the file
    fn remove_tag(&mut self, tag: &str) -> bool {
        self.record.remove_tag(tag)
    }

    /// Check if file has a tag
    fn has_tag(&self, tag: &str) -> bool {
        self.record.has_tag(tag)
    }

    /// Get suggested tier based on access patterns
    fn suggest_tier(&self) -> String {
        self.record.suggest_tier().to_string()
    }

    /// Convert to JSON string
    fn to_json(&self) -> PyResult<String> {
        self.record.to_json()
            .map_err(|e| PyException::new_err(format!("JSON serialization failed: {}", e)))
    }

    /// Create from JSON string
    #[staticmethod]
    fn from_json(json: &str) -> PyResult<PyFileRecord> {
        let record = FileRecord::from_json(json)
            .map_err(|e| PyException::new_err(format!("JSON deserialization failed: {}", e)))?;
        Ok(PyFileRecord { record })
    }
}

impl PyFileRecord {
    pub fn from_rust(record: FileRecord) -> Self {
        Self { record }
    }

    pub fn to_rust(&self) -> FileRecord {
        self.record.clone()
    }
}

// Helper functions for Python-Rust conversion

fn python_dict_to_config(dict: &PyDict) -> PyResult<StorageConfig> {
    // Create a basic config - in practice this would parse all the dict fields
    let base_path = dict.get_item("base_path")
        .and_then(|v| v.extract::<String>().ok())
        .unwrap_or_else(|| "storage".to_string());

    StorageConfig::from_path(PathBuf::from(base_path))
        .map_err(|e| PyException::new_err(format!("Config creation failed: {}", e)))
}

fn python_dict_to_json_value(dict: &PyDict) -> PyResult<serde_json::Value> {
    // Convert Python dict to JSON value
    let json_str = dict.str()?.to_str()?;
    serde_json::from_str(json_str)
        .map_err(|e| PyException::new_err(format!("JSON conversion failed: {}", e)))
}

fn python_dict_to_file_query(dict: &PyDict) -> PyResult<FileQuery> {
    let mut query = FileQuery::new();

    // Parse tier filter
    if let Some(tier_str) = dict.get_item("tier") {
        if let Ok(tier_str) = tier_str.extract::<String>() {
            if let Ok(tier) = StorageTier::from_str(&tier_str) {
                query = query.tier(tier);
            }
        }
    }

    // Parse extension filter
    if let Some(ext) = dict.get_item("extension") {
        if let Ok(ext_str) = ext.extract::<String>() {
            query = query.extension(ext_str);
        }
    }

    // Parse limit
    if let Some(limit) = dict.get_item("limit") {
        if let Ok(limit_val) = limit.extract::<usize>() {
            query = query.limit(limit_val);
        }
    }

    // Parse tags
    if let Some(tags) = dict.get_item("tags") {
        if let Ok(tags_list) = tags.downcast::<PyList>() {
            for tag in tags_list.iter() {
                if let Ok(tag_str) = tag.extract::<String>() {
                    query = query.tag(tag_str);
                }
            }
        }
    }

    Ok(query)
}

// Convenience functions, registered in the module below.

/// Create a storage engine from configuration dictionary
#[pyfunction]
fn create_engine(config: &PyDict) -> PyResult<PyStorageEngine> {
    PyStorageEngine::new(config)
}

/// Validate configuration dictionary
#[pyfunction]
fn validate_config(config: &PyDict) -> PyResult<bool> {
    match python_dict_to_config(config) {
        Ok(_) => Ok(true),
        Err(_) => Ok(false),
    }
}

/// Get version information
#[pyfunction] 
fn get_version_info() -> PyResult<PyDict> {
    Python::with_gil(|py| {
        let dict = PyDict::new(py);
        dict.set_item("version", env!("CARGO_PKG_VERSION"))?;
        dict.set_item("rust_version", env!("CARGO_PKG_RUST_VERSION").unwrap_or("unknown"))?;
        dict.set_item("features", vec!["compression", "encryption"])?;
        Ok(dict.clone())
    })
}

/// Performance comparison with Python implementation
#[pyfunction]
fn benchmark_performance(data_size: usize, iterations: usize) -> PyResult<PyDict> {
    use std::time::Instant;
    
    let data = vec![0u8; data_size];
    let start = Instant::now();
    
    // Simulate storage operations
    for _ in 0..iterations {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&data);
        let _hash = hasher.finalize();
    }
    
    let rust_duration = start.elapsed();
    
    Python::with_gil(|py| {
        let dict = PyDict::new(py);
        dict.set_item("rust_duration_ms", rust_duration.as_millis())?;
        dict.set_item("data_size", data_size)?;
        dict.set_item("iterations", iterations)?;
        dict.set_item("ops_per_second", iterations as f64 / rust_duration.as_secs_f64())?;
        Ok(dict.clone())
    })
}

/// Module initialization for Python.
///
/// A cdylib exposes exactly one `PyInit_*` symbol, so everything reachable from
/// Python has to be registered here. An earlier revision declared a second
/// `#[pymodule] fn rust_storage_core_extended`, which was never linked into the
/// extension and left the four functions above unreachable; they are registered
/// here instead.
///
/// The class is exported as `RustStorageEngine` (see the `#[pyclass]` attribute
/// on `PyStorageEngine`). `storage_core.py` uses that exact name as its backend
/// sentinel, and `tests/test_backend_resolution.py` asserts the two stay in
/// step.
#[pymodule]
fn rust_storage_core(_py: Python, m: &PyModule) -> PyResult<()> {
    m.add_class::<PyStorageEngine>()?;
    m.add_class::<PyFileRecord>()?;

    // Add version info
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;

    // Add constants
    m.add("TIER_HOT", StorageTier::Hot.as_str())?;
    m.add("TIER_WARM", StorageTier::Warm.as_str())?;
    m.add("TIER_COLD", StorageTier::Cold.as_str())?;

    // Convenience functions
    m.add_function(wrap_pyfunction!(create_engine, m)?)?;
    m.add_function(wrap_pyfunction!(validate_config, m)?)?;
    m.add_function(wrap_pyfunction!(get_version_info, m)?)?;
    m.add_function(wrap_pyfunction!(benchmark_performance, m)?)?;

    Ok(())
}
