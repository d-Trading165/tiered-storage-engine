//! PyO3 bindings: the compiled `rust_storage_core` extension module.
//!
//! The Python side (`storage_core.py`) drives this through the same calls it
//! makes on the pure-Python engine, so every method here mirrors one on
//! `RustStorageCore` in `rust_storage_core.py`, returns the same shapes (records
//! as plain dicts with the same keys, `None` for an unknown ID, `bool` from
//! delete) and raises `ValueError` where the Python engine does.
//!
//! Every call that touches the disk releases the GIL while it runs.

use crate::{FileQuery, FileRecord, StorageConfig, StorageEngine, StorageError, StorageTier};
use pyo3::exceptions::{PyException, PyFileNotFoundError, PyOSError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use std::path::PathBuf;

/// Map an engine error onto the nearest Python exception type.
fn to_py_err(err: StorageError) -> PyErr {
    match err {
        StorageError::Tier(msg) => PyValueError::new_err(msg),
        StorageError::InvalidFormat(msg) => PyValueError::new_err(msg),
        StorageError::FileNotFound(msg) => PyFileNotFoundError::new_err(msg),
        StorageError::Io(e) => PyOSError::new_err(e.to_string()),
        other => PyException::new_err(other.to_string()),
    }
}

/// `None` for anything that is not a UUID: no object can have that ID, and the
/// Python engine answers an unknown ID with `None` rather than an exception.
fn parse_id(file_id: &str) -> Option<uuid::Uuid> {
    uuid::Uuid::parse_str(file_id).ok()
}

/// A record as a plain dict, with the keys the Python engine's records have.
fn record_to_py<'py>(py: Python<'py>, record: &FileRecord) -> PyResult<Bound<'py, PyAny>> {
    pythonize::pythonize(py, record).map_err(|e| PyException::new_err(e.to_string()))
}

/// PyO3 wrapper for StorageEngine
#[pyclass(name = "RustStorageEngine", module = "rust_storage_core")]
pub struct PyStorageEngine {
    engine: StorageEngine,
    runtime: tokio::runtime::Runtime,
}

#[pymethods]
impl PyStorageEngine {
    #[new]
    fn new(config_dict: &Bound<'_, PyDict>) -> PyResult<Self> {
        let config = python_dict_to_config(config_dict)?;

        let runtime = tokio::runtime::Runtime::new()
            .map_err(|e| PyException::new_err(format!("Failed to create async runtime: {}", e)))?;

        // Construct and initialise in one step: initialise creates the tier and
        // metadata directories and reads the tiers' current usage, which the
        // capacity checks on every store depend on.
        let engine = config_dict.py().detach(|| {
            runtime.block_on(async {
                let engine = StorageEngine::new(config).await?;
                engine.initialize().await?;
                Ok::<_, StorageError>(engine)
            })
        });
        let engine = engine.map_err(to_py_err)?;

        Ok(Self { engine, runtime })
    }

    /// Re-run initialisation (directories, tier usage). The constructor already
    /// does this; calling it again is harmless.
    fn initialize(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.runtime.block_on(self.engine.initialize()))
            .map_err(to_py_err)
    }

    /// Store `data` under `relative_path`; returns the new record as a dict.
    #[pyo3(signature = (relative_path, data, metadata=None))]
    fn store_file<'py>(
        &self,
        py: Python<'py>,
        relative_path: &str,
        data: &[u8],
        metadata: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let path = PathBuf::from(relative_path);
        let metadata_json: Option<serde_json::Value> = match metadata {
            Some(meta) => Some(
                pythonize::depythonize(meta.as_any())
                    .map_err(|e| PyValueError::new_err(format!("metadata is not JSON-like: {}", e)))?,
            ),
            None => None,
        };

        let record = py
            .detach(|| {
                self.runtime.block_on(async {
                    let mut tier_manager = self.engine.tier_manager_mut().await;
                    tier_manager.store_file_optimized(&path, data, metadata_json).await
                })
            })
            .map_err(to_py_err)?;

        record_to_py(py, &record)
    }

    /// The stored bytes for `file_id`, or `None` if there is no such object.
    /// The checksum is verified on every read.
    fn retrieve_file<'py>(&self, py: Python<'py>, file_id: &str) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let Some(id) = parse_id(file_id) else {
            return Ok(None);
        };

        let data = py
            .detach(|| self.runtime.block_on(self.engine.file_ops().retrieve_file_by_id(id)))
            .map_err(to_py_err)?;

        Ok(data.map(|bytes| PyBytes::new(py, &bytes)))
    }

    /// The record for `file_id` as a dict, or `None`.
    fn get_file_info<'py>(&self, py: Python<'py>, file_id: &str) -> PyResult<Option<Bound<'py, PyAny>>> {
        let Some(id) = parse_id(file_id) else {
            return Ok(None);
        };

        let record = py
            .detach(|| self.runtime.block_on(self.engine.file_ops().load_record(id)))
            .map_err(to_py_err)?;

        record.map(|r| record_to_py(py, &r)).transpose()
    }

    /// Records, newest first, optionally only one tier, optionally capped.
    #[pyo3(signature = (tier=None, limit=None))]
    fn list_files<'py>(
        &self,
        py: Python<'py>,
        tier: Option<&str>,
        limit: Option<usize>,
    ) -> PyResult<Bound<'py, PyList>> {
        let tier = tier
            .map(StorageTier::from_str)
            .transpose()
            .map_err(PyValueError::new_err)?;

        let mut records = py
            .detach(|| self.runtime.block_on(self.engine.file_ops().list_records()))
            .map_err(to_py_err)?;

        if let Some(tier) = tier {
            records.retain(|r| r.tier == tier);
        }
        records.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        // `limit=0` means "no limit", as it does in the Python engine.
        if let Some(limit) = limit.filter(|&n| n > 0) {
            records.truncate(limit);
        }

        let list = PyList::empty(py);
        for record in &records {
            list.append(record_to_py(py, record)?)?;
        }
        Ok(list)
    }

    /// Delete an object and its record. `False` if there was no such object.
    fn delete_file(&self, py: Python<'_>, file_id: &str) -> PyResult<bool> {
        let Some(id) = parse_id(file_id) else {
            return Ok(false);
        };

        py.detach(|| self.runtime.block_on(self.engine.file_ops().delete_file_by_id(id)))
            .map_err(to_py_err)
    }

    /// Move an object to another tier. `False` if there was no such object.
    fn move_to_tier(&self, py: Python<'_>, file_id: &str, tier: &str) -> PyResult<bool> {
        let target = StorageTier::from_str(tier).map_err(PyValueError::new_err)?;
        let Some(id) = parse_id(file_id) else {
            return Ok(false);
        };

        py.detach(|| {
            self.runtime.block_on(async {
                let file_ops = self.engine.file_ops();
                let Some(mut record) = file_ops.load_record(id).await? else {
                    return Ok(false);
                };
                file_ops.move_to_tier(&mut record, target).await?;
                file_ops.save_record(&record).await?;
                Ok(true)
            })
        })
        .map_err(to_py_err)
    }

    /// Counts and byte totals per tier, in the Python engine's shape.
    fn get_statistics<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let stats = py
            .detach(|| self.runtime.block_on(self.engine.file_ops().record_statistics()))
            .map_err(to_py_err)?;

        pythonize::pythonize(py, &stats).map_err(|e| PyException::new_err(e.to_string()))
    }

    /// Re-place objects by access history (the Python engine's rule), then run
    /// the tier manager's capacity pass.
    fn optimize_tiers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let (moved_by_access, capacity) = py
            .detach(|| {
                self.runtime.block_on(async {
                    let moved = self.engine.file_ops().optimize_tiers_by_access().await?;
                    let mut tier_manager = self.engine.tier_manager_mut().await;
                    let capacity = tier_manager.optimize_tiers().await?;
                    Ok::<_, StorageError>((moved, capacity))
                })
            })
            .map_err(to_py_err)?;

        let dict = PyDict::new(py);
        dict.set_item("files_moved", moved_by_access + capacity.files_moved)?;
        dict.set_item("space_freed", capacity.space_freed)?;
        dict.set_item("optimization_complete", true)?;
        Ok(dict)
    }

    /// Records matching a query dict (`tier`, `extension`, `tags`, `limit`).
    fn search_files<'py>(&self, py: Python<'py>, query_dict: &Bound<'py, PyDict>) -> PyResult<Bound<'py, PyList>> {
        let query = python_dict_to_file_query(query_dict)?;

        let records = py
            .detach(|| self.runtime.block_on(self.engine.file_ops().list_records()))
            .map_err(to_py_err)?;

        let list = PyList::empty(py);
        for record in records.iter().filter(|r| query.matches(r)).take(query.limit.unwrap_or(usize::MAX)) {
            list.append(record_to_py(py, record)?)?;
        }
        Ok(list)
    }

    /// Liveness information.
    fn health_check<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let dict = PyDict::new(py);
        dict.set_item("status", "healthy")?;
        dict.set_item("rust_core", "active")?;
        dict.set_item("timestamp", chrono::Utc::now().to_rfc3339())?;
        Ok(dict)
    }

    /// Shutdown the engine
    fn shutdown(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.runtime.block_on(self.engine.shutdown()))
            .map_err(to_py_err)
    }
}

/// Python wrapper for FileRecord
#[pyclass(name = "FileRecord", module = "rust_storage_core")]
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

    /// The record as a plain dict
    fn to_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        record_to_py(py, &self.record)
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
            .map_err(|e| PyValueError::new_err(format!("JSON deserialization failed: {}", e)))?;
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

/// Build the engine config from the dict `storage_core._config_dict` produces.
/// Only `base_path` is read; everything else takes the Rust defaults, with all
/// on-disk locations rooted under `base_path`.
fn python_dict_to_config(dict: &Bound<'_, PyDict>) -> PyResult<StorageConfig> {
    let base_path = match dict.get_item("base_path")? {
        Some(value) => value.extract::<String>()?,
        None => "storage".to_string(),
    };

    StorageConfig::from_path(PathBuf::from(base_path))
        .map_err(|e| PyValueError::new_err(format!("Config creation failed: {}", e)))
}

fn python_dict_to_file_query(dict: &Bound<'_, PyDict>) -> PyResult<FileQuery> {
    let mut query = FileQuery::new();

    // Parse tier filter
    if let Some(tier_str) = dict.get_item("tier")? {
        let tier_str: String = tier_str.extract()?;
        let tier = StorageTier::from_str(&tier_str).map_err(PyValueError::new_err)?;
        query = query.tier(tier);
    }

    // Parse extension filter
    if let Some(ext) = dict.get_item("extension")? {
        query = query.extension(ext.extract::<String>()?);
    }

    // Parse limit
    if let Some(limit) = dict.get_item("limit")? {
        query = query.limit(limit.extract::<usize>()?);
    }

    // Parse tags
    if let Some(tags) = dict.get_item("tags")? {
        for tag in tags.extract::<Vec<String>>()? {
            query = query.tag(tag);
        }
    }

    Ok(query)
}

// Convenience functions, registered in the module below.

/// Create a storage engine from configuration dictionary
#[pyfunction]
fn create_engine(config: &Bound<'_, PyDict>) -> PyResult<PyStorageEngine> {
    PyStorageEngine::new(config)
}

/// Validate configuration dictionary
#[pyfunction]
fn validate_config(config: &Bound<'_, PyDict>) -> PyResult<bool> {
    Ok(python_dict_to_config(config).is_ok())
}

/// Get version information
#[pyfunction]
fn get_version_info(py: Python<'_>) -> PyResult<Bound<'_, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("version", env!("CARGO_PKG_VERSION"))?;
    dict.set_item("minimum_rust_version", env!("CARGO_PKG_RUST_VERSION"))?;
    dict.set_item("checksum", "blake3")?;
    dict.set_item("compression", "zstd")?;
    Ok(dict)
}

/// Module initialization for Python.
///
/// A cdylib exposes exactly one `PyInit_*` symbol, so everything reachable from
/// Python has to be registered here. An earlier revision declared a second
/// `#[pymodule] fn rust_storage_core_extended`, which was never linked into the
/// extension and left its functions unreachable; they are registered here
/// instead. A `benchmark_performance` function that hashed a buffer of zeros
/// and called the result a comparison with Python has been removed: the real
/// comparison is `benchmarks/compare_backends.py`.
///
/// The class is exported as `RustStorageEngine` (see the `#[pyclass]` attribute
/// on `PyStorageEngine`). `storage_core.py` uses that exact name as its backend
/// sentinel, and `tests/test_backend_resolution.py` asserts the two stay in
/// step.
#[pymodule]
fn rust_storage_core(m: &Bound<'_, PyModule>) -> PyResult<()> {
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

    Ok(())
}
