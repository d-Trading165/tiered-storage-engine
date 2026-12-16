"""
Storage Core Interface

Resolves a backend once at import time and presents one API over both:

* the compiled Rust extension (``rust_core/``, built with maturin), when it is
  importable, or
* the pure-Python implementation in ``rust_storage_core.py``.

Both are published under the module name ``rust_storage_core``; the compiled
extension shadows the ``.py`` module when installed. Import success alone cannot
distinguish them, so they are told apart by the engine class each one exposes:
the extension exports ``RustStorageEngine``, the ``.py`` module exports
``RustStorageCore``, and neither exports the other's name.

The extension is built in place, next to this file, by
``scripts/build_rust_extension.py``; that is what makes it shadow the ``.py``
module (an extension module wins over a source module in the same directory).

Which backend an engine uses is decided by ``backend=`` on ``StorageEngine``,
or the ``TIERED_STORAGE_BACKEND`` environment variable, or ``auto``:

* ``auto``   -- Rust if the extension is importable, else Python. If the Rust
  engine fails to construct, this falls back to Python with a warning.
* ``rust``   -- Rust or an exception. Never falls back.
* ``python`` -- the pure-Python engine, even when the extension is built.

``engine.backend`` always says which one an instance actually got.
``tests/test_backend_parity.py`` runs the same operations through both and
compares the results.
"""

import os

import json
import logging
from pathlib import Path
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

try:
    import rust_storage_core as rust_core
except ImportError:  # when this module is imported as part of a package
    from . import rust_storage_core as rust_core

#: Class the compiled extension registers, from
#: ``#[pyclass(name = "RustStorageEngine")]`` in rust_core/src/python_bindings.rs.
RUST_ENGINE_ATTR = "RustStorageEngine"

#: Class the pure-Python module in rust_storage_core.py defines.
PYTHON_ENGINE_ATTR = "RustStorageCore"

_rust_available = hasattr(rust_core, RUST_ENGINE_ATTR)

#: Environment variable that selects the backend when ``backend=`` is not given.
BACKEND_ENV_VAR = "TIERED_STORAGE_BACKEND"
BACKEND_CHOICES = ("auto", "rust", "python")
_backend = "rust" if _rust_available else "python"

if _rust_available:
    logger.info("Rust storage core loaded")
else:
    logger.info("Using Python storage core (Rust extension not built)")


# Populated lazily by _python_backend_module() only if the compiled extension
# shadows rust_storage_core.py and the Python fallback has to be loaded by path.
_python_module = None


def _python_backend_module():
    """Return the module that provides the pure-Python engine.

    Usually this is the module already imported as ``rust_core``. When the
    compiled extension shadows the ``.py`` file on ``sys.path`` that module has
    no ``RustStorageCore``, so the sibling source file is loaded directly under
    a private name -- otherwise the fallback would be unavailable in exactly the
    situation that needs it.
    """
    if hasattr(rust_core, PYTHON_ENGINE_ATTR):
        return rust_core

    global _python_module
    if _python_module is None:
        import importlib.util

        source = Path(__file__).with_name("rust_storage_core.py")
        spec = importlib.util.spec_from_file_location(
            "_tiered_storage_python_core", source
        )
        if spec is None or spec.loader is None:
            raise ImportError(f"Could not load the Python storage backend from {source}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        _python_module = module

    return _python_module


def _config_dict(config_path: Optional[str]) -> Dict[str, Any]:
    """Build the mapping the Rust constructor expects from a config file path.

    The PyO3 ``#[new] fn new(config_dict: &PyDict)`` takes a dict, not a path,
    and reads ``base_path`` out of it (see ``python_dict_to_config``). The Python
    backend takes the path and loads the same JSON itself, so this reads the file
    and hands the Rust side the shape its signature actually declares.
    """
    config: Dict[str, Any] = {"base_path": "./storage"}

    if config_path and Path(config_path).exists():
        try:
            with open(config_path, "r", encoding="utf-8") as handle:
                loaded = json.load(handle)
            if isinstance(loaded, dict):
                config.update(loaded)
            else:
                logger.warning(
                    "Storage config %s is not a JSON object; using defaults", config_path
                )
        except (OSError, ValueError) as exc:
            logger.warning("Could not read storage config %s: %s", config_path, exc)

    return config


def _requested_backend(backend: Optional[str]) -> str:
    """The backend asked for: the argument, else the environment, else auto."""
    choice = (backend or os.environ.get(BACKEND_ENV_VAR) or "auto").strip().lower()
    if choice not in BACKEND_CHOICES:
        raise ValueError(
            f"Unknown storage backend {choice!r}; expected one of {BACKEND_CHOICES}"
        )
    return choice


class StorageEngine:
    """
    Unified storage engine interface over the Rust and Python backends.

    ``backend`` is ``"auto"`` (default), ``"rust"`` or ``"python"``; see the
    module docstring. ``self.backend`` reports the one actually in use.
    """

    def __init__(self, config_path: Optional[str] = None, backend: Optional[str] = None):
        self.config_path = config_path
        self.requested_backend = _requested_backend(backend)

        if self.requested_backend == "rust" and not _rust_available:
            raise RuntimeError(
                "The Rust backend was requested but the rust_storage_core extension "
                "is not built; run scripts/build_rust_extension.py"
            )

        if self.requested_backend in ("auto", "rust") and _rust_available:
            try:
                # PyO3 exposes ``#[new]`` as the class constructor, so the engine
                # is built by calling the class with a config dict -- not via a
                # ``.new()`` classmethod, and not with a path string.
                self._engine = getattr(rust_core, RUST_ENGINE_ATTR)(
                    _config_dict(config_path)
                )
                self.is_rust = True
                self.backend = "rust"
                return
            except Exception as e:
                if self.requested_backend == "rust":
                    raise
                logger.warning(
                    "Failed to initialize Rust engine, falling back to Python: %s", e
                )

        # Constructed directly rather than via rust_core.get_storage_engine():
        # that helper memoises one engine per process and would hand back an
        # instance rooted at a different config_path than the caller asked for.
        self._engine = getattr(_python_backend_module(), PYTHON_ENGINE_ATTR)(config_path)
        self.is_rust = False
        self.backend = "python"

    def store_file(
        self, relative_path: str, data: bytes, metadata: Optional[Dict] = None
    ) -> Dict[str, Any]:
        """Store file with automatic optimization and tiering"""
        try:
            return self._engine.store_file(relative_path, data, metadata)
        except Exception as e:
            logger.error(f"Error storing file {relative_path}: {e}")
            raise

    def retrieve_file(self, file_id: str) -> Optional[bytes]:
        """Retrieve file by ID"""
        try:
            return self._engine.retrieve_file(file_id)
        except Exception as e:
            logger.error(f"Error retrieving file {file_id}: {e}")
            return None

    def list_files(
        self, tier: Optional[str] = None, limit: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        """List files with optional filtering"""
        try:
            return self._engine.list_files(tier, limit)
        except Exception as e:
            logger.error(f"Error listing files: {e}")
            return []

    def get_file_info(self, file_id: str) -> Optional[Dict[str, Any]]:
        """Get file information by ID"""
        try:
            return self._engine.get_file_info(file_id)
        except Exception as e:
            logger.error(f"Error getting file info for {file_id}: {e}")
            return None

    def delete_file(self, file_id: str) -> bool:
        """Delete file by ID"""
        try:
            return self._engine.delete_file(file_id)
        except Exception as e:
            logger.error(f"Error deleting file {file_id}: {e}")
            return False

    def get_statistics(self) -> Dict[str, Any]:
        """Get storage statistics"""
        try:
            stats = self._engine.get_statistics()
            # Add backend information
            stats["backend"] = self.backend
            stats["rust_enabled"] = self.is_rust
            return stats
        except Exception as e:
            logger.error(f"Error getting statistics: {e}")
            return {"error": str(e), "backend": self.backend}

    def get_performance_metrics(self) -> Dict[str, Any]:
        """Get performance metrics"""
        try:
            if hasattr(self._engine, 'get_performance_metrics'):
                return self._engine.get_performance_metrics()
            else:
                return {
                    "storage_engine": self.backend,
                    "rust_enabled": self.is_rust,
                    "performance_features": "basic"
                }
        except Exception as e:
            logger.error(f"Error getting performance metrics: {e}")
            return {"error": str(e)}

    def store_files_batch(self, files: List[tuple[str, bytes, Optional[Dict]]]) -> List[Dict[str, Any]]:
        """Store multiple files in batch for better performance"""
        try:
            if hasattr(self._engine, 'store_file_batch'):
                records = self._engine.store_file_batch(files)
                return [record.to_dict() if hasattr(record, 'to_dict') else record for record in records]
            else:
                # Fallback to individual storage
                results = []
                for relative_path, data, metadata in files:
                    record = self.store_file(relative_path, data, metadata)
                    results.append(record)
                return results
        except Exception as e:
            logger.error(f"Error in batch file storage: {e}")
            return []

    def optimize_storage(self) -> Dict[str, Any]:
        """Run storage optimization"""
        try:
            if hasattr(self._engine, 'optimize_storage'):
                return self._engine.optimize_storage()
            else:
                return {"message": "Optimization not available for this backend"}
        except Exception as e:
            logger.error(f"Error optimizing storage: {e}")
            return {
                "error": str(e),
                "backend": self.backend,
                "rust_enabled": self.is_rust,
            }

    def optimize_tiers(self) -> Dict[str, Any]:
        """Optimize storage tiers based on access patterns"""
        try:
            return self._engine.optimize_tiers()
        except Exception as e:
            logger.error(f"Error optimizing tiers: {e}")
            return {"error": str(e), "files_moved": 0}

    def get_performance_info(self) -> Dict[str, Any]:
        """Get performance information about the storage engine"""
        return {
            "backend": self.backend,
            "rust_enabled": self.is_rust,
            "rust_available": _rust_available,
            # What each backend's store/retrieve path actually does. No speed-up
            # figure is reported here; measured numbers live in docs/, produced
            # by benchmarks/compare_backends.py. Neither backend encrypts stored
            # objects: the Rust core has an AES-256-GCM module, but its store
            # path does not call it.
            "features": {
                "compression": True,
                "compression_codecs": (
                    ["zstd"] if self.is_rust else ["zlib", "lzma", "bz2"]
                ),
                "checksum": "blake3" if self.is_rust else "sha256",
                "checksum_verified_on_read": self.is_rust,
                "encryption_at_rest": False,
            },
        }


# Global storage engine instance, and the config_path it was built with.
_global_engine: Optional[StorageEngine] = None
_global_engine_config: Optional[str] = None


def get_storage_engine(
    config_path: Optional[str] = None, force_reload: bool = False
) -> StorageEngine:
    """
    Get or create the process-wide storage engine instance.

    The instance is rebuilt when called with a different ``config_path`` than the
    one it was created with, so a caller asking for a specific config never
    silently receives an engine rooted somewhere else. This mirrors
    ``rust_storage_core.get_storage_engine``; the two memoise on the same rule.

    Args:
        config_path: Path to configuration file
        force_reload: Rebuild the engine even if the config path is unchanged

    Returns:
        StorageEngine instance
    """
    global _global_engine, _global_engine_config

    if (
        _global_engine is None
        or force_reload
        or _global_engine_config != config_path
    ):
        _global_engine = StorageEngine(config_path)
        _global_engine_config = config_path
        logger.info(f"Storage engine initialized with {_global_engine.backend} backend")

    return _global_engine


# Convenience functions for direct access
def store_file(
    relative_path: str, data: bytes, metadata: Optional[Dict] = None
) -> Dict[str, Any]:
    """Store file using global storage engine"""
    return get_storage_engine().store_file(relative_path, data, metadata)


def retrieve_file(file_id: str) -> Optional[bytes]:
    """Retrieve file using global storage engine"""
    return get_storage_engine().retrieve_file(file_id)


def list_files(
    tier: Optional[str] = None, limit: Optional[int] = None
) -> List[Dict[str, Any]]:
    """List files using global storage engine"""
    return get_storage_engine().list_files(tier, limit)


def get_file_info(file_id: str) -> Optional[Dict[str, Any]]:
    """Get file info using global storage engine"""
    return get_storage_engine().get_file_info(file_id)


def delete_file(file_id: str) -> bool:
    """Delete file using global storage engine"""
    return get_storage_engine().delete_file(file_id)


def get_statistics() -> Dict[str, Any]:
    """Get statistics using global storage engine"""
    return get_storage_engine().get_statistics()


def optimize_tiers() -> Dict[str, Any]:
    """Optimize tiers using global storage engine"""
    return get_storage_engine().optimize_tiers()


def get_performance_info() -> Dict[str, Any]:
    """Get performance information"""
    return get_storage_engine().get_performance_info()


def is_rust_enabled() -> bool:
    """Check if Rust backend is available and active"""
    return get_storage_engine().is_rust


def active_backend() -> str:
    """Which backend was selected at import, without constructing an engine.

    This reflects the sentinel check only. An individual ``StorageEngine`` still
    falls back to the Python backend if the Rust engine fails to construct, so
    check ``engine.backend`` for what a given instance actually resolved to.
    """
    return _backend


# No engine is constructed at import time: creating one lays down tier
# directories on disk, which should be an explicit act by the caller.
