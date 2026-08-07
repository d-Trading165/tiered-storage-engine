"""
Tiered Storage Engine

A hot/warm/cold object store with adaptive compression, a Rust core exposed to
Python through PyO3, and a FastAPI control plane.

Modules:
    storage_core                    Backend-agnostic engine facade
    rust_storage_core               Pure-Python engine (fallback / reference)
    adaptive_tier_management        ML-driven tier prediction and migration planning
    parallel_compression_optimizer  Concurrent codec trials and codec selection
    storage_manager                 Async, category-aware storage manager
    control_plane                   FastAPI HTTP layer
    monitoring                      Metrics collection and threshold alerts
"""

__version__ = "0.1.0"
