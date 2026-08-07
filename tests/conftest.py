"""Shared pytest fixtures.

Every fixture roots the storage engine inside pytest's ``tmp_path`` so tests
never touch a real storage directory and never leak state between runs.
"""

import json
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


@pytest.fixture
def storage_config(tmp_path: Path) -> Path:
    """Write an engine config pointing at a throwaway base path."""
    config = {
        "base_path": str(tmp_path / "storage"),
        "compression": {"enabled": True, "algorithm": "auto", "level": 6},
        "encryption": {"enabled": False},
    }
    config_path = tmp_path / "storage_config.json"
    config_path.write_text(json.dumps(config), encoding="utf-8")
    return config_path


@pytest.fixture
def engine(storage_config: Path):
    """A fresh ``RustStorageCore`` instance isolated in a temp directory.

    Constructed directly rather than through ``get_storage_engine`` because that
    helper memoises a process-wide singleton, which would bleed state across
    tests.
    """
    import rust_storage_core

    return rust_storage_core.RustStorageCore(str(storage_config))


@pytest.fixture
def sample_payload() -> bytes:
    """Compressible JSON-ish bytes, big enough that compression is measurable."""
    return json.dumps({"rows": [{"i": i, "label": "row"} for i in range(2000)]}).encode()
