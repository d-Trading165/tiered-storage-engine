"""Tests for backend selection in ``storage_core``.

These run with or without the Rust extension built. The source-level checks
compare the Python sentinel against the ``#[pyclass]`` the Rust bindings export,
and the config mapping against the keys the PyO3 constructor reads -- the seams
that silently rot when only one side is edited, and where the class-name
mismatch that once made the Rust backend unreachable lived. They need no
toolchain, so they still guard the seam on a machine that cannot build Rust.

When the extension *is* built, ``tests/test_backend_parity.py`` executes the
Rust branch for real and compares it with the Python engine.

The rest of the file covers backend resolution at runtime and the memoisation
rule on the module-level engine.
"""

import json
import re
from pathlib import Path

import pytest

import storage_core

BINDINGS = (
    Path(__file__).resolve().parents[1] / "rust_core" / "src" / "python_bindings.rs"
)


def _strip_comments(source: str) -> str:
    """Drop ``//`` and ``///`` comments so prose cannot match a code pattern.

    Without this, a doc comment that merely *mentions* an attribute reads as a
    declaration of it. There are no block comments or ``//``-bearing string
    literals in this file; line comments are all that need handling.
    """
    lines = []
    for line in source.splitlines():
        stripped = line.strip()
        if stripped.startswith("//"):
            continue
        lines.append(line.split("//")[0] if "//" in line else line)
    return "\n".join(lines)


@pytest.fixture(scope="module")
def bindings_source() -> str:
    """The Rust bindings with comments removed -- code only."""
    assert BINDINGS.exists(), f"Rust bindings not found at {BINDINGS}"
    return _strip_comments(BINDINGS.read_text(encoding="utf-8"))


# --- the Python/Rust seam, checked at the source level -------------------------


def test_sentinel_matches_the_class_the_rust_bindings_export(bindings_source):
    """``_rust_available`` keys off a name the extension really registers."""
    match = re.search(
        r'#\[pyclass\([^)]*\bname\s*=\s*"([^"]+)"[^)]*\)\]\s*pub struct PyStorageEngine',
        bindings_source,
    )
    assert match, "Could not find the #[pyclass] attribute on PyStorageEngine"

    assert match.group(1) == storage_core.RUST_ENGINE_ATTR


def test_the_engine_class_is_registered_in_the_module(bindings_source):
    """Exporting the class is not enough -- it has to be added to the module."""
    assert "m.add_class::<PyStorageEngine>()" in bindings_source


def test_the_bindings_declare_exactly_one_pymodule(bindings_source):
    """A cdylib exposes one PyInit_* symbol; a second #[pymodule] is dead code."""
    modules = re.findall(r"#\[pymodule\]\s*(?:pub\s+)?fn\s+(\w+)", bindings_source)

    assert modules == ["rust_storage_core"]


def test_every_pyfunction_is_registered(bindings_source):
    """No #[pyfunction] is left unreachable from Python."""
    declared = set(re.findall(r"#\[pyfunction\]\s*(?:pub\s+)?fn\s+(\w+)", bindings_source))
    registered = set(re.findall(r"wrap_pyfunction!\((\w+)", bindings_source))

    assert declared == registered


def test_the_module_name_is_the_one_storage_core_imports(bindings_source):
    """The extension must publish itself as ``rust_storage_core`` to be found."""
    assert re.search(r"#\[pymodule\]\s*fn\s+rust_storage_core\b", bindings_source)


def test_config_dict_supplies_the_keys_the_rust_constructor_reads(bindings_source):
    """``_config_dict`` produces the mapping ``python_dict_to_config`` consumes."""
    body = re.search(
        r"fn python_dict_to_config\(.*?\n\}", bindings_source, re.DOTALL
    )
    assert body, "Could not find python_dict_to_config in the bindings"

    keys_read = set(re.findall(r'dict\.get_item\("([^"]+)"\)', body.group(0)))
    assert keys_read, "Expected python_dict_to_config to read at least one key"

    produced = storage_core._config_dict(None)
    assert keys_read <= set(produced)


def test_the_rust_constructor_takes_a_dict_not_a_path(bindings_source):
    """``#[new]`` accepts a dict, so the facade must not pass a path string."""
    assert re.search(
        r"#\[new\]\s*fn new\(\s*config_dict:\s*&(?:Bound<'_,\s*)?PyDict",
        bindings_source,
    )


def test_the_python_module_does_not_answer_to_the_rust_sentinel():
    """The sentinel only discriminates if the fallback lacks that attribute."""
    module = storage_core._python_backend_module()

    assert hasattr(module, storage_core.PYTHON_ENGINE_ATTR)
    assert not hasattr(module, storage_core.RUST_ENGINE_ATTR)


# --- config translation --------------------------------------------------------


def test_config_dict_reads_base_path_from_the_config_file(storage_config):
    config = storage_core._config_dict(str(storage_config))

    expected = json.loads(storage_config.read_text(encoding="utf-8"))["base_path"]
    assert config["base_path"] == expected


def test_config_dict_falls_back_to_defaults_for_a_missing_file(tmp_path):
    config = storage_core._config_dict(str(tmp_path / "nope.json"))

    assert config["base_path"] == "./storage"


def test_config_dict_survives_an_unreadable_config(tmp_path):
    broken = tmp_path / "broken.json"
    broken.write_text("{not json", encoding="utf-8")

    assert storage_core._config_dict(str(broken))["base_path"] == "./storage"


# --- backend resolution at runtime ---------------------------------------------


def test_active_backend_is_one_of_the_two_known_names():
    assert storage_core.active_backend() in {"rust", "python"}


def test_active_backend_agrees_with_the_sentinel():
    expected = "rust" if storage_core._rust_available else "python"

    assert storage_core.active_backend() == expected


def test_engine_reports_the_backend_it_actually_built(storage_config):
    engine = storage_core.StorageEngine(str(storage_config))

    assert engine.backend == ("rust" if engine.is_rust else "python")
    assert engine.get_performance_info()["backend"] == engine.backend


# --- memoisation on the public facade ------------------------------------------


@pytest.fixture
def clean_global_engine():
    """Isolate the module-level engine so these tests do not leak into others."""
    saved = (storage_core._global_engine, storage_core._global_engine_config)
    storage_core._global_engine = None
    storage_core._global_engine_config = None
    yield
    storage_core._global_engine, storage_core._global_engine_config = saved


def _write_config(path: Path, base: Path) -> Path:
    path.write_text(json.dumps({"base_path": str(base)}), encoding="utf-8")
    return path


def test_repeated_calls_with_the_same_config_reuse_one_engine(
    clean_global_engine, storage_config
):
    first = storage_core.get_storage_engine(str(storage_config))
    second = storage_core.get_storage_engine(str(storage_config))

    assert first is second


def test_a_different_config_path_rebuilds_the_engine(clean_global_engine, tmp_path):
    one = _write_config(tmp_path / "one.json", tmp_path / "store_one")
    two = _write_config(tmp_path / "two.json", tmp_path / "store_two")

    first = storage_core.get_storage_engine(str(one))
    second = storage_core.get_storage_engine(str(two))

    assert first is not second
    assert second.config_path == str(two)


def test_a_rebuilt_engine_is_rooted_in_the_requested_directory(
    clean_global_engine, tmp_path
):
    """The bug this guards: a memoised engine rooted in the wrong directory."""
    one = _write_config(tmp_path / "one.json", tmp_path / "store_one")
    two = _write_config(tmp_path / "two.json", tmp_path / "store_two")

    storage_core.get_storage_engine(str(one))
    second = storage_core.get_storage_engine(str(two))

    record = second.store_file("probe.json", b"payload bytes" * 100)

    assert str(tmp_path / "store_two") in record["storage_path"]
    assert str(tmp_path / "store_one") not in record["storage_path"]


def test_force_reload_rebuilds_even_for_the_same_config(
    clean_global_engine, storage_config
):
    first = storage_core.get_storage_engine(str(storage_config))
    second = storage_core.get_storage_engine(str(storage_config), force_reload=True)

    assert first is not second


def test_the_memoisation_key_tracks_the_config_it_was_built_with(
    clean_global_engine, tmp_path
):
    one = _write_config(tmp_path / "one.json", tmp_path / "store_one")
    two = _write_config(tmp_path / "two.json", tmp_path / "store_two")

    storage_core.get_storage_engine(str(one))
    assert storage_core._global_engine_config == str(one)

    storage_core.get_storage_engine(str(two))
    assert storage_core._global_engine_config == str(two)


def test_the_two_engine_layers_memoise_on_the_same_rule(clean_global_engine, tmp_path):
    """The facade and the Python backend agree, so neither is the odd one out."""
    rust_storage_core = storage_core._python_backend_module()

    one = _write_config(tmp_path / "one.json", tmp_path / "store_one")
    two = _write_config(tmp_path / "two.json", tmp_path / "store_two")

    saved = (
        rust_storage_core._storage_instance,
        rust_storage_core._storage_instance_config,
    )
    rust_storage_core._storage_instance = None
    rust_storage_core._storage_instance_config = None
    try:
        assert storage_core.get_storage_engine(str(one)) is not (
            storage_core.get_storage_engine(str(two))
        )
        assert rust_storage_core.get_storage_engine(str(one)) is not (
            rust_storage_core.get_storage_engine(str(two))
        )
    finally:
        (
            rust_storage_core._storage_instance,
            rust_storage_core._storage_instance_config,
        ) = saved
