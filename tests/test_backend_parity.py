"""The same storage operations through both backends, results compared.

Every test here builds one engine on the compiled Rust extension and one on the
pure-Python engine, each in its own temporary directory, runs the same calls
through the public ``storage_core.StorageEngine`` facade, and compares what
comes back. Retrieved payloads are compared byte for byte, against each other
and against the original.

What is compared is the contract the two promise to share: the bytes, sizes,
tier placement, metadata, record shape, listing, statistics, access counting,
deletion and tier optimisation. What is deliberately *not* compared, because the
backends differ by design and the README says so: the codec (zstd in Rust;
zlib/lzma/bz2 in Python), hence ``stored_size`` and ``compression_algorithm``;
the checksum algorithm (BLAKE3 in Rust, SHA-256 in Python); and the on-disk file
name.

If the extension is not built, this module is skipped -- unless
``REQUIRE_RUST_BACKEND=1`` is set, in which case it fails instead, so a run that
is meant to exercise Rust cannot silently pass without it.
"""

import hashlib
import json
import os
import random
import re
import time
from pathlib import Path

import pytest

import storage_core

if not storage_core._rust_available:
    if os.environ.get("REQUIRE_RUST_BACKEND") == "1":
        raise RuntimeError(
            "REQUIRE_RUST_BACKEND=1 but the Rust extension is not importable; "
            "run scripts/build_rust_extension.py"
        )
    pytest.skip(
        "Rust extension not built (scripts/build_rust_extension.py)",
        allow_module_level=True,
    )

# Fields both backends must agree on for the same input.
SHARED_FIELDS = (
    "original_path",
    "original_size",
    "tier",
    "metadata",
    "is_encrypted",
    "access_count",
    "tags",
    "version",
)


def _payload(seed: int, size: int) -> bytes:
    return random.Random(seed).randbytes(size)


# (relative path, payload) pairs chosen to cover the edges: empty, one byte,
# either side of the Rust engine's 1 KiB compression threshold, incompressible
# random data, every byte value, highly compressible text, extensions that map
# to each tier, one the Rust engine never compresses (.png), and no extension.
CASES = {
    "empty": ("empty.bin", b""),
    "one-byte": ("one.txt", b"\x00"),
    "just-under-1KiB": ("small.json", b"a" * 1023),
    "exactly-1KiB": ("edge.csv", b"b" * 1024),
    "all-byte-values": ("bytes.bin", bytes(range(256)) * 64),
    "random-256KiB": ("noise.dat", _payload(1, 256 * 1024)),
    "random-png": ("photo.png", _payload(2, 50_000)),
    "archive": ("logs/old.tar.gz", _payload(3, 10_000)),
    "text-1MiB": (
        "trades/2026-08-07.json",
        json.dumps([{"i": i, "desk": "eq", "px": i * 0.25} for i in range(25_000)]).encode(),
    ),
    "no-extension": ("README", b"plain text with no extension\n" * 100),
    "nested-unicode-path": ("deep/ñame/файл.log", "line\n".encode() * 500),
}


def _config(tmp_path: Path, name: str) -> str:
    path = tmp_path / f"{name}.json"
    path.write_text(json.dumps({"base_path": str(tmp_path / name)}), encoding="utf-8")
    return str(path)


@pytest.fixture
def rust(tmp_path):
    engine = storage_core.StorageEngine(_config(tmp_path, "rust_store"), backend="rust")
    # Not a silent fallback: the instance is backed by the compiled class.
    assert engine.backend == "rust" and engine.is_rust
    assert type(engine._engine).__name__ == "RustStorageEngine"
    assert type(engine._engine).__module__ == "rust_storage_core"
    return engine


@pytest.fixture
def python(tmp_path):
    engine = storage_core.StorageEngine(_config(tmp_path, "python_store"), backend="python")
    assert engine.backend == "python" and not engine.is_rust
    assert type(engine._engine).__name__ == "RustStorageCore"
    return engine


@pytest.fixture
def both(rust, python):
    return {"rust": rust, "python": python}


# --- the extension is real ------------------------------------------------------


def test_the_rust_backend_is_the_compiled_extension():
    import rust_storage_core

    suffix = Path(rust_storage_core.__file__).suffix
    assert suffix in {".pyd", ".so"}, rust_storage_core.__file__
    assert storage_core.active_backend() == "rust"


def test_asking_for_rust_never_falls_back(tmp_path, monkeypatch):
    """With backend="rust", a construction failure raises instead of degrading."""

    def broken(_config):
        raise RuntimeError("simulated construction failure")

    monkeypatch.setattr(storage_core, "_config_dict", broken)

    with pytest.raises(RuntimeError, match="simulated"):
        storage_core.StorageEngine(None, backend="rust")

    # ...whereas auto mode still falls back, and says so on the instance.
    assert storage_core.StorageEngine(_config(tmp_path, "auto"), backend="auto").backend == "python"


def test_the_backend_can_be_chosen_from_the_environment(tmp_path, monkeypatch):
    monkeypatch.setenv(storage_core.BACKEND_ENV_VAR, "python")
    assert storage_core.StorageEngine(_config(tmp_path, "env")).backend == "python"

    monkeypatch.setenv(storage_core.BACKEND_ENV_VAR, "rust")
    assert storage_core.StorageEngine(_config(tmp_path, "env")).backend == "rust"

    monkeypatch.setenv(storage_core.BACKEND_ENV_VAR, "fortran")
    with pytest.raises(ValueError):
        storage_core.StorageEngine(_config(tmp_path, "env"))


# --- round trips, byte for byte -------------------------------------------------


@pytest.mark.parametrize("case", sorted(CASES))
def test_round_trip_is_byte_identical_across_backends(both, case):
    path, payload = CASES[case]

    out = {}
    for name, engine in both.items():
        record = engine.store_file(path, payload, {"case": case})
        out[name] = engine.retrieve_file(record["id"])

    assert out["rust"] == payload
    assert out["python"] == payload
    assert out["rust"] == out["python"]


@pytest.mark.parametrize("case", sorted(CASES))
def test_records_agree_on_the_shared_fields(both, case):
    path, payload = CASES[case]

    records = {name: e.store_file(path, payload, {"case": case}) for name, e in both.items()}

    for field in SHARED_FIELDS:
        assert records["rust"][field] == records["python"][field], field
    # Same record shape: neither backend has a key the other lacks.
    assert set(records["rust"]) == set(records["python"])


@pytest.mark.parametrize("case", sorted(CASES))
def test_each_backend_checksums_the_original_bytes(both, case):
    path, payload = CASES[case]

    py_record = both["python"].store_file(path, payload)
    rust_record = both["rust"].store_file(path, payload)

    assert py_record["checksum"] == hashlib.sha256(payload).hexdigest()
    # BLAKE3 is not in the standard library; check its form, and that it is
    # stable for identical input.
    assert re.fullmatch(r"[0-9a-f]{64}", rust_record["checksum"])
    assert both["rust"].store_file(path, payload)["checksum"] == rust_record["checksum"]


def test_ids_are_distinct_uuids_and_name_the_stored_file(both):
    for engine in both.values():
        first = engine.store_file("a.json", b"{}")
        second = engine.store_file("a.json", b"{}")

        assert first["id"] != second["id"]
        assert first["id"] in first["storage_path"]


# --- tier placement --------------------------------------------------------------


@pytest.mark.parametrize(
    "path, expected",
    [
        ("config.yaml", "hot"),
        ("notes.TXT", "hot"),
        ("clip.mp4", "warm"),
        ("photo.jpeg", "warm"),
        ("backup.bak", "cold"),
        ("bundle.7z", "cold"),
        ("unknown.xyz", "hot"),
        ("no_extension", "hot"),
    ],
)
def test_both_backends_place_by_the_same_extension_rules(both, path, expected):
    tiers = {name: e.store_file(path, b"x" * 2048)["tier"] for name, e in both.items()}

    assert tiers == {"rust": expected, "python": expected}


@pytest.mark.parametrize("hint", ["hot", "warm", "cold", "COLD"])
def test_a_metadata_tier_hint_overrides_the_extension_in_both(both, hint):
    tiers = {
        name: e.store_file("photo.png", b"x" * 2048, {"tier": hint})["tier"]
        for name, e in both.items()
    }

    assert tiers == {"rust": hint.lower(), "python": hint.lower()}


def test_an_invalid_tier_hint_is_rejected_by_both(both):
    for name, engine in both.items():
        with pytest.raises(ValueError):
            engine.store_file("a.json", b"{}", {"tier": "lukewarm"})


# --- lookups, listing, deletion --------------------------------------------------


@pytest.mark.parametrize("bad_id", ["nope", "", "00000000-0000-0000-0000-000000000000"])
def test_unknown_ids_get_the_same_answers(both, bad_id):
    for engine in both.values():
        assert engine.retrieve_file(bad_id) is None
        assert engine.get_file_info(bad_id) is None
        assert engine.delete_file(bad_id) is False


def test_get_file_info_returns_the_stored_record(both):
    for engine in both.values():
        record = engine.store_file("a.json", b'{"a": 1}', {"k": [1, 2, {"n": None}]})
        info = engine.get_file_info(record["id"])

        assert info["id"] == record["id"]
        assert info["metadata"] == {"k": [1, 2, {"n": None}]}


def test_retrieval_counts_as_an_access_in_both(both):
    counts = {}
    for name, engine in both.items():
        record = engine.store_file("a.json", b"payload" * 300)
        engine.retrieve_file(record["id"])
        engine.retrieve_file(record["id"])
        counts[name] = engine.get_file_info(record["id"])["access_count"]

    assert counts == {"rust": 2, "python": 2}


def _store_mixed(engine):
    for i, path in enumerate(["a.json", "b.png", "c.zip", "d.json", "e.mp3", "f.bin"]):
        engine.store_file(path, bytes([i]) * (1000 + i * 700))


@pytest.mark.parametrize("tier", [None, "hot", "warm", "cold"])
def test_listing_agrees_per_tier(both, tier):
    listed = {}
    for name, engine in both.items():
        _store_mixed(engine)
        listed[name] = sorted(r["original_path"] for r in engine.list_files(tier))

    assert listed["rust"] == listed["python"]
    assert listed["rust"]  # every tier above has at least one object


def test_listing_is_newest_first_and_honours_the_limit(both):
    for engine in both.values():
        for i in range(5):
            engine.store_file(f"{i}.json", b"{}")
            # On Windows, Python before 3.13 reads the wall clock with ~15 ms
            # granularity, so back-to-back stores on the Python backend can share
            # a created_at timestamp and then list in insertion order. Spacing
            # them out tests the ordering rule rather than the clock.
            time.sleep(0.02)

        newest_first = [r["original_path"] for r in engine.list_files()]
        assert newest_first == ["4.json", "3.json", "2.json", "1.json", "0.json"]
        assert len(engine.list_files(limit=2)) == 2


def test_an_invalid_tier_filter_fails_the_same_way(both):
    # The facade turns any listing error into an empty list, for both.
    for engine in both.values():
        engine.store_file("a.json", b"{}")
        assert engine.list_files("lukewarm") == []


def test_delete_removes_bytes_and_record_in_both(both):
    for engine in both.values():
        record = engine.store_file("a.json", b"x" * 5000)

        assert engine.delete_file(record["id"]) is True
        assert not Path(record["storage_path"]).exists()
        assert engine.get_file_info(record["id"]) is None
        assert engine.retrieve_file(record["id"]) is None
        assert engine.delete_file(record["id"]) is False


# --- statistics and optimisation ---------------------------------------------------


def test_statistics_agree_on_counts_and_original_bytes(both):
    stats = {}
    for name, engine in both.items():
        _store_mixed(engine)
        stats[name] = engine.get_statistics()

    rust, python = stats["rust"], stats["python"]
    assert rust["backend"] == "rust" and python["backend"] == "python"
    assert rust["total_files"] == python["total_files"] == 6
    assert rust["total_original_size"] == python["total_original_size"]
    for tier in ("hot", "warm", "cold"):
        assert rust["tiers"][tier]["files"] == python["tiers"][tier]["files"]
        assert rust["tiers"][tier]["original_size"] == python["tiers"][tier]["original_size"]


def test_tier_optimisation_moves_the_same_objects(both):
    """Never-read objects go cold in both; the bytes survive the move."""
    result = {}
    for name, engine in both.items():
        _store_mixed(engine)
        kept = engine.store_file("kept.json", b"k" * 3000)
        engine.retrieve_file(kept["id"])  # read once: stays where it is

        summary = engine.optimize_tiers()
        tiers = {r["original_path"]: r["tier"] for r in engine.list_files()}
        result[name] = (summary["files_moved"], tiers)

        assert engine.retrieve_file(kept["id"]) == b"k" * 3000
        for record in engine.list_files():
            assert Path(record["storage_path"]).exists()

    assert result["rust"] == result["python"]
    moved, tiers = result["rust"]
    # Never read, so both move to cold: a.json, d.json, f.bin (hot) and b.png,
    # e.mp3 (warm). c.zip is already cold. kept.json was read once and stays.
    assert moved == 5
    assert {path for path, tier in tiers.items() if tier != "cold"} == {"kept.json"}
    assert tiers["kept.json"] == "hot"


# --- durability and integrity ------------------------------------------------------


def test_a_new_rust_engine_finds_existing_objects(tmp_path):
    config = _config(tmp_path, "durable")
    first = storage_core.StorageEngine(config, backend="rust")
    record = first.store_file("data/rows.json", b"row\n" * 4000, {"desk": "eq"})

    second = storage_core.StorageEngine(config, backend="rust")

    assert second.get_file_info(record["id"])["metadata"] == {"desk": "eq"}
    assert second.retrieve_file(record["id"]) == b"row\n" * 4000


def test_the_rust_backend_detects_a_corrupted_object(rust):
    """Rust verifies the checksum on every read; a flipped byte is caught."""
    payload = _payload(7, 4096)
    record = rust.store_file("photo.png", payload)  # .png is stored uncompressed
    stored = Path(record["storage_path"])
    corrupted = bytearray(stored.read_bytes())
    corrupted[100] ^= 0xFF
    stored.write_bytes(bytes(corrupted))

    with pytest.raises(Exception, match="(?i)checksum"):
        rust._engine.retrieve_file(record["id"])
    # Through the facade a failed read is reported as None, as for Python.
    assert rust.retrieve_file(record["id"]) is None
