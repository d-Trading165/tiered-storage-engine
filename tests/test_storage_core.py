"""Tests for the storage engine: round trips, tiering, compression, deletion."""

import hashlib
import json

import pytest


def test_store_returns_a_complete_record(engine, sample_payload):
    record = engine.store_file("data/rows.json", sample_payload, {"source": "test"})

    assert record["id"]
    assert record["original_path"] == "data/rows.json"
    assert record["original_size"] == len(sample_payload)
    assert record["stored_size"] > 0
    assert record["metadata"] == {"source": "test"}


def test_round_trip_is_byte_exact(engine, sample_payload):
    record = engine.store_file("data/rows.json", sample_payload)

    assert engine.retrieve_file(record["id"]) == sample_payload


def test_round_trip_survives_incompressible_bytes(engine):
    import os

    payload = os.urandom(64 * 1024)
    record = engine.store_file("blob.bin", payload)

    assert engine.retrieve_file(record["id"]) == payload


def test_checksum_matches_the_original_payload(engine, sample_payload):
    record = engine.store_file("data/rows.json", sample_payload)

    assert record["checksum"] == hashlib.sha256(sample_payload).hexdigest()


def test_compressible_payload_shrinks(engine, sample_payload):
    record = engine.store_file("data/rows.json", sample_payload)

    assert record["is_compressed"] is True
    assert record["stored_size"] < record["original_size"]
    assert record["compression_ratio"] > 1.0


def test_retrieving_an_unknown_id_returns_none(engine):
    assert engine.retrieve_file("does-not-exist") is None


@pytest.mark.parametrize(
    ("path", "expected_tier"),
    [
        ("notes.json", "hot"),
        ("notes.csv", "hot"),
        ("clip.mp4", "warm"),
        ("photo.png", "warm"),
        ("dump.zip", "cold"),
        ("archive.tar", "cold"),
    ],
)
def test_tier_is_chosen_from_the_file_extension(engine, path, expected_tier):
    record = engine.store_file(path, b"payload bytes" * 100)

    assert record["tier"] == expected_tier


def test_metadata_hint_overrides_the_extension_heuristic(engine):
    record = engine.store_file("notes.json", b"x" * 1000, {"tier": "cold"})

    assert record["tier"] == "cold"


def test_objects_land_in_the_directory_for_their_tier(engine):
    record = engine.store_file("clip.mp4", b"y" * 1000)

    assert "warm" in record["storage_path"]


def test_access_count_increments_on_retrieval(engine, sample_payload):
    record = engine.store_file("data/rows.json", sample_payload)
    engine.retrieve_file(record["id"])
    engine.retrieve_file(record["id"])

    assert engine.get_file_info(record["id"])["access_count"] == 2


def test_list_files_can_filter_by_tier(engine):
    engine.store_file("a.json", b"a" * 500)
    engine.store_file("b.mp4", b"b" * 500)

    hot = engine.list_files(tier="hot")
    warm = engine.list_files(tier="warm")

    assert [r["original_path"] for r in hot] == ["a.json"]
    assert [r["original_path"] for r in warm] == ["b.mp4"]


def test_list_files_honours_the_limit(engine):
    for i in range(5):
        engine.store_file(f"file{i}.json", b"z" * 200)

    assert len(engine.list_files(limit=3)) == 3


def test_delete_removes_the_record_and_the_bytes(engine, sample_payload):
    record = engine.store_file("data/rows.json", sample_payload)

    assert engine.delete_file(record["id"]) is True
    assert engine.get_file_info(record["id"]) is None
    assert engine.retrieve_file(record["id"]) is None


def test_deleting_an_unknown_id_reports_failure(engine):
    assert engine.delete_file("does-not-exist") is False


def test_statistics_track_totals_per_tier(engine):
    engine.store_file("a.json", b"a" * 4000)
    engine.store_file("b.mp4", b"b" * 4000)

    stats = engine.get_statistics()

    assert stats["total_files"] == 2
    assert stats["total_original_size"] == 8000
    assert stats["tiers"]["hot"]["files"] == 1
    assert stats["tiers"]["warm"]["files"] == 1


def test_batch_store_writes_every_file(engine):
    batch = [(f"batch{i}.json", json.dumps({"i": i}).encode(), {"n": i}) for i in range(8)]

    records = engine.store_file_batch(batch)

    assert len(records) == 8
    # Not just the count: a regression that wrote the bytes but returned None
    # per file would still produce a list of the right length.
    assert all(r is not None and r.id for r in records)
    assert engine.get_statistics()["total_files"] == 8


def test_records_are_reloaded_from_metadata_on_restart(storage_config, sample_payload):
    from conftest import python_engine_module

    rust_storage_core = python_engine_module()

    first = rust_storage_core.RustStorageCore(str(storage_config))
    record = first.store_file("data/rows.json", sample_payload)

    second = rust_storage_core.RustStorageCore(str(storage_config))

    assert second.get_file_info(record["id"]) is not None
    assert second.retrieve_file(record["id"]) == sample_payload
