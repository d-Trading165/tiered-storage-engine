"""Tests for the parallel compression optimizer.

These exercise the real codecs, so every ratio and timing here comes from an
actual compress/decompress cycle.
"""

import asyncio
import json
import os

import pytest

from parallel_compression_optimizer import (
    CompressionAlgorithm,
    CompressionEngine,
    ContentAnalyzer,
    ParallelCompressionOptimizer,
)

ALL_ALGORITHMS = list(CompressionAlgorithm)


@pytest.fixture
def text_payload() -> bytes:
    return json.dumps({"rows": [{"i": i, "label": "row"} for i in range(3000)]}).encode()


@pytest.mark.parametrize("algorithm", ALL_ALGORITHMS, ids=lambda a: a.value)
def test_every_codec_round_trips(algorithm, text_payload):
    engine = CompressionEngine(algorithm)

    compressed = engine.compressor(text_payload) if algorithm is CompressionAlgorithm.SNAPPY else engine.compressor(text_payload, engine._get_default_level())

    assert engine.decompressor(compressed) == text_payload


@pytest.mark.parametrize("algorithm", ALL_ALGORITHMS, ids=lambda a: a.value)
def test_timed_compression_reports_consistent_metrics(algorithm, text_payload):
    result = CompressionEngine(algorithm).compress_with_timing(text_payload)

    assert result is not None, f"{algorithm.value} failed its own round-trip check"
    assert result.original_size == len(text_payload)
    assert result.compressed_size > 0
    assert result.compression_ratio == pytest.approx(
        result.original_size / result.compressed_size
    )
    assert 0 <= result.quality_score <= 100


def test_repetitive_data_compresses_better_than_random():
    repetitive = b"ABCD" * 20000
    random_bytes = os.urandom(80000)

    engine = CompressionEngine(CompressionAlgorithm.ZSTD)
    repetitive_result = engine.compress_with_timing(repetitive)
    random_result = engine.compress_with_timing(random_bytes)

    assert repetitive_result.compression_ratio > random_result.compression_ratio


def test_content_analyser_separates_text_from_random_bytes(text_payload):
    text_profile = ContentAnalyzer.analyze_content(text_payload, "application/json")
    binary_profile = ContentAnalyzer.analyze_content(os.urandom(50000), "application/octet-stream")

    assert text_profile.text_ratio > binary_profile.text_ratio
    assert binary_profile.entropy > text_profile.entropy


def test_content_analyser_buckets_by_size():
    small = ContentAnalyzer.analyze_content(b"x" * 1000)
    large = ContentAnalyzer.analyze_content(b"x" * (20 * 1024 * 1024))

    assert small.size_category == "small"
    assert large.size_category in {"large", "huge"}


def test_profile_always_recommends_at_least_one_algorithm():
    profile = ContentAnalyzer.analyze_content(os.urandom(4096))

    assert len(profile.get_recommended_algorithms()) >= 1


def test_optimizer_picks_a_codec_that_actually_round_trips(text_payload):
    optimizer = ParallelCompressionOptimizer(max_workers=4)

    best, profile = asyncio.run(
        optimizer.find_optimal_compression(text_payload, "application/json", test_all=True)
    )

    assert best is not None
    assert best.compression_ratio > 1.0
    assert profile.content_type == "application/json"

    engine = CompressionEngine(best.algorithm)
    compressed = engine.compress_with_timing(text_payload)
    assert compressed is not None


def test_optimizer_records_statistics_after_a_run(text_payload):
    optimizer = ParallelCompressionOptimizer(max_workers=2)
    asyncio.run(optimizer.find_optimal_compression(text_payload, "application/json"))

    stats = optimizer.get_performance_statistics()

    assert stats["total_compressions"] >= 1
    assert stats["profile_types"] >= 1
    assert stats["algorithm_performance"]
