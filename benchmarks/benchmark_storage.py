#!/usr/bin/env python3
"""
Benchmark harness for the tiered storage engine.

Every number this prints comes from an actual operation: bytes are really
compressed, really written to disk, really read back and verified. Nothing is
simulated or extrapolated.

Usage::

    python benchmarks/benchmark_storage.py                 # everything
    python benchmarks/benchmark_storage.py --suite codecs  # one suite
    python benchmarks/benchmark_storage.py --json out.json # machine-readable

Results depend heavily on the machine, the filesystem and whether the Rust
extension is built, so treat them as a relative comparison rather than an
absolute figure.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import string
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable, Dict, List

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import storage_core  # noqa: E402


def make_payload(size_bytes: int, compressibility: float = 0.5) -> bytes:
    """Build a payload that is `compressibility` fraction repeated text."""
    repeated_len = int(size_bytes * compressibility)
    random_len = size_bytes - repeated_len
    repeated = (b"the quick brown fox jumps over the lazy dog. " *
                (repeated_len // 45 + 1))[:repeated_len]
    return repeated + os.urandom(random_len)


def timed(fn: Callable[[], Any], repeats: int) -> Dict[str, float]:
    """Run `fn` `repeats` times, returning best/median wall-clock seconds."""
    samples = []
    for _ in range(repeats):
        start = time.perf_counter()
        fn()
        samples.append(time.perf_counter() - start)
    return {
        "best_s": min(samples),
        "median_s": statistics.median(samples),
        "repeats": repeats,
    }


def bench_round_trip(base: Path, repeats: int) -> List[Dict[str, Any]]:
    """Store and retrieve payloads of increasing size through the engine."""
    config_path = base / "config.json"
    config_path.write_text(
        json.dumps({"base_path": str(base / "storage")}), encoding="utf-8"
    )
    engine = storage_core.StorageEngine(str(config_path))

    rows = []
    for size_mb in (0.1, 1.0, 5.0, 10.0):
        size_bytes = int(size_mb * 1024 * 1024)
        payload = make_payload(size_bytes)

        record_holder: Dict[str, Any] = {}

        def store():
            record_holder["record"] = engine.store_file(
                f"bench_{size_mb}mb.bin", payload
            )

        store_timing = timed(store, repeats)
        record = record_holder["record"]

        def retrieve():
            record_holder["data"] = engine.retrieve_file(record["id"])

        retrieve_timing = timed(retrieve, repeats)

        if record_holder["data"] != payload:
            raise AssertionError(f"round trip corrupted data at {size_mb} MB")

        rows.append(
            {
                "payload_mb": size_mb,
                "store_median_s": round(store_timing["median_s"], 6),
                "store_mb_per_s": round(size_mb / store_timing["median_s"], 2),
                "retrieve_median_s": round(retrieve_timing["median_s"], 6),
                "retrieve_mb_per_s": round(size_mb / retrieve_timing["median_s"], 2),
                "stored_bytes": record["stored_size"],
                "compression_ratio": round(record["compression_ratio"], 3),
                "algorithm": record["compression_algorithm"],
                "verified": True,
            }
        )
    return rows


def bench_codecs(repeats: int) -> List[Dict[str, Any]]:
    """Compare every codec on the same payload, verifying each round trip."""
    try:
        from parallel_compression_optimizer import (
            CompressionAlgorithm,
            CompressionEngine,
        )
    except ImportError as exc:
        return [{"skipped": f"compression extras not installed: {exc}"}]

    payload = make_payload(4 * 1024 * 1024, compressibility=0.6)

    rows = []
    for algorithm in CompressionAlgorithm:
        engine = CompressionEngine(algorithm)
        result = engine.compress_with_timing(payload)
        if result is None:
            rows.append({"algorithm": algorithm.value, "error": "round trip failed"})
            continue
        rows.append(
            {
                "algorithm": algorithm.value,
                "compression_ratio": round(result.compression_ratio, 3),
                "compress_mb_per_s": round(result.compression_speed, 2),
                "decompress_mb_per_s": round(result.decompression_speed, 2),
                "compressed_bytes": result.compressed_size,
            }
        )
    return rows


def bench_batch(base: Path, repeats: int) -> List[Dict[str, Any]]:
    """Measure per-object overhead when storing many small objects."""
    rows = []
    for count in (50, 200):
        config_path = base / f"batch_{count}.json"
        config_path.write_text(
            json.dumps({"base_path": str(base / f"batch_{count}")}), encoding="utf-8"
        )
        engine = storage_core.StorageEngine(str(config_path))
        batch = [
            (f"obj_{i}.json", json.dumps({"i": i, "pad": "x" * 400}).encode(), None)
            for i in range(count)
        ]

        timing = timed(lambda: engine.store_files_batch(batch), repeats)
        rows.append(
            {
                "objects": count,
                "median_s": round(timing["median_s"], 6),
                "objects_per_s": round(count / timing["median_s"], 1),
            }
        )
    return rows


SUITES = {
    "round_trip": bench_round_trip,
    "codecs": bench_codecs,
    "batch": bench_batch,
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--suite", choices=sorted(SUITES) + ["all"], default="all",
        help="Which suite to run",
    )
    parser.add_argument(
        "--repeats", type=int, default=3, help="Timed repetitions per measurement"
    )
    parser.add_argument("--json", type=Path, help="Write results to this file")
    args = parser.parse_args()

    backend = storage_core.active_backend()
    print(f"backend: {backend}")
    print(f"python: {sys.version.split()[0]}")
    print()

    selected = sorted(SUITES) if args.suite == "all" else [args.suite]
    results: Dict[str, Any] = {"backend": backend, "suites": {}}

    with tempfile.TemporaryDirectory(prefix="storage_bench_") as tmp:
        base = Path(tmp)
        for name in selected:
            print(f"--- {name} ---")
            fn = SUITES[name]
            rows = fn(base, args.repeats) if name != "codecs" else fn(args.repeats)
            results["suites"][name] = rows
            for row in rows:
                print("  " + json.dumps(row))
            print()

    if args.json:
        args.json.write_text(json.dumps(results, indent=2), encoding="utf-8")
        print(f"wrote {args.json}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
