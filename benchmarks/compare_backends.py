#!/usr/bin/env python3
"""Compare the Rust and pure-Python storage backends on the same workloads.

    python scripts/build_rust_extension.py           # release build first
    python benchmarks/compare_backends.py            # full run, writes docs/
    python benchmarks/compare_backends.py --quick    # smoke test, writes nothing

Both backends are driven through the public ``storage_core.StorageEngine``
facade, each rooted in its own fresh temporary directory, with the same
payloads:

* **store**    -- ``store_file`` of a new object: checksum, compress, write the
  data file and the JSON metadata sidecar.
* **retrieve** -- ``retrieve_file`` of a stored object: read the sidecar and the
  data, decompress, update the access count and rewrite the sidecar. The Rust
  backend also verifies the checksum on every read; the Python backend does not.

Three engines are measured:

* ``rust``        -- compiled extension: zstd level 3, BLAKE3 checksum.
* ``python-auto`` -- the Python engine's default: compresses with zlib, lzma and
  bz2 and keeps the smallest, SHA-256 checksum.
* ``python-zlib`` -- the Python engine with its cheapest codec, zlib level 6.
  This row exists so the comparison is not only "zstd versus three codecs":
  it separates how much of the gap is codec choice from how much is the engine.

Encryption is not measured: neither backend encrypts stored objects (the Rust
core has an AES-256-GCM module, but its store path does not call it, and the
Python engine has no encryption at all), so there is no shared workload to
compare.

Method: each (workload, payload, size) cell runs warm-up operations that are
discarded, then N timed repetitions, with the three engines interleaved
round-robin so that drift in machine state (thermal throttling, background
work) is spread across all of them rather than landing on one. Every timed
sample is one operation measured with ``time.perf_counter_ns``. Every retrieved
payload is compared byte for byte with the original after the timer stops; any
mismatch aborts the run. Objects written by the store workload are deleted after
each sample, outside the timed region. The script refuses to run against a debug
build of the extension unless ``--allow-debug`` is given.
"""

from __future__ import annotations

import argparse
import gc
import hashlib
import json
import os
import platform
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import storage_core  # noqa: E402

KiB = 1024
MiB = 1024 * 1024

# Size -> (warm-up operations, timed repetitions). Smaller payloads get more
# repetitions because each operation is short and noisier.
FULL_PLAN = {
    1 * KiB: (20, 200),
    64 * KiB: (10, 100),
    1 * MiB: (3, 30),
    8 * MiB: (2, 10),
}
QUICK_PLAN = {1 * KiB: (2, 5), 1 * MiB: (1, 3)}

ENGINES = {
    "rust": {"backend": "rust", "compression": None},
    "python-auto": {
        "backend": "python",
        "compression": {"enabled": True, "algorithm": "auto", "level": 6},
    },
    "python-zlib": {
        "backend": "python",
        "compression": {"enabled": True, "algorithm": "zlib", "level": 6},
    },
}


# --- payloads -----------------------------------------------------------------


def text_payload(size: int, seed: int = 0) -> bytes:
    """Compressible, JSON-lines-like records with some variation per line."""
    rng = random.Random(seed)
    desks = ["eq", "fx", "rates", "credit", "commodities"]
    lines = []
    total = 0
    i = 0
    while total < size:
        line = json.dumps(
            {
                "id": i,
                "desk": rng.choice(desks),
                "px": round(rng.uniform(10, 500), 4),
                "qty": rng.randint(1, 10_000),
                "ts": f"2026-08-07T{rng.randint(0, 23):02d}:{rng.randint(0, 59):02d}:00Z",
            }
        ).encode() + b"\n"
        lines.append(line)
        total += len(line)
        i += 1
    return b"".join(lines)[:size]


def random_payload(size: int, seed: int = 1) -> bytes:
    """Incompressible bytes: the codecs can only add overhead."""
    return random.Random(seed).randbytes(size)


PAYLOADS: Dict[str, Callable[[int], bytes]] = {"text": text_payload, "random": random_payload}


# --- statistics ---------------------------------------------------------------


def summarise(samples_ns: List[int], size: int) -> Dict[str, Any]:
    us = sorted(s / 1000 for s in samples_ns)
    q1, median, q3 = statistics.quantiles(us, n=4, method="inclusive") if len(us) > 1 else (us[0],) * 3
    return {
        "n": len(us),
        "median_us": median,
        "q1_us": q1,
        "q3_us": q3,
        "iqr_pct_of_median": (q3 - q1) / median * 100 if median else 0.0,
        "min_us": us[0],
        "max_us": us[-1],
        "median_mib_s": (size / MiB) / (median / 1e6) if median else None,
    }


# --- environment --------------------------------------------------------------


def _run(cmd: List[str]) -> Optional[str]:
    try:
        return subprocess.run(cmd, capture_output=True, text=True, check=True, cwd=REPO_ROOT).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def _cpu_name() -> str:
    if sys.platform == "win32":
        try:
            import winreg

            key = winreg.OpenKey(
                winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0"
            )
            return winreg.QueryValueEx(key, "ProcessorNameString")[0].strip()
        except OSError:
            pass
    elif Path("/proc/cpuinfo").exists():
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    return platform.processor() or "unknown"


def _memory_gib() -> Optional[float]:
    if sys.platform == "win32":
        import ctypes

        class MemoryStatus(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("sullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        status = MemoryStatus()
        status.dwLength = ctypes.sizeof(MemoryStatus)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return round(status.ullTotalPhys / 1024**3, 1)
    elif Path("/proc/meminfo").exists():
        kib = int(Path("/proc/meminfo").read_text().split()[1])
        return round(kib / 1024**2, 1)
    return None


def _rustc() -> Optional[str]:
    rustc = shutil.which("rustc") or str(Path.home() / ".cargo" / "bin" / "rustc")
    return _run([rustc, "-vV"])


def extension_build_info() -> Dict[str, Any]:
    import rust_storage_core

    path = Path(rust_storage_core.__file__)
    stamp = path.with_name("rust_storage_core.build.json")
    info: Dict[str, Any] = {
        "file": path.name,
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "version": getattr(rust_storage_core, "__version__", None),
    }
    if stamp.exists():
        info.update(json.loads(stamp.read_text(encoding="utf-8")))
    return info


def environment() -> Dict[str, Any]:
    commit = _run(["git", "rev-parse", "HEAD"])
    dirty = _run(["git", "status", "--porcelain", "--untracked-files=no"])
    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "git_commit": commit,
        "git_tracked_changes": bool(dirty),
        "cpu": _cpu_name(),
        "logical_cpus": os.cpu_count(),
        "memory_gib": _memory_gib(),
        "os": platform.platform(),
        "python": f"{platform.python_implementation()} {platform.python_version()} ({sys.executable})",
        "rustc": _rustc(),
        "extension": extension_build_info(),
        "temp_dir": tempfile.gettempdir(),
    }


# --- the benchmark --------------------------------------------------------------


def make_engine(base: Path, name: str, spec: Dict[str, Any]) -> storage_core.StorageEngine:
    config: Dict[str, Any] = {"base_path": str(base / name)}
    if spec["compression"] is not None:
        config["compression"] = spec["compression"]
    config_path = base / f"{name}.json"
    config_path.write_text(json.dumps(config), encoding="utf-8")

    engine = storage_core.StorageEngine(str(config_path), backend=spec["backend"])
    if engine.backend != spec["backend"]:
        raise RuntimeError(f"{name}: asked for {spec['backend']}, got {engine.backend}")
    return engine


def time_store(engine, path: str, payload: bytes) -> int:
    start = time.perf_counter_ns()
    record = engine.store_file(path, payload)
    elapsed = time.perf_counter_ns() - start
    if record["original_size"] != len(payload):
        raise RuntimeError("store reported the wrong size")
    if not engine.delete_file(record["id"]):  # outside the timed region
        raise RuntimeError("could not delete a benchmark object")
    return elapsed


def time_retrieve(engine, object_id: str, payload: bytes) -> int:
    start = time.perf_counter_ns()
    data = engine.retrieve_file(object_id)
    elapsed = time.perf_counter_ns() - start
    if data != payload:  # byte-for-byte, outside the timed region
        raise RuntimeError("retrieved bytes differ from the original")
    return elapsed


def run(plan: Dict[int, tuple], workloads: List[str]) -> List[Dict[str, Any]]:
    rows = []
    with tempfile.TemporaryDirectory(prefix="tse-bench-") as tmp:
        base = Path(tmp)
        engines = {name: make_engine(base, name, spec) for name, spec in ENGINES.items()}

        for payload_kind, make_payload in PAYLOADS.items():
            for size, (warmup, repeats) in plan.items():
                payload = make_payload(size)
                path = f"bench/{payload_kind}-{size}.bin"

                # Which codec each engine picks for this payload (untimed).
                codecs = {}
                for name, engine in engines.items():
                    record = engine.store_file(path, payload)
                    codecs[name] = record["compression_algorithm"] or "none"
                    engine.delete_file(record["id"])

                for workload in workloads:
                    if workload == "store":
                        ops = {n: (lambda e=e: time_store(e, path, payload)) for n, e in engines.items()}
                    else:
                        ids = {n: e.store_file(path, payload)["id"] for n, e in engines.items()}
                        ops = {
                            n: (lambda e=e, i=ids[n]: time_retrieve(e, i, payload))
                            for n, e in engines.items()
                        }

                    gc.collect()
                    for _ in range(warmup):
                        for op in ops.values():
                            op()

                    samples: Dict[str, List[int]] = {n: [] for n in engines}
                    for _ in range(repeats):
                        for name, op in ops.items():  # interleaved round-robin
                            samples[name].append(op())

                    if workload == "retrieve":
                        for name, engine in engines.items():
                            engine.delete_file(ids[name])

                    for name in engines:
                        rows.append(
                            {
                                "workload": workload,
                                "payload": payload_kind,
                                "size_bytes": size,
                                "engine": name,
                                "codec": codecs[name],
                                "warmup": warmup,
                                **summarise(samples[name], size),
                                "samples_us": [round(s / 1000, 1) for s in samples[name]],
                            }
                        )
                    print(_progress_line(rows[-len(engines):]), flush=True)
    return rows


# --- reporting -------------------------------------------------------------------


def _size_label(size: int) -> str:
    return f"{size // MiB} MiB" if size >= MiB else f"{size // KiB} KiB"


def _fmt_us(us: float) -> str:
    return f"{us / 1000:,.2f} ms" if us >= 1000 else f"{us:,.0f} Âµs"


def _progress_line(cell: List[Dict[str, Any]]) -> str:
    head = cell[0]
    parts = [f"{r['engine']} {_fmt_us(r['median_us'])}" for r in cell]
    return f"{head['workload']:<8} {head['payload']:<6} {_size_label(head['size_bytes']):>7}: " + ", ".join(parts)


def markdown(results: Dict[str, Any]) -> str:
    env = results["environment"]
    ext = env["extension"]
    out = [
        "# Rust vs Python backend",
        "",
        "Generated by `python benchmarks/compare_backends.py`; raw samples in",
        "[`backend-comparison.json`](backend-comparison.json). The method is described",
        "in the script's docstring.",
        "",
        "## Environment",
        "",
        "| | |",
        "|---|---|",
        f"| Date (UTC) | {env['timestamp_utc']} |",
        f"| Commit | `{(env['git_commit'] or 'unknown')[:12]}`"
        + (" with uncommitted changes to tracked files" if env["git_tracked_changes"] else "")
        + " |",
        f"| CPU | {env['cpu']} ({env['logical_cpus']} logical) |",
        f"| Memory | {env['memory_gib']} GiB |",
        f"| OS | {env['os']} |",
        f"| Python | {env['python'].split(' (')[0]} |",
        f"| rustc | {(env['rustc'] or 'unknown').splitlines()[0]} |",
        f"| Extension | `{ext['file']}`, profile `{ext.get('profile', 'unknown')}`, target `{ext.get('target', 'unknown')}` |",
        "",
        "Each cell is the median of N single-operation timings (N in the last",
        "column), after discarded warm-up runs. *Spread* is the interquartile",
        "range as a percentage of the median. *Speed-up* is the Python median",
        "divided by the Rust median: above 1.0 means Rust is faster, below 1.0",
        "means Rust is slower.",
        "",
    ]

    rows = results["rows"]
    for workload in ("store", "retrieve"):
        cells = [r for r in rows if r["workload"] == workload]
        if not cells:
            continue
        out += [
            f"## {workload.capitalize()}",
            "",
            "| Payload | Size | Rust median | Spread | Python auto median | Spread | Speed-up vs auto | Python zlib median | Spread | Speed-up vs zlib | N |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
        keys = sorted({(r["payload"], r["size_bytes"]) for r in cells}, key=lambda k: (k[0] != "text", k[1]))
        for payload, size in keys:
            by_engine = {r["engine"]: r for r in cells if r["payload"] == payload and r["size_bytes"] == size}
            rust = by_engine["rust"]
            auto = by_engine["python-auto"]
            zlib_ = by_engine["python-zlib"]
            out.append(
                f"| {payload} | {_size_label(size)} "
                f"| {_fmt_us(rust['median_us'])} | {rust['iqr_pct_of_median']:.0f}% "
                f"| {_fmt_us(auto['median_us'])} | {auto['iqr_pct_of_median']:.0f}% "
                f"| {auto['median_us'] / rust['median_us']:.2f}x "
                f"| {_fmt_us(zlib_['median_us'])} | {zlib_['iqr_pct_of_median']:.0f}% "
                f"| {zlib_['median_us'] / rust['median_us']:.2f}x "
                f"| {rust['n']} |"
            )
        out.append("")

    out += [
        "## Codec each engine stored with",
        "",
        "| Payload | Size | Rust | Python auto | Python zlib |",
        "|---|---:|---|---|---|",
    ]
    store_cells = [r for r in rows if r["workload"] == rows[0]["workload"]]
    keys = sorted({(r["payload"], r["size_bytes"]) for r in store_cells}, key=lambda k: (k[0] != "text", k[1]))
    for payload, size in keys:
        by_engine = {r["engine"]: r for r in store_cells if r["payload"] == payload and r["size_bytes"] == size}
        out.append(
            f"| {payload} | {_size_label(size)} | {by_engine['rust']['codec']} "
            f"| {by_engine['python-auto']['codec']} | {by_engine['python-zlib']['codec']} |"
        )
    out.append("")
    return "\n".join(out)


def main() -> None:
    parser = argparse.ArgumentParser(description="Rust vs Python backend benchmark")
    parser.add_argument("--quick", action="store_true", help="tiny smoke run; writes nothing unless --out is given")
    parser.add_argument("--workload", choices=["store", "retrieve"], action="append", help="default: both")
    parser.add_argument("--out", type=Path, help="directory for backend-comparison.{json,md} (default: docs/ for a full run)")
    parser.add_argument("--allow-debug", action="store_true", help="run against a debug build of the extension")
    args = parser.parse_args()

    if hasattr(sys.stdout, "reconfigure"):  # "µs" on a non-UTF-8 console
        sys.stdout.reconfigure(errors="replace")

    if not storage_core._rust_available:
        sys.exit("The Rust extension is not built: run scripts/build_rust_extension.py first")

    env = environment()
    profile = env["extension"].get("profile")
    if profile != "release" and not args.allow_debug:
        sys.exit(
            f"The extension build profile is {profile!r}, not 'release'. Rebuild with "
            "scripts/build_rust_extension.py, or pass --allow-debug for a throwaway run."
        )

    plan = QUICK_PLAN if args.quick else FULL_PLAN
    workloads = args.workload or ["store", "retrieve"]

    print(f"CPU {env['cpu']}, {env['os']}, Python {platform.python_version()}")
    print(f"rustc: {(env['rustc'] or 'unknown').splitlines()[0]}; extension {env['extension']['file']} ({profile})")
    started = time.perf_counter()
    rows = run(plan, workloads)
    results = {
        "environment": env,
        "plan": {_size_label(k): {"warmup": w, "repeats": r} for k, (w, r) in plan.items()},
        "engines": ENGINES,
        "wall_clock_s": round(time.perf_counter() - started, 1),
        "rows": rows,
    }

    report = markdown(results)
    print()
    print(report)

    out_dir = args.out or (None if args.quick else REPO_ROOT / "docs")
    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "backend-comparison.json").write_text(json.dumps(results, indent=1) + "\n", encoding="utf-8")
        (out_dir / "backend-comparison.md").write_text(report + "\n", encoding="utf-8")
        print(f"wrote {out_dir / 'backend-comparison.json'} and backend-comparison.md")


if __name__ == "__main__":
    main()
