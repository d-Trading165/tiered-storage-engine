# Tiered Storage Engine

[![tests](https://github.com/d-Trading165/tiered-storage-engine/actions/workflows/tests.yml/badge.svg)](https://github.com/d-Trading165/tiered-storage-engine/actions/workflows/tests.yml)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

An object store that places data across hot, warm and cold tiers, compresses it
with a codec chosen per payload, and exposes the whole thing over HTTP. The
storage core is written twice — once in Rust, once in Python — behind a single
interface, so the Python implementation serves as both a fallback and a
readable reference for what the Rust extension does.

About 3,800 lines of Python and 5,700 lines of Rust, plus 950 lines of tests.
The Python backend is the one that is built and tested. The Rust core compiles
and passes its own unit tests, but its PyO3 bindings do not build yet, so it has
never run behind this interface. See [Current state](#current-state) before
reading any claim about it.

## Why it exists

I wanted to understand storage tiering by building one rather than reading about
one. The interesting problems turned out to be the ones nobody mentions:

- **Codec choice is a throughput decision, not a ratio decision.** On a mixed
  4 MiB payload, seven codecs land within 8% of each other on compression ratio
  while spanning nearly 300x on speed. Picking the best ratio is almost always
  the wrong call. The [benchmark notes](docs/benchmarks.md) show the engine's
  default `auto` mode making exactly this mistake, and what it costs.
- **Tiering is a prediction problem.** Deciding where an object belongs means
  guessing how often it will be read next week, which is a supervised learning
  problem with a feature vector you have to design yourself.
- **Two implementations of one interface disagree in ways types don't catch.**
  Most of the bugs found while writing the test suite lived in the seams.

## Architecture

```
                    HTTP  (control_plane/app.py, FastAPI)
                      |
              storage_core.StorageEngine        <- resolves a backend once
                      |
        +-------------+--------------+
        |                            |
  rust_storage_core.py         rust_core/  (Rust, PyO3)
  pure-Python engine           compiled extension
        |                            |
        +-------------+--------------+
                      |
              hot/ | warm/ | cold/  + JSON metadata sidecars
```

Around that core:

| Module | Responsibility |
|---|---|
| `storage_core.py` | Picks a backend at import, presents one API over both |
| `rust_storage_core.py` | Pure-Python engine: compression, tiering, checksums, metadata |
| `rust_core/` | Rust engine: compression, AES-256-GCM crypto, backup, serialization, PyO3 bindings |
| `adaptive_tier_management.py` | Access-pattern features + RandomForest tier prediction |
| `parallel_compression_optimizer.py` | Concurrent codec trials, content profiling, codec selection |
| `storage_manager.py` | Async, category-aware layer over the engine |
| `control_plane/` | FastAPI HTTP surface |
| `monitoring/` | Metrics collection and threshold alerting |
| `benchmarks/` | Measurement harness |

### Backend resolution

Both engines are published under the module name `rust_storage_core`; the
compiled extension shadows the `.py` file when installed. Import success alone
cannot tell them apart, so `storage_core` keys off the engine class each side
exports — the extension registers `RustStorageEngine`, the pure-Python module
defines `RustStorageCore`, and neither answers to the other's name:

```python
RUST_ENGINE_ATTR = "RustStorageEngine"        # #[pyclass(name = ...)] in the bindings
_rust_available = hasattr(rust_core, RUST_ENGINE_ATTR)
```

**Only the Python backend is verified.** The Rust extension has never been
compiled in this environment, so the Rust branch is written against the PyO3
signatures in `rust_core/src/python_bindings.rs` and has never been executed.
Nothing in the test suite can run it.

That makes this sentinel a place where the two sides drift silently, and they
did: an earlier revision of `storage_core.py` checked for a class named
`StorageEngine`, which *neither* backend exports. `_rust_available` was therefore
permanently `False`, the Rust path was unreachable, and nothing failed — because
nothing ran it. Three further errors sat behind that dead gate, none of them
reachable to fail: the wrong attribute name, a `.new(...)` call where PyO3
exposes `#[new]` as the class constructor, and a config *path* passed where the
binding takes a config *dict*.

What can be checked without a Rust toolchain is that the two sides still agree.
`tests/test_backend_resolution.py` parses the Rust source and asserts that the
sentinel matches the `#[pyclass(name = ...)]` the bindings actually export, that
the class is registered in the module, that the module is named
`rust_storage_core`, that the constructor takes the dict shape the facade builds
for it, and that exactly one `#[pymodule]` is declared. It is a source-level
consistency check. It is not evidence the extension compiles or works.

### Tiering

Objects are placed by size, then by an extension heuristic, with an explicit
`metadata["tier"]` hint overriding both. Once objects have an access history,
`adaptive_tier_management` takes over: it builds a feature vector per object
(recency, frequency, mean inter-access interval, size, content type), trains a
RandomForest regressor against a hand-designed tier score, and queues a
migration whenever the prediction disagrees with the current placement above a
confidence threshold.

That module **plans** migrations. It does not move bytes — it calls a
`migration_executor` callback you supply, and without one it runs in
planning-only mode. This split is deliberate: the placement policy is worth
testing on its own, without a filesystem attached.

### Compression

The engine's built-in `auto` mode compresses with zlib, lzma and bz2 and keeps
the smallest result, scoring on ratio alone. `parallel_compression_optimizer`
is the better answer to the same question: it profiles the payload (Shannon
entropy, repetition factor, printable-byte ratio) to narrow the candidate set,
runs the survivors concurrently, and scores them on a weighted blend of ratio
and speed. It covers zstd, lz4, brotli, gzip, lzma, snappy and blosc2, and
verifies every candidate by decompressing and byte-comparing before considering
it a valid result.

## Install

Requires Python 3.9+. The storage core itself needs only the standard library;
each subsystem's dependencies are a separate extra.

```bash
git clone <your-fork-url>
cd tiered-storage-engine
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate

pip install -e ".[all]"        # everything, including dev tools
# or pick what you need:
pip install -e ".[api]"          # FastAPI control plane
pip install -e ".[compression]"  # zstd / lz4 / brotli / snappy / blosc2
pip install -e ".[tiering]"      # scikit-learn tier prediction
```

Copy `.env.example` to `.env` and adjust if you want non-default paths or limits.

### Building the Rust extension (optional, and untested)

The Python backend is fully functional without this step, and is the only
backend anything here has been run against.

```bash
pip install maturin
maturin develop --manifest-path rust_core/Cargo.toml --features python-bindings
```

You need a working native linker (MSVC build tools on Windows, or a GCC/Clang
toolchain elsewhere). **This command has never been run successfully here** — no
linker was available, and the dependency set is heavy (`reqwest`, `rsa`,
`x25519-dalek`; `sqlx` is optional, behind the non-default `database` feature).
Treat it as the intended build, not a verified one, and expect to fix things.
Known problems waiting for whoever tries it first:

- `rust_core/Cargo.toml` names the crate `storage_core`, and `maturin` reads the
  `pyproject.toml` next to the manifest — so `[tool.maturin] module-name =
  "rust_storage_core"` in the *root* pyproject will not apply. The extension will
  likely land under the wrong name and the sentinel will never see it.
- Several binding functions return `PyResult<PyDict>` / `PyResult<PyList>` by
  value, which does not compile under pyo3 0.19 (they need `Py<PyDict>`).
- Two functions in `file_ops.rs` are still `todo!()` stubs.

See [Current state](#current-state).

If it does build, `storage_core` selects the Rust backend on the next import:

```bash
python -c "import storage_core; print(storage_core.active_backend())"
```

Without the extension this prints `python`, which is what every measurement and
test result in this README was produced with. `active_backend()` reports the
selection made at import time; an individual engine still falls back to Python if
the Rust engine fails to construct, so `engine.backend` is what tells you which
one a given instance actually got.

## Usage

```python
import storage_core

engine = storage_core.StorageEngine()

record = engine.store_file("trades/2026-08-07.json", payload_bytes, {"desk": "eq"})
print(record["tier"], record["compression_ratio"], record["compression_algorithm"])

assert engine.retrieve_file(record["id"]) == payload_bytes

engine.get_statistics()   # counts and byte totals per tier
engine.optimize_tiers()   # re-evaluate placement against access history
```

Run the HTTP control plane:

```bash
uvicorn control_plane.app:app --host 127.0.0.1 --port 8000
```

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | Liveness, and which backend resolved |
| GET | `/api/statistics` | Object counts and byte totals per tier |
| GET | `/api/performance` | Active backend and its feature set |
| POST | `/api/objects` | Store an uploaded file (multipart) |
| POST | `/api/objects/json` | Store a JSON document |
| GET | `/api/objects` | List records, filterable by tier |
| GET | `/api/objects/{id}` | One metadata record |
| GET | `/api/objects/{id}/content` | Decompressed bytes |
| DELETE | `/api/objects/{id}` | Delete object and record |
| POST | `/api/tiers/optimize` | Re-run tier placement |

Interactive docs at `/docs` once it is running.

**These endpoints are unauthenticated.** There is no auth, no rate limiting and
no request quota. Put it behind a reverse proxy that terminates TLS and handles
authentication before exposing it to anything.

## Testing

```bash
pip install -e ".[all]"
python -m pytest
```

91 tests, all passing on Python 3.11.9 with the Python backend. They cover
engine round trips (including incompressible payloads and checksum
verification), tier placement rules, metadata durability across restarts, every
codec's round trip and reported metrics, tier prediction and migration
planning, backend selection and engine memoisation, and the full HTTP surface
via `TestClient`.

No Python test exercises the Rust backend — its extension module is not built,
so there is nothing to exercise. The backend-resolution tests read the Rust
source as text. The Rust core has four unit tests of its own (`cargo test`), all
in `monitoring.rs`.

Tests run entirely in `tmp_path` — nothing writes to a real storage directory.

Bugs found and fixed while building this out. Each one now has a test that fails
if the fix is reverted:

- `_store_single_file` fell through after a cache check and returned `None`,
  so every batch write silently stored nothing while reporting success.
  (`test_batch_store_writes_every_file`)
- The backend sentinel checked for a class name neither backend exports, making
  the Rust path permanently unreachable, with three more errors in the
  constructor call behind it (described [above](#backend-resolution)). Found by
  review, not by test — no test can execute an uncompiled backend. The guard
  added afterwards is the source-level consistency check, which does fail if the
  Python and Rust names diverge again.
  (`tests/test_backend_resolution.py`)
- `get_storage_engine(config_path)` memoised one instance for the process and
  ignored the config path on later calls, handing back an engine rooted in the
  wrong directory. Both layers had it; the `rust_storage_core` helper was fixed
  first and the `storage_core` facade — the one the control plane and the
  examples above actually call — was left behind, so the bug survived its own
  fix. Both now rebuild when the config path changes.
  (`test_a_rebuilt_engine_is_rooted_in_the_requested_directory`)
- blosc2 was called without `typesize=1`, so it rejected any payload whose
  length was not a multiple of 8 — which arbitrary object payloads generally
  are not. (`test_every_codec_round_trips[blosc2]`)

## Benchmarks

```bash
python benchmarks/benchmark_storage.py                    # all suites
python benchmarks/benchmark_storage.py --suite codecs     # one suite
python benchmarks/benchmark_storage.py --json out.json    # machine-readable
```

Measured results and the analysis of what they show are in
[`docs/benchmarks.md`](docs/benchmarks.md). Every number there comes from a real
verified operation on one laptop-class machine — they are a relative comparison,
not a capability claim.

## Current state

Honest inventory of what is and is not finished:

**Working and tested.** Python storage engine, tiering rules, `auto` and
explicit compression, checksums, metadata durability, batch writes, the
adaptive tier planner, the parallel compression optimizer, the HTTP control
plane.

**Working but untested.** `storage_manager.py` and `monitoring/performance_monitor.py`
(~1,200 of the ~3,800 Python lines) have no test coverage at all. They run, and the
control plane uses them, but nothing pins their behaviour — treat them as the least
trustworthy code here. `StorageStats.compression_ratio` in `storage_manager.py` is
also mislabelled: it reports the *fraction of files compressed*, not a size ratio.

**Compiles; not integrated.** The Rust core (`rust_core/`, ~5,700 lines:
compression, AES-256-GCM crypto, backup, serialization, PyO3 bindings). It was
first published without ever having been compiled: no native linker was
available on the machine used to prepare this repository. In December 2026 it
went through the compiler for the first time (Rust 1.100,
`x86_64-pc-windows-gnu`). The first `cargo check` reported 98 errors: error
variants and config fields that had drifted apart between modules, crate
features the source relied on but the manifest never enabled, and a handful of
borrow-checker faults. With those fixed, `cargo build` and `cargo test` pass on
default features (four unit tests). The `python-bindings` feature still fails
to compile (16 errors against the PyO3 0.19 API), so the extension has never
been loaded from Python, and no claim is made about how the core performs.
Two functions in `file_ops.rs` (retrieve and delete by UUID) are explicit
`todo!()` stubs pending a metadata index, and the Parquet paths in
`serialization.rs` are unimplemented.

The Rust branch *inside `storage_core.py`* is unverified for the same reason:
selection, construction and the config-dict translation are written to match the
PyO3 signatures, and pinned to them by `tests/test_backend_resolution.py`, but
no line of that branch has ever run. If you are the first to compile this,
assume that path needs debugging.

**Known weaknesses.** The `auto` compression mode is slow by construction, for
reasons documented in the benchmark notes. Metadata lives in one JSON file per
object, so listing is O(n) and there is no index. The control plane has no
authentication. Encryption exists only in the Rust core, so it is unavailable
on the Python backend.

## License

MIT — see [LICENSE](LICENSE).
