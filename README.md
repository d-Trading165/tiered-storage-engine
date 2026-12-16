# Tiered Storage Engine

[![tests](https://github.com/d-Trading165/tiered-storage-engine/actions/workflows/tests.yml/badge.svg)](https://github.com/d-Trading165/tiered-storage-engine/actions/workflows/tests.yml)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

An object store that places data across hot, warm and cold tiers, compresses it
with a codec chosen per payload, and exposes the whole thing over HTTP. The
storage core is written twice — once in Rust, once in Python — behind a single
interface, so the Python implementation serves as both a fallback and a
readable reference for what the Rust extension does.

About 4,400 lines of Python and 6,200 lines of Rust, plus 1,400 lines of Python
tests. Both backends are built and tested: the Rust core compiles to a Python
extension, `storage_core` selects it when it is present, and the test suite runs
the same operations through both backends and compares the results byte for
byte. How the two compare on speed is [measured](#rust-vs-python-measured), and
the answer is more mixed than "Rust is faster". See
[Current state](#current-state) for what is still unfinished.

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

Which backend an engine uses is chosen per instance:

```python
storage_core.StorageEngine(config_path)                    # auto: Rust if built, else Python
storage_core.StorageEngine(config_path, backend="rust")    # Rust or an exception, never a fallback
storage_core.StorageEngine(config_path, backend="python")  # pure Python even when Rust is built
```

`TIERED_STORAGE_BACKEND=auto|rust|python` sets the same choice for every engine
that does not pass `backend=`. In `auto` mode a Rust engine that fails to
construct falls back to Python with a warning; `engine.backend` always says which
one an instance actually got.

The sentinel is a place where the two sides drift silently, and they did: an
earlier revision of `storage_core.py` checked for a class named `StorageEngine`,
which *neither* backend exports. `_rust_available` was therefore permanently
`False`, the Rust path was unreachable, and nothing failed — because nothing ran
it. Three further errors sat behind that dead gate: the wrong attribute name, a
`.new(...)` call where PyO3 exposes `#[new]` as the class constructor, and a
config *path* passed where the binding takes a config *dict*. Those were found
by review while the extension still could not be built. When it finally was, in
December 2026, running the branch for the first time found more; they are
listed [under Testing](#testing).

Two kinds of test now guard the seam. `tests/test_backend_resolution.py` parses
the Rust source and asserts that the sentinel matches the
`#[pyclass(name = ...)]` the bindings export, that the class is registered in
the module, that the module is named `rust_storage_core`, that the constructor
takes the dict shape the facade builds for it, and that exactly one
`#[pymodule]` is declared. It needs no toolchain, so it still guards the seam on
a machine that cannot build Rust. `tests/test_backend_parity.py` is the
behavioural check: it builds a Rust engine and a Python engine side by side and
runs the same operations through both.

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

### Building the Rust extension (optional)

The Python backend is fully functional without this step.

```bash
python scripts/build_rust_extension.py           # release build, for this interpreter
python -c "import storage_core; print(storage_core.active_backend())"   # -> rust
python scripts/build_rust_extension.py --clean   # remove it; back to the Python backend
```

`active_backend()` reports the selection made at import time; `engine.backend`
reports what a given instance actually got (see
[Backend resolution](#backend-resolution)).

The script runs `cargo build --release --features python-bindings` with
`PYO3_PYTHON` set to the interpreter running it, then copies the library to the
repository root as `rust_storage_core<EXT_SUFFIX>` (for example
`rust_storage_core.cp311-win_amd64.pyd`). Python prefers an extension module to a
`.py` file of the same name in the same directory, so from then on
`import rust_storage_core` loads the compiled engine. The file only loads in the
Python minor version it was built for; any other interpreter ignores it and uses
the Python backend.

`maturin develop` is not the route, and an earlier version of this README was
wrong to suggest it: it installs into site-packages, and whenever the repository
root is ahead of site-packages on `sys.path` — running from the root, and in the
test suite — `rust_storage_core.py` shadows the installed extension and the Rust
backend is never selected.

You need Rust (via rustup) and a native linker. What has actually been verified:
Windows 11, rustc 1.100.1 with the `x86_64-pc-windows-gnu` toolchain and
MinGW-w64 GCC 16 (its `dlltool` must be on `PATH`; PyO3 uses it to generate the
import library for `python3XX.dll`), against CPython 3.11.9. The MSVC build tools
are not needed. The script also knows the Linux and macOS library names, but it
has not been run on either, and no CI job builds the extension yet.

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
python -m pytest                                  # uses the Rust backend if it is built
REQUIRE_RUST_BACKEND=1 python -m pytest           # fail, not skip, if it is not
TIERED_STORAGE_BACKEND=rust python -m pytest      # every facade engine on Rust
TIERED_STORAGE_BACKEND=python python -m pytest    # every facade engine on Python
cargo test                                        # the Rust core's own unit tests
```

With the extension built, 157 tests pass on Python 3.11.9 in each of the three
backend modes (default, `TIERED_STORAGE_BACKEND=rust`, `=python`). Without it —
checked on Python 3.12.10, which cannot load the 3.11 extension, and the
situation in CI — 91 pass and `tests/test_backend_parity.py` is skipped as a
module. `cargo test` runs 13 Rust unit tests.

The suite covers engine round trips (including incompressible payloads and
checksum verification), tier placement rules, metadata durability across
restarts, every codec's round trip and reported metrics, tier prediction and
migration planning, backend selection and engine memoisation, and the full HTTP
surface via `TestClient`.

`tests/test_backend_parity.py` (66 tests) builds a Rust engine and a Python
engine in separate temporary directories, runs the same calls through the
public `StorageEngine` facade, and compares the results: every retrieved payload
byte for byte against the other backend and the original (empty, one byte,
either side of 1 KiB, every byte value, 256 KiB of random bytes, 1 MiB of JSON,
nested Unicode paths), the record fields both promise (size, tier, metadata,
access count, key set), tier placement by extension and by metadata hint,
unknown-ID behaviour, listing order and filters, deletion, statistics, and
access-based re-tiering. It asserts that the Rust engine really is the compiled
class, not a silent fallback, and that asking for `backend="rust"` raises
rather than degrading. What it deliberately does not compare, because the
backends differ by design: the codec (zstd in Rust; zlib, lzma or bz2 in Python)
and therefore the stored size, and the checksum (BLAKE3 in Rust, SHA-256 in
Python). The Rust backend also verifies the checksum on every read and the
Python backend does not; a test corrupts a stored byte to show Rust catches it.

Tests run entirely in `tmp_path` — nothing writes to a real storage directory.

Bugs found and fixed while building this out. Unless marked otherwise, each one
has a test that fails if the fix is reverted:

- `_store_single_file` fell through after a cache check and returned `None`,
  so every batch write silently stored nothing while reporting success.
  (`test_batch_store_writes_every_file`)
- The backend sentinel checked for a class name neither backend exports, making
  the Rust path permanently unreachable, with three more errors in the
  constructor call behind it (described [above](#backend-resolution)). Found by
  review, before the extension could be built. The guard added afterwards is the
  source-level consistency check, which fails if the Python and Rust names
  diverge again. (`tests/test_backend_resolution.py`)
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

Found the first time the Rust backend ran behind the interface:

- The Rust engine named each stored file after one UUID and gave its record
  another (`FileRecord::new` minted its own), so no lookup by ID could ever have
  found the file. Retrieve and delete by ID were `todo!()` stubs at the time,
  which is why nothing noticed. (`test_ids_are_distinct_uuids_and_name_the_stored_file`,
  Rust: `a_stored_object_can_be_found_and_read_by_id_alone`)
- The Rust store path chose the tier twice, with two different extension
  tables, and the second one won: the tier manager's (which matched the Python
  engine) was computed and then ignored, so `.png` landed in hot instead of warm,
  and the `metadata["tier"]` hint the Python engine honours was ignored too. Both
  now use one shared rule that matches the Python engine.
  (`test_both_backends_place_by_the_same_extension_rules`,
  `test_a_metadata_tier_hint_overrides_the_extension_in_both`)
- Metadata dicts were passed to Rust as Python's `repr` (`str(dict)`) and parsed
  as JSON, which fails for any dict containing a string, `None` or `True` — that
  is, nearly every dict. (`test_get_file_info_returns_the_stored_record`)
- The tier manager treated a tier it had no statistics for as full, so on an
  engine that had not been explicitly initialised every store failed with
  "insufficient space"; and when a tier really was full it logged "using another
  tier instead" and then used the full one. Found by review; not covered by a
  test.
- Each Rust retrieve re-read a metadata sidecar that the previous retrieve had
  just rewritten. In the first smoke run of the benchmark a 1 KiB Rust retrieve
  took 9–10 ms against the Python engine's 0.5–0.9 ms, and timing its steps
  showed nearly all of it was that one re-read of a freshly written file. The
  Python engine keeps its records in memory; the Rust engine now does the same,
  with the sidecars as the durable copy. Found by the benchmark during
  development (those numbers predate the fix and are not in the saved results);
  no test covers it.

## Benchmarks

```bash
python benchmarks/benchmark_storage.py                    # all suites
python benchmarks/benchmark_storage.py --suite codecs     # one suite
python benchmarks/benchmark_storage.py --json out.json    # machine-readable

python scripts/build_rust_extension.py                    # then:
python benchmarks/compare_backends.py                     # Rust vs Python, writes docs/
python benchmarks/compare_backends.py --quick             # smoke run, writes nothing
```

Measured results and the analysis of what they show are in
[`docs/benchmarks.md`](docs/benchmarks.md) (codecs, the Python engine) and
[`docs/backend-comparison.md`](docs/backend-comparison.md) (Rust against
Python). Every number there comes from a real verified operation, each document
on one machine that it records — they are a relative comparison, not a
capability claim.

### Rust vs Python, measured

`benchmarks/compare_backends.py` drives both backends through the same
`StorageEngine` facade on the same payloads: JSON-lines text (compressible) and
random bytes (incompressible), at 1 KiB, 64 KiB, 1 MiB and 8 MiB. *Store* writes a
new object (checksum, compress, data file, JSON metadata sidecar); *retrieve*
reads one back (decompress, update its access count, rewrite the sidecar). The
Python engine is measured twice: in its default `auto` mode, which compresses
with zlib, lzma and bz2 and keeps the smallest, and with zlib alone, its fastest
codec. Each cell is the median of 10–200 single-operation timings after
discarded warm-ups, with the three engines interleaved round-robin, a release
build of the extension, and every retrieved payload compared byte for byte.

Medians from the run in [`docs/backend-comparison.md`](docs/backend-comparison.md)
(Intel Core Ultra 5 322, 6 logical cores, Windows 11 build 26300 — which Python
3.11 reports as `Windows-10-10.0.26300` — CPython 3.11.9, rustc 1.100.1, an
ordinary desktop session rather than an isolated machine):

| Payload | Size | Store: Rust | Python zlib | Python auto | Retrieve: Rust | Python zlib | Python auto | `auto` chose |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| text | 1 KiB | 1.5 ms | 1.5 ms | 1.8 ms | 685 µs | 650 µs | 789 µs | zlib |
| text | 64 KiB | 1.8 ms | 3.1 ms | 30.9 ms | 896 µs | 649 µs | 2.0 ms | bz2 |
| text | 1 MiB | 5.3 ms | 22.3 ms | 552.5 ms | 2.8 ms | 3.5 ms | 17.6 ms | bz2 |
| text | 8 MiB | 28.4 ms | 165.6 ms | 5,294.3 ms | 19.8 ms | 21.4 ms | 179.5 ms | bz2 |
| random | 1 KiB | 1.5 ms | 1.4 ms | 2.1 ms | 638 µs | 526 µs | 716 µs | zlib |
| random | 64 KiB | 1.8 ms | 3.4 ms | 25.1 ms | 782 µs | 446 µs | 706 µs | zlib |
| random | 1 MiB | 4.2 ms | 31.8 ms | 326.2 ms | 2.9 ms | 1.7 ms | 2.8 ms | lzma |
| random | 8 MiB | 21.6 ms | 248.3 ms | 3,857.3 ms | 17.7 ms | 13.8 ms | 21.0 ms | lzma |

What that shows (Rust always stored with zstd; ratios are the Python median
over the Rust median, so above 1 means Rust was faster):

- **Store, 64 KiB and up: Rust is faster** — 1.7–11x faster than the Python
  engine with zlib, and about 14–190x faster than its default `auto` mode.
- **Store, 1 KiB: no real difference.** Rust's median was 3–4% slower than
  Python with zlib, well inside the spread of the timings. At this size the
  payload barely matters — going from 1 KiB to 64 KiB adds about 0.3 ms to
  Rust's store — so both engines are paying mostly fixed per-object costs: two
  new files and the bookkeeping around them.
- **Retrieve: Rust is mostly not faster than Python with zlib.** It was slower
  in 6 of the 8 cells (0.57–0.95x) and faster only on text at 1 MiB (1.24x) and
  8 MiB (1.08x). Against `auto` it is 0.9–1.2x on random data and at 1 KiB, and
  2–9x on text of 64 KiB and up, where `auto` had stored with bz2, which is slow
  to decompress.

Why, as far as the evidence goes. Every codec involved is a compiled C library
in both engines — Python's `zlib`, `lzma` and `bz2` modules and the Rust `zstd`
crate all wrap C — so the store gap most plausibly comes from codec choice
(zstd level 3 against zlib level 6, or against running three codecs) rather than
from Rust code outrunning Python code. That is an inference, not a measurement:
the benchmark does not run zstd from Python. On retrieve, the Rust engine does
work the Python engine skips: it verifies a BLAKE3 checksum over the whole
payload on every read, copies the result into a Python `bytes` object, and
routes each file operation through tokio's blocking thread pool. Those costs
have not been measured separately.

A second full run of the same code on the same machine
([`docs/backend-comparison-run2.json`](docs/backend-comparison-run2.json), from
before the script recorded codecs) gave the same picture. One ratio changed
side: 1 KiB of text, store against `auto`, went from 1.20x to 0.98x. The largest
other change was 64 KiB of random data, retrieve against zlib: 0.57x, then
0.73x. Read the ratios as rough magnitudes. Encryption is not compared: neither
engine encrypts what it stores.

## Current state

Honest inventory of what is and is not finished:

**Working and tested.** Python storage engine, tiering rules, `auto` and
explicit compression, checksums, metadata durability, batch writes, the
adaptive tier planner, the parallel compression optimizer, the HTTP control
plane.

**Working but untested.** `storage_manager.py` and `monitoring/performance_monitor.py`
(~1,200 of the ~4,400 Python lines) have no test coverage at all. They run, and the
control plane uses them, but nothing pins their behaviour — treat them as the least
trustworthy code here. `StorageStats.compression_ratio` in `storage_manager.py` is
also mislabelled: it reports the *fraction of files compressed*, not a size ratio.

**Integrated and tested, with gaps.** The Rust core (`rust_core/`, ~6,200
lines: storage engine, compression, AES-256-GCM crypto, backup, serialization,
PyO3 bindings). It was first published without ever having been compiled: no
native linker was available on the machine used to prepare this repository. In
December 2026 it went through the compiler for the first time (Rust 1.100,
`x86_64-pc-windows-gnu`). The first `cargo check` reported 98 errors: error
variants and config fields that had drifted apart between modules, crate
features the source relied on but the manifest never enabled, and a handful of
borrow-checker faults. The PyO3 bindings then failed with 16 more against the
PyO3 0.19 API; they were rewritten for PyO3 0.30. Retrieve and delete by ID,
which were `todo!()` stubs, now work through a metadata index. The extension
builds, loads, is selected by `storage_core`, and passes the parity suite
described under [Testing](#testing).

Still not done in the Rust core:

- **Encryption is not wired in.** `crypto.rs` (AES-256-GCM, key derivation, RSA)
  compiles, but nothing on the store or retrieve path calls it.
- **Backups are mostly stubs.** Scheduling only logs, and copying a file to a
  backup destination only logs and returns its size.
- **Capacity-driven tier moves are placeholders.** Access-based re-tiering works
  (it is the Python engine's rule); moving the oldest files out of a full tier
  does nothing yet.
- **The Parquet paths in `serialization.rs`** are unimplemented.
- **Verified on one platform.** Windows 11 with the GNU toolchain and CPython
  3.11 only. CI runs the Python suite on Linux without building the extension,
  so the parity tests are skipped there.

**Known weaknesses.** The `auto` compression mode is slow by construction, for
reasons documented in the benchmark notes. Metadata lives in one JSON file per
object, which both engines read into memory at startup: startup is O(n), there
is no persistent index, and two engines on the same directory do not see each
other's deletions. The control plane has no authentication. Neither backend
encrypts stored objects.

## License

MIT — see [LICENSE](LICENSE).
