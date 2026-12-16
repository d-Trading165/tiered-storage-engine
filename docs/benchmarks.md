# Benchmark results

Produced by `python benchmarks/benchmark_storage.py --json docs/benchmark-results.json`.
The raw output is in [`benchmark-results.json`](benchmark-results.json).

Every figure below comes from a real operation. Payloads are really compressed,
written to disk, read back and byte-compared; the harness raises if a round trip
does not reproduce the input exactly. Nothing is simulated.

## Environment

| | |
|---|---|
| Backend | `python` (produced before the Rust extension was built — see [Rust core](#note-on-the-rust-core)) |
| Python | 3.11.9 |
| CPU | Intel64 Family 6 Model 142 (8 logical cores) |
| OS | Windows 10 |
| Repetitions | 3 per measurement, median reported |

These are single-machine numbers on a laptop-class CPU. Read them as a relative
comparison between codecs and payload sizes, not as an absolute capability claim.

## Codec comparison

4 MiB payload, 60% repeated text and 40% random bytes, each codec verified by a
full compress/decompress round trip.

| Codec | Ratio | Compress MB/s | Decompress MB/s |
|---|---:|---:|---:|
| zstd | 2.499 | 386.98 | 1044.25 |
| lz4 | 2.483 | 1323.23 | 824.42 |
| brotli | 2.500 | 70.34 | 178.79 |
| gzip | 2.487 | 44.96 | 458.00 |
| lzma | 2.498 | 6.52 | 177.28 |
| snappy | 2.333 | 1878.99 | 1037.83 |
| blosc2 | 2.491 | 1284.03 | 1846.30 |

The spread in ratio across codecs is under 8% on this payload, while compression
speed spans more than two orders of magnitude. For this data shape the ratio is
essentially set by the payload's entropy, so codec choice is almost entirely a
throughput decision. The fastest codec here compresses about 290x faster than
the slowest for a ratio difference of 6.6%.

## Engine round trip

Store and retrieve through `storage_core.StorageEngine` with the default
`"auto"` compression setting.

| Payload | Store MB/s | Retrieve MB/s | Ratio | Codec chosen |
|---:|---:|---:|---:|---|
| 0.1 MB | 1.56 | 71.61 | 1.983 | zlib |
| 1 MB | 2.23 | 100.72 | 1.996 | lzma |
| 5 MB | 1.70 | 111.88 | 1.999 | lzma |
| 10 MB | 1.59 | 140.87 | 1.999 | lzma |

### What these numbers show

Store throughput is roughly 45–89x slower than retrieve, and it does not improve
with payload size. The cause is visible in `RustStorageCore._compress_data`:
in `"auto"` mode the engine compresses the payload three separate times — with
zlib, lzma and bz2 — and keeps whichever produced the smallest output. It scores
candidates on ratio alone and never considers time.

The codec table above shows what that costs. lzma wins the ratio contest by a
fraction of a percent (2.498 vs zstd's 2.499) and is about 59x slower to
compress. Paying three compression passes to select the slowest codec by a
margin that rounds to zero is the dominant cost in the write path.

This is a known weakness, not a tuned result. Setting `compression.algorithm` to
a specific codec in the engine config skips the selection pass entirely. The
`parallel_compression_optimizer` module addresses the same problem properly: it
runs candidate codecs concurrently and scores them on a weighted combination of
ratio *and* speed rather than ratio alone.

## Batch writes

Small JSON objects (~430 bytes each) written through `store_files_batch`, which
fans out across a thread pool.

| Objects | Median seconds | Objects/s |
|---:|---:|---:|
| 50 | 0.089 | 559.4 |
| 200 | 0.417 | 479.4 |

Throughput is roughly flat with batch size. Each object costs a SHA-256
checksum, a compression pass, a file write and a separate JSON metadata write —
so per-object filesystem overhead dominates, and thread-pool parallelism does
not recover it because the work is I/O-bound on the same disk.

## Note on the Rust core

These results are from the pure-Python backend, on a different machine, before
the Rust core had been compiled. The Rust core has since been built as an
extension and measured against the Python engine on the same workloads; that
comparison is in [`backend-comparison.md`](backend-comparison.md), and its
reading is in the README under "Rust vs Python, measured".

`benchmark_storage.py` uses whichever backend `storage_core` selects, so with the
extension built it now measures Rust. To reproduce the Python figures above, run
it with `TIERED_STORAGE_BACKEND=python`.
