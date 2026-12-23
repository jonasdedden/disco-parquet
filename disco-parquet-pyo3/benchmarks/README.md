# Benchmarks: disco-parquet vs. PyArrow vs. arro3 vs. DuckDB

[![disco-parquet is on the time/CPU/memory frontier in every workload measured](runs/2026-12-22/constellation.svg)](runs/2026-12-22/README.md)

**[216 workloads: tasks, inputs and environments](runs/2026-12-22/README.md)**
· [Earlier report, with the controls behind the harness](runs/2026-12-21/README.md)

`python -m benchmarks` (or `just bench`, which builds a release build first) times reading and
writing Parquet with disco-parquet, [pyarrow](https://arrow.apache.org/docs/python/parquet.html),
[arro3](https://kylebarron.dev/arro3/) and [DuckDB](https://duckdb.org/docs/stable/clients/python/overview) on several kinds of storage, and writes a Markdown report and
the raw measurements to `benchmarks/results/`.

```sh
just bench                                   # everything, with the defaults below
just bench --rows 500000 --repeat 3          # smaller and quicker
just bench --filter 's3\+' --rtt-ms 5,50     # only S3 behind latency, at two round-trip times
just bench --operations read_file,write_file --libraries disco-parquet,pyarrow
just bench --list                            # the cases, without running them
```

`tests/test_benchmarks.py` runs every case once on a tiny table and checks what it read or wrote
against pyarrow, so the libraries are known to do the same work.

## What is measured

Each `--trials` round runs the cases serially in a different, seeded random order. Each case gets
a fresh process, one warm-up, then `--repeat` timed runs (fewer after `--max-seconds`). The report
uses the median of each process's medians, so a process with more repetitions does not get more
weight. A failed trial fails the case, even if other trials succeeded. Also measured:

- the time to the first batch for streaming reads
- CPU-seconds summed over worker threads, excluding servers and proxies
- peak resident growth: on Linux, reset `VmHWM` once per worker, then subtract `VmRSS` after
  imports and preparation from the high-water mark over warm-up and all invocations. Both absolute
  values are in `results.json`. This is neither live allocation size nor total process memory.
  Writers use an uncompressed, memory-mapped Arrow IPC input, touched before the baseline, rather
  than decoding Parquet with one of the competitors and reusing its allocator's free blocks.
- the number of calls made on a Python file-like

The data is a table of 8 columns of mixed types: integers, floats, booleans, timestamps, two string
columns and a float column with nulls. pyarrow writes it, snappy-compressed, as:

- one file holding the whole table
- a dataset of `--dataset-files` files
- a dataset of `--small-files` small files, where per-file overhead dominates

### Operations

| operation | what it does |
|---|---|
| `read_file` | read a whole file into a table |
| `stream_file` | iterate over a file's record batches; also the time to the first batch |
| `read_metadata` | open a file and read its footer |
| `read_columns` | read 2 of the 8 columns |
| `read_row_group` | read the last row group |
| `read_dataset` | read the dataset of large files into one table |
| `read_small_files` | read the dataset of small files into one table |
| `stream_dataset` | iterate over the record batches of the dataset of large files |
| `write_file` | write the table to one file |
| `write_dataset` | write the table as `--dataset-files` files |

### Storage

| storage | what it is |
|---|---|
| `local` | a file path |
| `memory` | the file's bytes, already in memory (`bytes` / `pyarrow.BufferReader`) |
| `bytesio` | an `io.BytesIO` |
| `file` | a file from `open()` |
| `pipe` | a pipe, which cannot seek: libraries that have to are given its contents in a `BytesIO` |
| `pyfile` | a file object implemented in Python, so every read or write runs Python code |
| `pyfile+Nms` | the same, sleeping N ms per call, like a file-like over a network (`--pyfile-delay-ms`) |
| `http` | a local HTTP server with range requests and keep-alive |
| `s3` | a local S3 server: [versitygw](https://github.com/versity/versitygw) from the `PATH` or at `VERSITYGW`, else in a container if podman or docker is available, otherwise moto (`--s3`) |
| `http+Nms`, `s3+Nms` | the same behind a proxy adding N ms of round-trip time (`--rtt-ms`) |

The proxy delays every chunk of data by half the round-trip time in each direction, without limiting
bandwidth, and makes a new connection wait one round trip, like a TCP handshake. Real networks also
limit bandwidth and lose packets, which this doesn't simulate.

## How each library is used

Compression is Snappy. The requested row group is `--row-group-size` rows (capped to the rows
per output file for dataset writes); streaming batches are `--batch-size` rows. The benchmark
times opening a new remote client as well as opening the file. The servers and proxies persist.

Every library does every task it can do with a few plain calls, as its users would write them, all in
[cases.py](cases.py).

- **pyarrow:**
  - `pyarrow.parquet.read_table` / `ParquetFile` / `write_table`, and `pyarrow.dataset`.
  - S3 goes through `pyarrow.fs.S3FileSystem`.
  - HTTP goes through fsspec's `HTTPFileSystem`, which is what pyarrow's documentation points to,
    since pyarrow has no HTTP filesystem of its own.
- **arro3:**
  - `arro3.io.read_parquet` / `write_parquet`, and `read_parquet_async` with an `arro3.io.store`
    store for whole files from HTTP and S3.
  - Streams from HTTP and S3 go through `obstore.open_reader`, since arro3 reads remote files only
    whole. Files for S3 are encoded in memory and uploaded with `obstore.put`.
  - It cannot select columns, so reading 2 of them reads all and drops the others. Metadata is the
    schema only.
  - It has no datasets: files are read from a thread pool, or at once with `asyncio.gather` from S3,
    and streamed and written one after another.
  - Not included: row groups, which it cannot select.
- **DuckDB:**
  - `read_parquet` to an Arrow table or a `RecordBatchReader`, and `COPY ... TO` for writing.
  - HTTP and S3 go through its `httpfs` extension, with the connection made inside the timed code.
    DuckDB downloads the extension once; without it, those cases fail.
  - Its cache of file contents is off, as every run stands for a first read.
  - Metadata is a `count(*)`, which only reads the footer. A row group is selected by the range of
    its `file_row_number`.
  - File objects are registered with fsspec by DuckDB, which also writes to a `BytesIO` through
    fsspec's memory filesystem.
  - Not included: writing to other file objects, and row groups of file objects.
- **disco-parquet:**
  - `ParquetFile`, `ParquetDataset`, `ParquetFileWriter` and `ParquetDatasetWriter`, with
    `storage_options` for HTTP and S3.

Besides each library's defaults, some other configurations are libraries of their own:

| library | configuration |
|---|---|
| `pyarrow-system` | `pyarrow.set_memory_pool(pyarrow.system_memory_pool())` (the default pool is mimalloc) |
| `pyarrow-jemalloc` | the jemalloc pool |
| `pyarrow-lowmem` | the system pool and `pyarrow.set_cpu_count(1)` |
| `disco-parquet-lowmem` | the settings below |

### disco-parquet for less memory

`disco-parquet-lowmem` uses the arguments that save most of the memory without giving up an order of
magnitude of speed:

| class | source | arguments | why |
|---|---|---|---|
| `ParquetFile` | local, file objects | `max_concurrent_io_ops=1`, `read_ahead_batches=0`, `read_ahead_bytes=0` | one column is decoded at a time, and nothing before it is asked for |
| `ParquetFile` | HTTP, S3 | `read_ahead_bytes=8 MiB` | with 0, small row groups are fetched one by one: 1.5 s instead of 0.5 s at 20 ms, for 6 MiB less |
| `ParquetDataset` | local | `prefetch_files=0`, `read_ahead_batches=0` | no file is opened before it is needed |
| `ParquetDataset` | S3 | `prefetch_files=0`, `read_ahead_bytes=8 MiB`, `max_concurrent_io_ops=32` | with 1, 100 small files took 2.1 s instead of 0.1 s at 20 ms, for 5 MiB less |
| `ParquetFileWriter` | all | `max_concurrent_io_ops=1` | one part is uploaded at a time |
| `ParquetDatasetWriter` | all | `max_concurrent_io_ops=1`, `max_concurrent_files=1` | one file is encoded at a time |

Setting everything to its lowest is no good alternative: reading a whole file from S3 with a single
request at a time takes 2.3 times as long and more memory, not less.

## Plots

`python -m benchmarks.frontier RUN_DIRECTORY` measures every scenario of the
[report](runs/2026-12-23/README.md) (about two and a half hours), or only those named after it, and
`python -m benchmarks.plot_frontier RUN_DIRECTORY` draws its charts and tables. The scenarios vary
what `--table` (mixed, wide, text, nested), `--rows`, `--row-group-size`, `--cpus`, `--rtt-ms`,
`--pyfile-delay-ms` and `--busy` (another Python thread that never pauses) set.

`python -m benchmarks.plot runs/2026-12-21` regenerates the five annotated SVGs and the full
table from the audit's `results.json` and `controls.json`. No plotting dependency is needed.
See the report for the exact commands, variant filter and the distinction between Pareto
membership and a clear separation across process trials.

## Caveats

- Everything runs on one machine.
  - The local servers are fast but not free. The HTTP server is Python's `http.server` (using
    `sendfile`), and the latency proxy is a Python asyncio process, so throughput through the proxy
    is bounded by it.
  - Compare the libraries against each other, not the absolute numbers against a real network.
- Local reads come from the page cache after the warm-up run.
- pyarrow sometimes aborts at interpreter exit after reading from a Python file object ("terminate
  called without an active exception"), so the worker process exits without interpreter teardown.
