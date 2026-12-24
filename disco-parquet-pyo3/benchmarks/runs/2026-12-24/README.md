# 325 workloads, 2026-12-24

![On the frontier in 322 of 325 workloads](constellation.svg)

disco-parquet with its defaults is on the wall time / CPU time / peak memory frontier in 322 of 325 workloads: in
those, neither PyArrow, arro3 nor DuckDB was at least as good in all three. That alone is a low bar, since the best in
one of them is on the frontier, so also:

- **It is ahead of every rival in all three at once in 165 workloads**, and in at least two in 298.
- With only wall time and memory counted it is on the frontier in 322, with only wall and CPU time in 322.
- Against each rival, even its worst process beats their best by more than 5% in at least one metric in 301.

| Rival | Workloads | Its wall time | Its CPU time | Its memory | Faster than disco-parquet in |
|---|---:|---:|---:|---:|---:|
| PyArrow | 325 | 1.6× | 1.4× | 1.8× | 11 |
| DuckDB | 283 | 2.3× | 2.1× | 2.2× | 4 |
| arro3 | 238 | 3.7× | 1.5× | 0.9× | 3 |

The ratios are medians of what each takes relative to disco-parquet. Its own memory is overstated by 1 to 3 MiB
in this run, which matters where little is needed: see [how it was measured](#how-it-was-measured).

[Every number](tables.md)  ·  [Raw measurements](results.json)

## Where disco-parquet loses

**PyArrow streams a dataset faster** in 7 of 22 workloads: 50 ms against 61 ms locally and 73 ms against 104 ms on S3,
with 4.8 and 1.5 times the memory. With 16k-row groups on S3 at 20 ms, it is 271 ms against 331 ms.

**Next to a busy Python thread, streams are the weak spot left.** Whole tables, datasets and small files are now read
faster than with any rival, and so is a single file streamed from a path or a `BytesIO`. But PyArrow streams from a
Python file object in 0.7 times the time, and all three rivals stream the dataset faster. arro3 does that with less
memory too, so it is the one workload off the frontier that takes more than a millisecond.

| Local file, another thread running Python code all the time | disco-parquet | PyArrow | arro3 | DuckDB |
|---|---:|---:|---:|---:|
| Read a file | 70 ms | 91 ms | 146 ms | 187 ms |
| Read a dataset | 68 ms | 96 ms | 254 ms | 204 ms |
| Read 100 small files | 30 ms | 58 ms | 275 ms | 548 ms |
| Stream a file | 189 ms | 306 ms | 203 ms | 213 ms |
| Stream a dataset | 239 ms | 187 ms | 229 ms | 216 ms |
| Stream a Python file object | 486 ms | 357 ms | | |
| Write a file | 99 ms | 729 ms | 551 ms | 249 ms |

Such a thread gives up the interpreter's lock only every 5 ms, so what counts is how often a library has to get it
back. A stream has to for each batch that is not decoded yet, and for each read from a Python file object.

Smaller losses:

- DuckDB reads 100 small local files of 100 columns in 64 ms against 72 ms, with twice the memory, and writes to a
  `BytesIO` next to the busy thread in 242 ms against 286 ms, with seven times the memory.
- arro3 reads the metadata of a local file faster in 2 workloads, by at most 0.1 ms.
- PyArrow streams a local dataset of 1M-row groups in 45 ms against 50 ms. Its other wins are within 4%.
- **Memory** of writing one file is higher where row groups are large or have many columns, as their columns are
  encoded in parallel: 82 MiB against PyArrow's 29 MiB for 100 columns, and 130 MiB against 59 MiB for 1M-row groups.
- arro3 uses one thread, and needs less memory in 139 of its 238 workloads.

## Task by task

![Wall time against memory for 71 tasks and storages](wall.svg)

## Every input and environment, against PyArrow

![Ratio of PyArrow to disco-parquet in wall time, CPU time and memory](atlas.svg)

disco-parquet is the fastest writer in 54 of the 55 workloads that write, and 1.2 to 43 times as fast as PyArrow. The
exception is DuckDB writing to memory next to the busy thread.

## For less memory

![Memory and time of the low-memory settings, per task](memory.svg)

The defaults trade some memory for speed. `disco-parquet-lowmem` uses
[the settings that save most of it](../../README.md#disco-parquet-for-less-memory) without becoming an order of
magnitude slower: it takes at most 4.7 times as long as the defaults. It needs the least memory of all in 206 of 325
workloads, and in 281 if arro3 is left out. It is still faster than PyArrow in 207, and than arro3 in 232 of 238.

| Task (median) | Memory, defaults | Memory, PyArrow | Time, to the defaults | Time, to PyArrow |
|---|---:|---:|---:|---:|
| Stream dataset | 2.1× | 3.9× | 2.0× | 1.6× |
| Write dataset | 1.6× | 9.4× | 2.0× | 0.7× |
| Stream file | 1.5× | 4.9× | 1.8× | 1.4× |
| Small files | 1.3× | 1.4× | 1.1× | 0.3× |
| Read file | 1.1× | 2.0× | 2.5× | 2.0× |
| 2 columns | 1.1× | 2.3× | 1.4× | 0.9× |
| Write file | 1.0× | 2.1× | 1.0× | 0.2× |
| Read dataset | 1.0× | 1.5× | 1.0× | 0.8× |

The memory columns are what the others take relative to these settings, the time columns what these settings take
relative to the others.

- They are worth it for **streaming and writing**: streaming 8M rows from a local file holds 32 MiB, against 46 MiB with the
  defaults and 531 MiB for PyArrow, and writing a dataset to S3 at 20 ms 44 MiB against 70 MiB and 410 MiB.
- They are not for **reading whole files**, where the table itself is most of the memory: 206 MiB instead of 227 MiB,
  in 3.4 times the time. For 8M rows they even took more, 896 MiB against 876 MiB. Stream those instead.
- arro3 is at least as good in all three metrics in 2 workloads: streaming a local dataset of long text, and the
  metadata of a file with 16k-row groups.

## Latency, cores and row groups

![Sweeps over round-trip time, time per call of a file object, CPUs and row group size](sweeps.svg)

## What the last pull requests changed

![Time, CPU and memory of disco-parquet before #40, and with #49, #51 and #52](progress.svg)

Over the 64 of these workloads without a busy thread, the median wall time is 0.68 times what it was before #40.

- **Up to #49**: columns are encoded and decoded in parallel, and small row groups are fetched together.
- **#50 and #51** read ahead from file objects, and more at once where calls are slow. 100 columns stream from a
  `BytesIO` in 42 ms instead of 85 ms, and a Python file object with 16k-row groups and 20 ms per call is read in
  149 ms instead of 2,544 ms.
- **#52** waits less for the interpreter's lock. Next to a busy thread, a local file is read in 77 ms instead of 247 ms and
  streamed in 185 ms instead of 502 ms, and 100 small files are read in 28 ms instead of 1,193 ms. Without such a thread,
  time and memory are the same.
- **What they cost**: streaming those 16k-row groups from a Python file object holds 44 MiB instead of 23 MiB with #49,
  and 115 MiB instead of 20 MiB with slow calls. Reading 2 columns of them takes 20 ms instead of 15 ms when calls are
  fast.

## How it was measured

- disco-parquet at `main` 37734c4 (#52, a release build with pyo3-io 163f69a), PyArrow 27.0.0 (fsspec 2026.9.0 for HTTP), arro3 0.9.1 (obstore
  0.12.1), DuckDB 2.0.1 (without its external file cache, with `httpfs`).
- A virtual machine with 4 CPUs of an Intel Xeon and 15 GiB of memory, Linux 6.18. S3 is a local versitygw, HTTP a local
  server; `+20 ms` and `+100 ms` add that round-trip time through a proxy that does not limit bandwidth.
- Every number is the median of 3 fresh processes, each the median of up to 3 runs after a warm-up, with the
  cases in another random order each round. Clients are created inside the timed code for every library. Versions
  of disco-parquet are measured 4 times instead, each once in every position, as the machine's speed drifts.
- Peak memory is resident memory above the prepared process. Local reads come from the page cache.
- That includes the pages of the library's own file, and how many of them the kernel maps at once depends on how the
  file lies in the page cache. The build measured here was unlucky: a fresh copy of the same file takes 1 to 3 MiB
  less in small workloads. Its numbers are left as measured. With 2 MiB less, the low-memory settings would
  need the least memory in 226 workloads instead of 206. The versions above were compared with fresh copies of each.
- "1 CPU" and "2 CPUs" pin the measured process only, not the servers. The CPU time of the busy thread is not counted.

| Input | Rows | Row group | File by PyArrow | Columns |
|---|---:|---:|---:|---|
| Default | 2,000,000 | 131,072 | 90 MiB | 8 of mixed types |
| 100 columns | 200,000 | 50,000 | 159 MiB | 49 integers, 50 floats, 1 string |
| Long text | 500,000 | 131,072 | 28 MiB | URLs and messages of about 100 characters |
| Nested | 500,000 | 131,072 | 52 MiB | lists, structs and lists of structs |
| 8M rows | 8,000,000 | 131,072 | 361 MiB | 8 of mixed types |

Every library does what it can with [a few plain calls](../../README.md#how-each-library-is-used). What is missing:

- arro3 cannot select row groups. DuckDB cannot select those of a file object, nor write to one that is not a
  `BytesIO`.
- arro3 and DuckDB make some 4,000 to 12,000 calls to read one file object, and arro3 as many requests to stream a remote file.
  At 20 ms each, one run takes minutes. So they read file objects with at most 1 ms per call (4 and 12 s, against
  0.06 s for disco-parquet and PyArrow), and arro3 streams remote files for the default input only (5 to 48 s).
- Next to the busy thread, they are measured with a path and a `BytesIO`, for the same reason.

```sh
REVISION=$(git rev-parse --short HEAD) python -m benchmarks.frontier RUN_DIRECTORY
python -m benchmarks.frontier RUN_DIRECTORY "before #40=BUILD" "#49=BUILD" "#51=BUILD" "#52=BUILD"
python -m benchmarks.plot_frontier RUN_DIRECTORY
```
