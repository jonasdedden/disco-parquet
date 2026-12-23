# 322 workloads, 2026-12-23

![On the frontier in 320 of 322 workloads](constellation.svg)

disco-parquet with its defaults is on the wall time / CPU time / peak memory frontier in 320 of 322 workloads: in
those, neither PyArrow, arro3 nor DuckDB was at least as good in all three. That alone is a low bar, since the best in
one of them is on the frontier, so also:

- **It is ahead of every rival in all three at once in 171 workloads**, and in at least two in 294.
- With only wall time and memory counted it is on the frontier in 318, with only wall and CPU time in 316.
- Against each rival, even its worst process beats their best by more than 5% in at least one metric in 302.

| Rival | Workloads | Its wall time | Its CPU time | Its memory | Faster than disco-parquet in |
|---|---:|---:|---:|---:|---:|
| PyArrow | 322 | 1.6× | 1.4× | 1.9× | 20 |
| DuckDB | 280 | 2.3× | 2.1× | 2.3× | 8 |
| arro3 | 235 | 3.5× | 1.5× | 1.1× | 5 |

The ratios are medians of what each takes relative to disco-parquet.

[Every number](tables.md)  ·  [Raw measurements](results.json)

## Where disco-parquet loses

**Next to a busy Python thread, reads and streams take 1.7 to 2.6 times as long as with PyArrow.** Both workloads off the
frontier are here: arro3 streams the local file in 205 ms against 507 ms, with less memory and CPU time.

| Local file, another thread running Python code all the time | disco-parquet | PyArrow | arro3 | DuckDB |
|---|---:|---:|---:|---:|
| Read | 237 ms | 91 ms | 144 ms | 197 ms |
| Stream | 507 ms | 302 ms | 205 ms | 209 ms |
| Write | 100 ms | 699 ms | 552 ms | 238 ms |

Such a thread gives up the interpreter's lock only every 5 ms, so what counts is how often a library has to get it
back. By how the time grows with that interval, disco-parquet waits for it about 33 times to return this table and
PyArrow about 7 times, as every record batch of the table is handed over on its own. Handing over the same data
as one Arrow stream (`pyarrow.RecordBatchReader.from_stream(file.read_row_batches()).read_all()`) takes about 4 waits
and 79 ms, less than PyArrow, so this can be fixed in the library.

**PyArrow streams a dataset faster** in 7 of 21 workloads: 46 ms against 60 ms locally and 70 ms against 97 ms on S3,
with 4.8 and 1.4 times the memory. With 16k-row groups on S3 at 20 ms, it is 273 ms against 343 ms.

Smaller losses:

- DuckDB reads 100 small local files of 100 columns in 65 ms against 86 ms, with twice the memory.
- PyArrow reads 2 columns from a buffer in 7 ms against 8 ms. Its other wins are within 2%.
- **Memory** of writing one file is higher where row groups are large or have many columns, as their columns are
  encoded in parallel: 81 MiB against PyArrow's 29 MiB for 100 columns, and 143 MiB against 59 MiB for 1M-row groups.
- arro3 uses one thread, and needs less memory in 108 of its 235 workloads, but is faster in none without the busy
  thread, other than by 2% for the metadata of one file.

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
magnitude slower: it takes at most 4.7 times as long as the defaults. It needs the least memory of all in 236 of 322
workloads, and in 291 if arro3 is left out. It is still faster than PyArrow in 200, and than arro3 in 227 of 235.

| Task (median) | Memory, defaults | Memory, PyArrow | Time, to the defaults | Time, to PyArrow |
|---|---:|---:|---:|---:|
| Stream dataset | 2.1× | 4.0× | 2.0× | 1.6× |
| Write dataset | 1.6× | 10× | 2.0× | 0.7× |
| Stream file | 1.5× | 5.1× | 1.8× | 1.4× |
| Small files | 1.3× | 1.5× | 1.1× | 0.2× |
| Read file | 1.1× | 2.0× | 2.0× | 2.1× |
| 2 columns | 1.1× | 2.4× | 1.4× | 1.0× |
| Write file | 1.1× | 2.2× | 1.0× | 0.2× |
| Read dataset | 1.0× | 1.5× | 1.0× | 0.8× |

The memory columns are what the others take relative to these settings, the time columns what these settings take
relative to the others.

- They are worth it for **streaming and writing**: streaming 8M rows from a local file holds 30 MiB, against 44 MiB with the
  defaults and 695 MiB for PyArrow, and writing a dataset to S3 at 20 ms 41 MiB against 70 MiB and 411 MiB.
- They are not for **reading whole files**, where the table itself is most of the memory: 207 MiB instead of 223 MiB,
  in 3.2 times the time. For 8M rows they even took more, 966 MiB against 876 MiB. Stream those instead.
- arro3 is at least as good in all three metrics in 2 workloads: reading a local file of 100 columns, and streaming
  a local file of long text.

## Latency, cores and row groups

![Sweeps over round-trip time, time per call of a file object, CPUs and row group size](sweeps.svg)

## What the last pull requests changed

![Time, CPU and memory of disco-parquet before #40, and with #49, #50 and #51](progress.svg)

Over these 64 workloads, the median wall time is 0.69 times what it was before #40.

- **Up to #49**: columns are encoded and decoded in parallel, and small row groups are fetched together.
- **#50** reads ahead from file objects and shares a `BytesIO` instead of copying it. 100 columns stream from a
  `BytesIO` in 45 ms instead of 86 ms, and from a Python file object in 62 ms instead of 91 ms.
- **#51** reads more at once where calls are slow. A Python file object with 16k-row groups and 20 ms per call is read in
  148 ms instead of 2,545 ms with #49, against 144 ms for PyArrow.
- **What they cost**: streaming those 16k-row groups from a Python file object holds 43 MiB instead of 23 MiB, and 116 MiB
  instead of 22 MiB with slow calls. Reading 2 columns of them takes 20 ms instead of 15 ms since #50, when calls are
  fast.

## How it was measured

- disco-parquet at `main` 3096a3e (#51, a release build), PyArrow 27.0.0 (fsspec 2026.9.0 for HTTP), arro3 0.9.1 (obstore
  0.12.1), DuckDB 2.0.1 (without its external file cache, with `httpfs`).
- A virtual machine with 4 CPUs of an Intel Xeon and 15 GiB of memory, Linux 6.18. S3 is a local versitygw, HTTP a local
  server; `+20 ms` and `+100 ms` add that round-trip time through a proxy that does not limit bandwidth.
- Every number is the median of 3 fresh processes, each the median of up to 3 runs after a warm-up, with the
  cases in another random order each round. Clients are created inside the timed code for every library. Versions
  of disco-parquet are measured 4 times instead, each once in every position, as the machine's speed drifts.
- Peak memory is resident memory above the prepared process. Local reads come from the page cache.
- "1 CPU" and "2 CPUs" pin the measured process only, not the servers. The CPU time of the busy thread is not counted.
- The waits for the interpreter's lock are estimated from the wall time at switch intervals of 0.5, 5 and 10 ms.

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
python -m benchmarks.frontier RUN_DIRECTORY "before #40=BUILD" "#49=BUILD" "#50=BUILD" "#51=BUILD"
python -m benchmarks.plot_frontier RUN_DIRECTORY
```
