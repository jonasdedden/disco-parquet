# 216 workloads, 2026-12-22

![On the frontier in 216 of 216 workloads](constellation.svg)

disco-parquet is on the wall time / CPU time / peak memory frontier in every workload measured: neither
PyArrow, arro3 nor DuckDB was at least as good in all three. That alone is a low bar, since the best in one of
them is on the frontier, so also:

- **It is ahead of every rival in all three at once in 131 of 216 workloads**, and in at least two in 195.
- With only wall time and memory counted it is still on the frontier in 216, with only wall and CPU time in 206.
- Against each rival, even its worst process beats their best by more than 5% in at least one metric in 203.

[Every number](tables.md)  ·  [Raw measurements](results.json)

## Task by task

![Wall time against memory for 54 tasks and storages](wall.svg)

## Every input and environment, against PyArrow

![Ratio of PyArrow to disco-parquet in wall time, CPU time and memory](atlas.svg)

### Writing

disco-parquet is the fastest writer in every workload that writes: 1.2 to 28 times as fast as PyArrow, 3.8 times in
the median, and 1.2 to 6.8 times as fast as DuckDB. The default file takes 76 ms, against 155 ms for DuckDB and
736 ms for PyArrow. Its files are smaller too, in MiB:

| Input | disco-parquet | DuckDB | PyArrow |
|---|---:|---:|---:|
| Default | 43.5 | 70.5 | 90.2 |
| 100 columns | 78.2 | 122.0 | 158.7 |
| Long text | 22.8 | 26.6 | 27.9 |
| Nested | 33.3 | 43.9 | 51.9 |

This data suits it: most columns hardly repeat a value, so disco-parquet skips their dictionaries, and evenly spaced
ids and timestamps shrink to almost nothing with delta encoding. Expect less from columns that repeat a lot.

### Where disco-parquet loses

PyArrow is faster in 14 of the 216 workloads, uses less CPU time in 31 and less memory in 20.

- **Streaming from a buffer** takes 83 ms against 66 ms, holding 43 MiB against 139 MiB.
- **Long text** streams from S3 in 66 ms against 53 ms and from a local file in 49 ms against 45 ms. Reading it all
  from a local dataset takes 35 ms against 31 ms. Reading it needs up to 1.2 times PyArrow's CPU time.
- **100 columns:** reading the whole file from S3 takes 96 ms against 87 ms. One row group from S3 takes the same
  35 ms, but up to 1.45 times the CPU time.
- **Memory** of writing one file is higher where row groups are large or have many columns, as their columns are
  encoded in parallel: 78 MiB against 29 MiB for 100 columns, and 143 MiB against 59 MiB for 1M-row groups.
  Reading small files of 100 columns from S3 at 20 ms also holds more, 212 MiB against 164 MiB.
- **Reading metadata** peaks 1 to 6 MiB higher except on S3, though it is 1.1 to 3.1 times faster.

The other losses in wall time are within 8%.

DuckDB is in the 32 workloads that read, stream or write one local file. It never needs less memory or CPU time, and
is faster in one: streaming 16k-row groups, 66 ms against 81 ms.

arro3 is never faster. Being single-threaded, it needs less memory than disco-parquet in 38 of its 54
workloads and less CPU time in 17.

## Latency, cores and row groups

![Sweeps over round-trip time, CPUs and row group size](sweeps.svg)

## What the last pull requests changed

![Time, CPU and memory of disco-parquet before #40, and with #40, #41, #44 and #48](progress.svg)

- **#40 and #41** encode and decode columns in parallel, trading some memory and CPU time for wall time.
- **#44** fetches small row groups together. Streaming 16k-row groups over a 20 ms link went from 525 ms to 216 ms,
  against 304 ms for PyArrow, holding about 40 MiB more.
- **#48** builds dictionaries only where values repeat, and encodes the next row group while the last one finishes.
  Writing the default file went from 246 ms to 73 ms, with a third of the CPU time and 30 MiB instead of 41 MiB.
  This ended the largest losses of the previous run, where DuckDB wrote faster in 6 of 8 workloads. It also splits large
  requests: one row group of 100 columns from S3 went from 48 ms to 42 ms when measured in turns for that pull
  request, against 41 ms for PyArrow.
- **#49** is in the measured build but not in the chart. It changes streams that cannot seek, which are not
  measured here.

Reading only metadata takes 3 to 4.5 MiB with the same build, depending on how much of the library's code the
kernel maps around the pages that run. That is not heap memory.

## How it was measured

- disco-parquet at `main` 58df22c (#49, a release build), PyArrow 27.0.0 (fsspec 2026.9.0 for HTTP), arro3 0.9.1
  (obstore 0.12.1 to stream remote files), DuckDB 2.0.1 (without its external file cache). Defaults only.
- A virtual machine with 4 CPUs of an Intel Xeon and 15 GiB of memory, Linux 6.18. S3 is a local versitygw, HTTP a local
  server; `+20 ms` and `+100 ms` add that round-trip time through a proxy that does not limit bandwidth.
- Every number is the median of 3 fresh processes, each the median of up to 3 runs after a warm-up, with the
  cases in another random order each round. Clients are created inside the timed code for every library. Versions
  of disco-parquet are measured 5 times instead, each once in every position, as the machine's speed drifts.
- Peak memory is resident memory above the prepared process. Local reads come from the page cache.
- "1 CPU" and "2 CPUs" pin the measured process only, not the servers.

| Input | Rows | Row group | File by PyArrow | Columns |
|---|---:|---:|---:|---|
| Default | 2,000,000 | 131,072 | 90 MiB | 8 of mixed types |
| 100 columns | 200,000 | 50,000 | 159 MiB | 49 integers, 50 floats, 1 string |
| Long text | 500,000 | 131,072 | 28 MiB | URLs and messages of about 100 characters |
| Nested | 500,000 | 131,072 | 52 MiB | lists, structs and lists of structs |

arro3 has no API for datasets, projections, row groups or writing to S3, so it is in 54 of the workloads.
Its remote streams are measured for the default input and 20 ms at most, as one takes 5 to 50 seconds.

```sh
REVISION=$(git rev-parse --short HEAD) python -m benchmarks.frontier RUN_DIRECTORY
python -m benchmarks.frontier RUN_DIRECTORY "before #40=BUILD" "#40=BUILD" "#41=BUILD" "#44=BUILD" "#48=BUILD"
python -m benchmarks.plot_frontier RUN_DIRECTORY
```
