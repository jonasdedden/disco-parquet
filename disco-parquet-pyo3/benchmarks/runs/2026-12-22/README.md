# 216 workloads, 2026-12-22

![On the frontier in 216 of 216 workloads](constellation.svg)

disco-parquet is on the wall time / CPU time / peak memory frontier in every workload measured: neither
PyArrow, arro3 nor DuckDB was at least as good in all three. That alone is a low bar, since the best in one of
them is on the frontier, so also:

- **It is ahead of every rival in all three at once in 116 of 216 workloads**, and in at least two in 182.
- With only wall time and memory counted it is still on the frontier in 216, with only wall and CPU time in 197.
- Against each rival, even its worst process beats their best by more than 5% in at least one metric in 203.

[Every number](tables.md)  ·  [Raw measurements](results.json)

## Task by task

![Wall time against memory for 54 tasks and storages](wall.svg)

## Every input and environment, against PyArrow

![Ratio of PyArrow to disco-parquet in wall time, CPU time and memory](atlas.svg)

### Where disco-parquet loses

PyArrow is faster in 20 of the 216 workloads, uses less CPU time in 39 and less memory in 20.

- **100 columns:** reading one row group from S3 takes 42 ms against 29 ms and up to 1.7 times the CPU time.
  Writing one file holds 102 MiB against 29 MiB: the columns of a row group are encoded in parallel, in exchange
  for being 5.6 times faster.
- **Long text** decodes with up to 1.3 times PyArrow's CPU time, and local streams take 50 ms against 40 ms.
- **Writing a local dataset of 16k-row groups** takes 217 ms against 171 ms, holding 23 MiB against 221 MiB.
- **Reading metadata** peaks 1 to 6 MiB higher except on S3, though it is 1.1 to 3 times faster.

DuckDB is in the 32 workloads that read, stream or write one local file. It never needs less memory, but
**writes faster in 6 of 8**: by default 159 ms against 218 ms, holding 230 MiB against 42 MiB, and with 16k-row
groups 136 ms against 251 ms, holding 110 MiB against 18 MiB. It is faster in 1 of the 24 reads and streams:
streaming 16k-row groups, 59 ms against 67 ms.

arro3 is never faster. Being single-threaded, it needs less memory than disco-parquet in 40 of its 54
workloads and less CPU time in 20.

## Latency, cores and row groups

![Sweeps over round-trip time, CPUs and row group size](sweeps.svg)

## What the last three pull requests changed

![Time, CPU and memory of disco-parquet before #40, with #40, with #41 and with #44](progress.svg)

Encoding (#40) and decoding (#41) columns in parallel trades some memory and CPU time for wall time. Fetching
small row groups together (#44) removes what was the largest loss to PyArrow in the previous run of this benchmark:
streaming 16k-row groups over a 20 ms link went from 460 ms to 186 ms, against 269 ms for PyArrow. Without added
latency it saves 5 to 17%, depending on the run. Either way it holds about 40 MiB more.

Reading only metadata takes 3 to 4.5 MiB with the same build, depending on how much of the library's code the
kernel maps around the pages that run. That is not heap memory.

## How it was measured

- disco-parquet at `main` ef40100 (#44, a release build), PyArrow 27.0.0 (fsspec 2026.9.0 for HTTP), arro3 0.9.1
  (obstore 0.12.1 to stream remote files), DuckDB 2.0.1 (without its external file cache). Defaults only.
- A virtual machine with 4 CPUs of an Intel Xeon and 15 GiB of memory, Linux 6.18. S3 is a local versitygw, HTTP a local
  server; `+20 ms` and `+100 ms` add that round-trip time through a proxy that does not limit bandwidth.
- Every number is the median of 3 fresh processes, each the median of up to 3 runs after a warm-up, with the
  cases in another random order each round. Clients are created inside the timed code for every library. Versions
  of disco-parquet are measured 4 times instead, each once in every position, as the machine's speed drifts.
- Peak memory is resident memory above the prepared process. Local reads come from the page cache.
- "1 CPU" and "2 CPUs" pin the measured process only, not the servers.

| Input | Rows | Row group | File | Columns |
|---|---:|---:|---:|---|
| Default | 2,000,000 | 131,072 | 90 MiB | 8 of mixed types |
| 100 columns | 200,000 | 50,000 | 159 MiB | 49 integers, 50 floats, 1 string |
| Long text | 500,000 | 131,072 | 28 MiB | URLs and messages of about 100 characters |
| Nested | 500,000 | 131,072 | 52 MiB | lists, structs and lists of structs |

arro3 has no API for datasets, projections, row groups or writing to S3, so it is in 54 of the workloads.
Its remote streams are measured for the default input and 20 ms at most, as one takes 5 to 49 seconds.

```sh
REVISION=$(git rev-parse --short HEAD) python -m benchmarks.frontier RUN_DIRECTORY
python -m benchmarks.frontier RUN_DIRECTORY "before #40=BUILD" "#40=BUILD" "#41=BUILD" "#44=BUILD"
python -m benchmarks.plot_frontier RUN_DIRECTORY
```
