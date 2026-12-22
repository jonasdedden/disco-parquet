# 216 workloads, 2026-12-22

![On the frontier in 216 of 216 workloads](constellation.svg)

disco-parquet is on the wall time / CPU time / peak memory frontier in every workload measured:
neither PyArrow nor arro3 was at least as good in all three. That alone is a low bar, since the best in one of them is on
the frontier, so also:

- **It is ahead of every rival in all three at once in 122 of 216 workloads**, and in at least two in 185.
- With only wall time and memory counted it is still on the frontier in 216, with only wall and CPU time in 203.
- Against each rival, even its worst process beats their best by more than 5% in at least one metric in 204.

[Every number](tables.md)  ·  [Raw measurements](results.json)

## Task by task

![Wall time against memory for 54 tasks and storages](wall.svg)

## Every input and environment, against PyArrow

![Ratio of PyArrow to disco-parquet in wall time, CPU time and memory](atlas.svg)

### Where disco-parquet loses

PyArrow is faster in 20 workloads, uses less CPU time in 37 and less memory in 18.

- **Streaming 16k-row groups over a 20 ms link: 460 ms against 274 ms**, the biggest loss in time. disco-parquet
  holds 7 times less memory, and #41 improved this by about 10%, but it does not read far enough ahead.
  [#44](https://github.com/jonasdedden/disco-parquet/pull/44), written after this run, fetches small row groups
  together: 197 ms against 277 ms.
- **Long text** decodes with up to 1.3 times PyArrow's CPU time, and local streams take 52 ms against 40 ms.
- **100 columns:** decoding one row group takes up to 1.8 times the CPU time, and writing one file holds
  106 MiB against 29 MiB: the columns of a row group are encoded in parallel, in exchange for being 5.7 times faster.
- **Reading metadata** peaks 1 to 6 MiB higher except on S3, though it is 1.1 to 3.7 times faster.

arro3 is never faster. Being single-threaded, it needs less memory than disco-parquet in 41 of its 54
workloads and less CPU time in 20.

### DuckDB

DuckDB 2 is not among the 216 workloads. In a separate run of 12 of them (local files; default, 100 columns and long
text), disco-parquet stayed on the frontier in all 12 and was ahead in all three metrics in the 9 reads. **DuckDB writes one file
faster:** 142 ms against 223 ms by default and 149 against 202 with 100 columns, with less CPU time, holding 228 MiB
against 42 and 435 against 103.

## Latency, cores and row groups

![Sweeps over round-trip time, CPUs and row group size](sweeps.svg)

## What the last two pull requests changed

![Time, CPU and memory of disco-parquet before #40, with #40 and with #41](progress.svg)

Encoding (#40) and decoding (#41) columns in parallel trades some memory and CPU time for wall time.
The metadata reads' extra 1.6 MiB with #41 is not heap: the kernel maps other pages of the library's code
around the ones that run, because the build lays the functions out differently.

## How it was measured

- disco-parquet at 2078083 (#41, a release build), PyArrow 27.0.0 (fsspec 2026.9.0 for HTTP), arro3 0.9.1
  (obstore 0.12.1 to stream remote files). Defaults only.
- A virtual machine with 4 CPUs of an Intel Xeon and 15 GiB of memory, Linux 6.18. S3 is a local versitygw, HTTP a local
  server; `+20 ms` and `+100 ms` add that round-trip time through a proxy that does not limit bandwidth.
- Every number is the median of 3 fresh processes, each the median of up to 3 runs after a warm-up, with the
  cases in another random order each round. Clients are created inside the timed code for every library.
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
python -m benchmarks.frontier RUN_DIRECTORY "before #40=BUILD" "#40=BUILD" "#41=BUILD"
python -m benchmarks.plot_frontier RUN_DIRECTORY
```
