# disco-parquet vs PyArrow vs arro3, 2026-12-21

disco-parquet at `main` 6f24d40 (system allocator), PyArrow 26.0.1 (+ fsspec for HTTP), arro3 0.9.1.
One file of 2M rows in 16 row groups of 131,072 rows (90 MiB, Snappy), 8 columns of mixed types.
Intel Core Ultra 7 258V (8 cores), Linux 7.3; S3 is versitygw in a container, HTTP is a local
range-request server, `+20ms` adds a 20 ms round trip through a proxy.

Each case ran in **3 fresh processes**, in a different random order per round. Each process did
one warm-up and up to 3 timed runs. The numbers are the median over processes. Remote clients
are created inside the timed code for every library. Writers read the same memory-mapped Arrow IPC
input. Third-party adapters count, labelled, for either library: PyArrow reads HTTP through fsspec
(it has no HTTP filesystem), arro3 streams remote files through obstore (it reads them only whole).
Nothing written in the harness stands in for a missing API. [audit.md](audit.md) lists what was wrong
with the first version of this report.

Contents: five focused charts, [answers to the three questions](#questions), and
[every number](tables.md) with [raw trials](results.json) and [probe data](controls.json).

## Where disco-parquet is clearly ahead

**Two columns over HTTP.** fsspec's default read-ahead cache fetches 191 MiB of a 90 MiB file to
read two columns. disco-parquet fetches only the 20 MiB it needs, so it finishes **6.8× sooner**,
with 40% of the memory and 30% of the CPU.

![Two columns over HTTP](http.svg)

**Writing through a slow Python file-like.** disco-parquet calls `write` 92 times and PyArrow
1,968 times. arro3 calls it 12,108 times. When each call costs 1 ms, that is 0.5 s against 2.9 s
and 14.8 s.

![Writing through a Python file-like](file-like.svg)

**One local file, three trade-offs.** No library wins everything. PyArrow and disco-parquet take
the same time, but disco-parquet uses half the memory and 59% of the CPU. arro3 uses 18% less
memory than disco-parquet, but takes 3.6× as long.

![Local read](local.svg)

Elsewhere (see [tables.md](tables.md)):

| workload | disco-parquet | PyArrow | arro3 |
|---|---|---|---|
| 100 small files, S3 +20 ms | **113 ms**, 33 MiB | 1,419 ms, 47 MiB | — |
| whole file, S3 +20 ms | **183 ms**, 327 MiB, 0.17 CPU-s | 219 ms, 472 MiB, 0.21 CPU-s | 583 ms, **274 MiB**, 0.15 CPU-s |
| stream a file, S3 +20 ms | **228 ms**, 145 MiB, **0.14 CPU-s** | 261 ms, 360 MiB, 0.23 CPU-s | 54 s, **48 MiB**, 6.4 CPU-s (+ obstore) |
| write a file to S3 | **477 ms**, **50 MiB**, **0.43 CPU-s** | 565 ms, 114 MiB, 0.54 CPU-s | — |
| last row group, S3 +20 ms | **78 ms**, **19 MiB** | 96 ms, 80 MiB | — |

## Where it is not

- **Writing a dataset:** PyArrow is 1.5× faster (137 against 208 ms locally), because it encodes
  the files in parallel. That costs it 1.9× the CPU and 3.4× the memory.
- **Least memory for whole-file reads:** arro3 decodes on one thread and peaks up to 20% lower
  (not on S3 without latency), at about 3.5× the time.
- **Least memory for remote streams:** arro3 + obstore peaks at 45-52 MiB against disco-parquet's
  130-175 MiB (which fetches up to 64 MiB ahead), but takes 4-54 s instead of 0.1-0.23 s, at
  23-47× the CPU: obstore's file-like turns each small read into a range request.
- **Metadata from S3 without latency:** 3.8 ms against PyArrow's 2.0 ms. See below.
- **A single row group locally or from S3 without latency:** PyArrow is 0.8-2.6 ms faster, at
  4-7× the memory.

Across the 54 measured workloads, disco-parquet's default is on the time/CPU/memory Pareto frontier
in 53 and clearly separated from every rival in 49 (PyArrow 24 and 11, arro3 20 and 17 of its 22).
See [tables.md](tables.md) for the definitions.

## Questions

### Why were PyArrow (and arro3) faster reading metadata from S3?

- **arro3 wasn't.** arro3 has no metadata API. The first report timed reading a schema through
  an `obstore` file-like and reported the fixture's row count. That case has been removed.
- **PyArrow** was partly helped by the harness: its filesystem was created outside the timed
  code, while disco-parquet's client was created inside it.
- With both clients created inside the timed code, disco-parquet still spends **2.4 ms creating a
  client**. On this Linux host it reads about 340 files from `/etc/ssl/certs`, even for a plain
  HTTP endpoint.
- The request itself is cheaper than PyArrow's: one suffix-range GET against HEAD + GET. With 20 ms
  of latency, disco-parquet takes 49 ms and PyArrow 69 ms.

![Reading a footer from S3](s3-footer.svg)

Fix for disco-parquet: load the trust roots once per process and share them between clients
(or share the client per store and options). Pointing `SSL_CERT_FILE` at the CA bundle brings a
new client to 1.0 ms, as fast as a reused one.

### Why did writing take so much more RAM than PyArrow?

It doesn't. The first report's 1 MiB for PyArrow came from the harness:

- The input table was decoded by PyArrow's Parquet reader.
- PyArrow's writer then reused the memory its pool had freed, so the resident set barely grew
  (6.5 MiB here).

With the same memory-mapped input for every writer, the results are:

| writing one file | disco-parquet | PyArrow |
|---|---|---|
| 16k-row groups | 12 MiB | 23 MiB |
| 128k-row groups | **27 MiB** | 73 MiB |
| 1M-row groups | 50 MiB | 75 MiB |

disco-parquet (arrow-rs) holds one encoded row group until it is complete, so its memory follows
the row-group size. PyArrow's allocator peaks at 31 MiB but leaves its resident set at 73 MiB.

![Writer memory](writer-memory.svg)

### HTTP and file-likes

- **HTTP whole file:**
  - disco-parquet fetches 90.3 MiB in 17 GETs.
  - PyArrow (via fsspec) fetches 100.3 MiB in a HEAD and 4 GETs.
  - arro3 fetches 90.2 MiB in 18 GETs.
  - Times with 20 ms latency: 190, 237 and 594 ms.
- **HTTP projections:** fsspec over-reads by default (above). With `cache_type="none"`, PyArrow
  fetches 19 MiB too, in 33 GETs. The benchmark keeps fsspec's default, as users get it.
- **Python file-likes, reading:**
  - disco-parquet makes 17 `readinto` calls for the whole file and PyArrow 4. arro3 makes 3,861.
  - With 1 ms per call, disco-parquet and PyArrow both take 43-46 ms, and arro3 4.8 s.
  - PyArrow uses 2.2× disco-parquet's memory.

## Not covered

- arro3 has no metadata, column, row-group or dataset API and can't write to S3 without a shim,
  so it has no results for those.
- This run measured defaults on every source, plus PyArrow's other allocators, PyArrow on one
  thread and disco-parquet's lowest limits. The low-memory configurations are in
  [tables.md](tables.md) where they are on the frontier. The other row-group sizes, many-file
  layouts and the mimalloc build are only in the first report, as listed in [audit.md](audit.md).
- Everything ran on one machine with local servers. Compare the libraries with each other, not
  the absolute numbers with a real network.

Regenerate the charts and tables with `python -m benchmarks.plot benchmarks/runs/2026-12-21`. The
run used `python -m benchmarks --trials 3 --repeat 3` with the arguments recorded in
`results.json`, and `python -m benchmarks.probes controls.json` for the probes.
