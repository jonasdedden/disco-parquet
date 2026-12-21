# disco-parquet vs pyarrow vs arro3, 2026-12-21

disco-parquet at `main` 6f24d40 (#39: system allocator by default), pyarrow 26.0.1, arro3 0.9.1,
Python 3.12. Intel Core Ultra 7 258V (8 cores), 30 GiB RAM, Linux 7.3. S3 is versitygw in a podman
container; `+20ms` adds 20 ms of round-trip time through a proxy. 5 timed runs per case after a
warm-up; medians for time, the highest resident set for memory (see `../../README.md`). All runs
together took 30 minutes.

## Summary

Across the 54 cases of the default scenario (2M rows, 128k-row row groups, every storage), counting
a library as best when it is within 5% of the best:

| library | fastest | least CPU | least memory | on the 3-metric frontier |
|---|---:|---:|---:|---:|
| disco-parquet | **37** | **44** | 28 | **47** |
| pyarrow | 25 | 5 | 11 | 21 |
| arro3 | 4 | 14 | **32** | 23 |

Over all row group sizes and file counts, on local disk, S3 and S3 with latency (72 cases):
disco-parquet is fastest in 49, uses least CPU in 56, least memory in 33, and is on the frontier in
61; pyarrow 33 / 9 / 16 / 31, arro3 8 / 20 / 40 / 31.

- **Time and CPU:** disco-parquet is the fastest or close to it almost everywhere, and needs the
  least CPU nearly everywhere: pyarrow uses 1.5-2× the CPU for the same work. pyarrow is faster
  at writing datasets (it writes the files in parallel, at 2× the CPU and 2-12× the memory) and on
  a few small local reads.
- **Memory:** arro3 is leanest when reading whole files and datasets (it decodes on one thread),
  at 3-4× the time locally; disco-parquet takes 15-40% more. Streaming a local file takes the same
  ~30 MiB in both; streaming from S3 takes disco-parquet 150-190 MiB (it fetches ahead) against
  arro3's 45 MiB, but arro3 streams remote files through a file-like and takes 20-50 s instead of
  0.1-0.2 s. pyarrow takes the most memory in nearly every read, 2-7× disco-parquet.
- **Writes:** pyarrow writes one local file with 1 MiB (it writes one column chunk at a time, where
  arrow-rs buffers a whole encoded row group: 28 MiB here), but takes 25% longer than
  disco-parquet.

![summary](summary.png)

## Other configurations

Besides the defaults, these were measured on local disk, S3 and S3 with latency:

| configuration | on the frontier in | verdict |
|---|---|---|
| `pyarrow-lowmem`: system pool, 1 CPU thread | 20 of 72 cases | 40-70% less memory for reads, at 2-5× the time locally and about the same with latency; still more memory than disco-parquet's default for whole reads (286 against 249 MiB locally, at 4.5× the time) |
| `pyarrow-system`: system pool | 6 of 27 | less memory for some remote reads, at the same speed |
| `pyarrow-jemalloc` | 1 of 27 | no better than the default mimalloc pool |
| `disco-parquet-lowmem`: every limit at its lowest | 11 of 99 | worth it for streaming remote files (-25% memory, about the same time) and writing datasets (-30% memory, 2× time); for whole reads it saves 10% at 3× the time |
| disco-parquet built with mimalloc | 1 of 27 | no clear win anywhere: the system allocator default is the right one |

They are shown in the plots only where they are clearly on the frontier: no configuration is within
5% of them on all of time, CPU and memory, they are at least 25% better than their library's default
on one metric, and at most twice as bad on any.

## Plots

Wall time against peak memory, per operation and storage (lower left is better; the grey line is
the frontier):

![time vs memory](frontier-memory.png)

Wall time against CPU time:

![time vs CPU](frontier-cpu.png)

The same for the other sources (bytes in memory, `BytesIO`, Python file-likes, HTTP):

![other storage](frontier-memory-other-storage.png)

32 dataset files and 500 small files (32k-row row groups for the dataset writes):

![many files](frontier-memory-many-files.png)

Row group sizes of 16k, 128k and 1M rows:

![row group size](row-group-size.png)

## Notes

- arro3 has no column selection or row group access, so it is missing from those operations.
  `stream_file` from S3 with latency and 16k-row row groups timed out for it after 180 s.
- Memory is what a case added to the process after importing all libraries and preparing the case.
  Freed memory an allocator reuses from preparing (reading the table to write, say) is not
  counted, so writes can look smaller than what a fresh process would need.
- Everything runs on one machine; compare the libraries with each other, not the absolute numbers
  with a real network.

## Files

- `tables.md`: every number behind the plots, best per metric in bold.
- `raw/`: each run's `results.json` and `report.md`. `A`: defaults; `V`: pyarrow configurations;
  `M`: the mimalloc build of disco-parquet; `B`, `C`: 16k and 1M rows per row group; `D`, `D2`:
  many files (`D`'s dataset writes failed, as 62,500 rows per file are fewer than a row group;
  `D2` repeats them with 32k-row row groups).

Reproduce with `python -m benchmarks` (options in `raw/*/report.md`), then:

```sh
uv run --with matplotlib python -m benchmarks.plot OUT default=A default=V \
    default=M:disco-parquet=disco-parquet-mimalloc rg16k=B rg1M=C many-files=D many-files=D2
```
