# What changed since the first report?

The [original data and plots](https://github.com/jonasdedden/disco-parquet/tree/e88013626ded5f58aabc798cf3e335d5b046530f/disco-parquet-pyo3/benchmarks/runs/2026-12-21)
are preserved at `e880136`. The [replacement report](README.md) uses new measurements of the
same release source, not a combination of old and new rankings.

## Comparability

- **A schema was not a metadata result.** The arro3 test accessed `.schema` and returned
  `env.num_rows` from the fixture, not from the file. The test checking the row count could
  never detect that. For S3 it also used `obstore.open_reader`. That 2.48 ms is not a native
  metadata read. There is no equivalent in arro3-io 0.9.1.
- **22 of 40 default-scenario arro3 cells were stand-ins.** Seven checked the schema, four
  streamed from remote file wrappers, two used a custom seekable S3 writer, and nine implemented
  datasets in the harness. A list of concurrently fetched tables is not a single assembled
  table. The other 18 use supported calls, including native async whole-file HTTP/S3 and native
  file-like I/O.
- **The rule for adapters:** third-party adapters are allowed, labelled, for both libraries; code
  written in the harness is not. PyArrow has no HTTP filesystem, so its HTTP rows are the
  **PyArrow + fsspec** stack. By the same rule the four remote streams are back as
  **arro3 + obstore** (`obstore.open_reader`, by arro3's author), measured after the main run with
  the same settings. Schema-as-metadata, the seekable S3 writer shim and the dataset loops stay out.
- **Remote setup was charged asymmetrically.** `PyArrow._source()` constructed the filesystem
  outside timing. disco-parquet parsed the URL and built a store inside timing. The new primary
  test constructs clients in the timed operations; the separate S3 experiment also compares
  reuse with reuse. A new client doesn't guarantee that an SDK has no global caches.
- **The writer memory baseline was biased.** All writers loaded their input with PyArrow's
  Parquet reader. Its released temporary buffers were available to PyArrow's writer without
  increasing the high-water mark. The original `write_file/local/pyarrow` was **0.566 MiB of
  growth**, printed as 1 MiB, not a measurement of how much RAM PyArrow needs. The original
  worker also repeated one high-water mark across all timing samples. Its committed import list
  didn't match its comment. The replacement records one baseline and one high-water mark per
  independent process, with identical imports and mapped input for write workloads.
- **Dataset row groups exceeded file sizes.** Run D requested 131,072 rows per group but only
  62,500 per file. D2 corrected the write size, but the plotting code combined both runs, leaving
  two arro3 write results per storage and counting failures as missing. The revised harness caps
  the target for both dataset writers, fails on worker errors and rejects duplicates in the analysis.

## Ranking and presentation

- The old `dominated()` allowed a rival to be **5% worse everywhere**. Two close points could
  both disappear. Replaying the *original* 54 workloads, disco-parquet's default was on the
  strict Pareto frontier in **50**, not 47. This is a calculation check, not a revised win count.
  Pareto membership does not mean winning all three metrics.
- The plots drew a two-metric line **after** filtering on three metrics. The aggregate compared
  different sets of workloads, including variants only where they did well. The revised report
  gives denominators, separates defaults from tuned results, compares all candidates before
  filtering, and shows all three measurements together. There is no average of selected wins.
- Memory was clamped to 1 MiB on load and 8 MiB for some comparisons. Sub-millisecond CPU
  measurements could print as zero. Neither floor is used now. Small RSS differences are noisy;
  the additional separation test requires a margin, not just a numerical tie-breaker.
- `1 / 1.25` admits a **20%** reduction, not 25%. The new threshold is `0.75 × baseline`.
  The original "5 runs" also meant **up to** five: six cases in A stopped early. Check the
  recorded trials rather than treating every sample count as identical.
- No general conclusion about the fastest allocator, real cloud throughput, or intrinsic
  writer RAM follows from this machine. The original build comparison, row-group read sweeps
  and many-file scenarios remain historical data, not additional votes in this comparison.
