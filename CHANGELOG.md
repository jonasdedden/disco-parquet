# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](http://keepachangelog.com/)
and this project adheres to [Semantic Versioning](http://semver.org/).

## [Unreleased]

### Added

- Arguments to trade speed for memory, each defaulting to the current behaviour:
  - `ParquetFile(max_concurrent_io_ops=...)`: how many row groups `read()` reads and decodes at
    once (4 locally, 8 for a URL), as `ParquetDataset` already had.
  - `ParquetFile(read_ahead_batches=...)`: decoded batches `read_row_batches()` buffers ahead,
    as `ParquetDataset` already had.
  - `ParquetFile(read_ahead_bytes=...)` and `ParquetDataset(read_ahead_bytes=...)`: how much of
    the upcoming row groups a URL source fetches ahead (64 MiB).
  - `max_concurrent_io_ops=...` on `ParquetFileWriter` and `ParquetDatasetWriter`: how many 10 MiB
    parts of a file upload to an object store at once (8).
  - `ParquetDatasetWriter(max_concurrent_files=...)`: how many part files are open at once (4).

  With all of them at their lowest, reading a remote file takes about half the memory, at two to
  three times the time.

- `write_table(table)` and `write(data)` on `ParquetFileWriter` and `ParquetDatasetWriter`, as on
  pyarrow's `ParquetWriter`. `write_table` takes a `pyarrow.Table` or any Arrow stream
  (`__arrow_c_stream__`: a `RecordBatchReader`, a polars DataFrame, arro3 objects, ...) and writes
  it batch by batch, without the GIL, through the same path as `write_batch`, so the dataset writer
  still splits it into files and row groups by its targets. `write` takes either a stream or a
  single batch (`__arrow_c_array__`), preferring the stream when an object offers both. If the
  stream itself fails part-way, a `ValueError` carrying its message is raised and the writer is
  left as after a failed `write_batch`: closed, with the partial output not finalised.
- `ParquetDatasetWriter(..., metadata_sidecar_file=True | "name")` writes a `_metadata` sidecar
  on `close()`: a footer-only Parquet file listing the row groups of every part file, with each
  column chunk's `file_path` set to its part file, plus the `ARROW:schema` key-value metadata. It
  is the convention of pyarrow's `write_metadata` with `metadata_collector`, so
  `pyarrow.dataset.parquet_dataset`, Dask and Spark read it, and so does
  `ParquetDataset(..., metadata_sidecar_file=...)` with the same value. It is written only after
  every part file has been finalised successfully; a failed write or an exception inside the
  `with` block leaves none. A name ending in `.parquet` is refused, since readers not given the
  name would take it for a data file. An empty dataset
  gets a sidecar with the schema and no row groups, matching its one empty part file.
- `FileRecordBatchIterator` and `DatasetRecordBatchIterator` implement the Arrow PyCapsule stream
  interface (`__arrow_c_stream__`), so `pyarrow.RecordBatchReader.from_stream(...)`,
  `pyarrow.table(...)`, polars, DuckDB and other Arrow consumers can read them without a Python
  loop. The stream may be read from any thread. Exporting consumes the iterator: the stream yields
  the batches not yet pulled with `next()`, and `next()` or a second export raise `ValueError`
  afterwards. Errors while reading surface as errors of the stream, and so does a dataset file
  whose columns differ from the stream's schema by name, order, type or nulls (pass `schema=` to
  coerce such files by column name). A `requested_schema` that
  differs from the iterator's schema is honoured by coercing every batch, as `schema=` does.
- A `schema` property on both iterators: the `pyarrow.Schema` of the batches they yield, after
  column projection and `schema=` coercion, available before the first batch is pulled.
- `ParquetFileWriter` and `ParquetDatasetWriter` write to object stores when given a URL as
  `file` or `directory` (`s3://`, `gs://`, `az://`, `abfs[s]://`, `file://`, `memory://`;
  `http[s]://` only for files up to 10 MiB, as HTTP stores cannot take multipart uploads),
  configured through a new keyword-only `storage_options`, as the readers are. Files are uploaded while
  they are written, as multipart uploads once they outgrow a 10 MiB buffer, so memory stays bounded.
  An object only becomes visible once `close()` (or, for a dataset part, rolling over to the next
  part) completes its upload. A failed write, an exception inside the `with` block, or a writer
  garbage-collected unclosed aborts the upload instead, leaving neither a partial object nor
  orphaned parts; dataset parts completed before stay. Locally, a file abandoned unfinished (a
  failed write, a failed `write_table` stream, a writer garbage-collected unclosed) is now deleted
  instead of being left behind without a footer, where it made the whole dataset directory
  unreadable. An exception inside the `with` block still finalises a local file or the open part of
  a local dataset, but a dataset then gets no `_metadata` sidecar (and no empty part), as it is
  incomplete. A sidecar written under a URL goes through the same upload path, and is read back by
  giving `ParquetDataset` the same URL and `metadata_sidecar_file`.
- `FileRecordBatchIterator` and `DatasetRecordBatchIterator`, which `read_row_batches` returns,
  are exported from `disco.parquet`, so they can be used in annotations.
- A documentation site at <https://jonasdedden.github.io/disco-parquet/>, built with ProperDocs
  (the maintained continuation of MkDocs), Material and mkdocstrings. It holds the README, this
  changelog and an API reference rendered from the generated stub's
  docstrings. `just docs` builds it, `just docs-serve` serves it locally, and CI builds it with
  `--strict` so that broken links and docstrings that drift from their signatures fail the build.
  `mike` publishes a `dev` version on every docs-relevant push to `main`, and one version per
  release. It replaces the local-only `just pdoc` and its theme.
- README badges for CI status, documentation, supported Python versions, MSRV, `mypy --strict`,
  Ruff and uv.
- Per-column-chunk metadata and the statistics stored in the footer, modelled on pyarrow's
  `ColumnChunkMetaData` and `Statistics`: `RowGroupMetadata.columns`, `.column(i)`,
  `.num_columns` and `.total_compressed_size`, and the new `ColumnChunkMetadata` (path, physical
  type, compression, encodings, sizes, page offsets, column/offset index and bloom filter
  locations, `file_path` for a `_metadata` sidecar) and `Statistics` (`min`/`max` decoded to the
  Python value of the column's logical type exactly as pyarrow decodes them, `min_raw`/`max_raw`
  as the stored bytes, `null_count`, `distinct_count`). Works for `ParquetFile.metadata()` and
  `ParquetDataset.metadata()`, from file footers and from a `_metadata` sidecar. Nothing is
  scanned: statistics the writer did not store are `None`. Differences from pyarrow:
  `compression` calls the deprecated Hadoop-framed LZ4 codec `"LZ4_LEGACY"` (pyarrow:
  `"UNKNOWN"`), `encodings` come in encoding-id order, `min_raw`/`max_raw` are always `bytes`, and
  float min/max written under the `IEEE_754_TOTAL_ORDER` column order (as arrow-rs, and so our
  writers, do) are reported, where pyarrow 26 reports none.
- `data_page_size_limit` and `dictionary_page_size_limit` on both writers, defaulting to `None`
  (the arrow-rs default of 1 MiB each). Raise one of them for columns whose individual values are
  larger than 1 MiB: since parquet 59 each such value lands in its own data page, and both the
  dictionary and `DELTA_BYTE_ARRAY` only deduplicate within a page, so large repeated or
  long-shared-prefix values stop being compressed and the column degenerates to `PLAIN`. Sizing the
  dictionary limit to hold the distinct values, or the page limit to exceed the largest single value,
  restores the previous output size.
- `ParquetFile(source)` and `ParquetDataset(source)` read from any object store by URL, given as
  a `str` of the form `scheme://...`: `s3://`, `gs://`, `az://`/`abfs[s]://`, `http[s]://`
  (single files only, as plain HTTP cannot list a dataset), `file://` and `memory://`. A new
  keyword-only `storage_options` goes straight to `object_store`'s builder for the scheme (region,
  endpoint, session token, service account, ...); credentials not given there come from the
  environment. All `memory://` URLs share one in-memory store for the lifetime of the process.
- `ParquetFile(source)` also accepts a file's contents as `bytes`, `bytearray`, `memoryview` or any
  other buffer, and binary file-like objects such as `io.BytesIO` or a file opened in `"rb"` mode.
  `bytes` are used in place, other buffers copied once. A seekable file-like object is read on
  demand, like `pyarrow` does: only the footer and the column chunks a read needs, so it has to
  stay open while the `ParquetFile` is used. One that cannot seek is read completely, at
  construction. `source` is then `"<bytes>"` or `"<file-like>"`.
- `ParquetFile.read`, `ParquetFile.read_row_groups` and `ParquetDataset.read`, which read a whole
  file or dataset (or the row groups, columns and rows selected by the same keyword arguments
  `read_row_batches` takes, minus `batch_size`) into one `pyarrow.Table`, like their
  `pyarrow.parquet` namesakes. The reading happens without the GIL. The table keeps its schema
  even when no row is read, and its columns are chunked by row group: each chunk holds at most as
  many rows as the largest row group read. Without `schema`, a dataset's files must all have the
  same schema.

### Fixed

- A panic in the background task that reads a remote file or dataset is raised by the iterator.
  Before, iteration ended early as if the data were complete.
- Remote objects whose keys contain `%`, `[`, `~` and similar characters are found, such as the
  `%3A` in Hive partition names of timestamps. Before, a dataset silently read them as 0 rows, and
  a file raised "not found".
- Azure files (`az://`, `abfs[s]://`) can be read: Azure takes no suffix range requests, so their
  footer is read with a `HEAD` and a bounded range instead.
- Credentials and settings in `AWS_*`, `AZURE_*` and `GOOGLE_*` environment variables are used for
  URLs, as documented; `storage_options` take precedence.
- A forked child, such as a `multiprocessing` worker, can read and write after its parent did.
  Before, it waited forever for its parent's threads.
- The batch iterators of `read_row_batches()` can be iterated, and exported with
  `__arrow_c_stream__`, from any thread. Before, using one outside the thread that created it
  panicked.
- Footer statistics of string, binary and unsigned integer columns are no longer reported if they
  are only in the deprecated `min`/`max` fields: old writers computed those with a signed
  comparison, so they can be wrong. pyarrow withholds them as well. Decimal statistics wider than
  128 bits are no longer truncated.
- The `_metadata` sidecar writer no longer keeps every part file's page index in memory until
  `close()`.
- `ParquetFile.read()`, `ParquetFile.read_row_groups()` and `ParquetDataset.read()` decode the row
  groups of a file, and the files of a local dataset, in parallel (up to four at once locally,
  eight for a remote file), so that a single large file no longer decodes on one thread. Set
  `max_concurrent_io_ops=1` for serial dataset reads. Reading one local file of 90 MiB went from
  143 ms to 47 ms, the same file from S3 from 96 ms to 40 ms.
- Iterating over a local file or dataset decodes on a background thread, one batch
  (`read_ahead_batches`) ahead of the consumer, so that decoding overlaps with the consumer's work:
  with 2 ms of work per batch, iterating over 8 local files of 1 M rows went from 556 ms to 363 ms.
  `prefetch_files` and `read_ahead_batches` now apply to local datasets too; a local dataset
  decodes one file ahead by default (`prefetch_files=1`), as each file decoded ahead keeps about
  25 MiB of allocator memory. `read_ahead_batches=0` decodes on the consumer's thread as before.
- The writers encode the columns of a row group in parallel, which takes no more memory than one
  after the other, on the runtime's threads (`TOKIO_WORKER_THREADS`). Batches of few rows are
  collected first, up to 32 Ki values or 4 MiB, so an error while encoding or writing can be raised
  by a later call than the one that passed the batch.
  Writing one file of 2 M rows in row groups of 131,072 went from 549 ms to 222 ms on 4 cores, at 41
  instead of 27 MiB peak memory: freed memory the allocator keeps for each thread. Row groups of the
  default size are too small to gain.
- The writers decide for each column of a row group whether to use a dictionary, from a sample of its
  first rows. Columns whose values hardly repeat get none: it only made them larger, and slower to
  write and to read. PyArrow cannot read such a column with `read_dictionary=[...]`, as was the case
  for those that outgrew their dictionary; columns of an Arrow dictionary type always keep theirs.
  In the worst case known, with about four in five values different, a column is 10% larger.
  The next row group is also encoded while the last columns of the previous one are finished.
  Writing one local file of 2 M rows in row groups of 131,072 went from 225 ms to 80 ms on 4 cores,
  with less than half the CPU time, at 30 instead of 41 MiB peak memory, and the file from 86 MiB to 44 MiB.
  With row groups of 1 M rows it takes more memory, 136 instead of 114 MiB.
- Row groups are fetched from object stores in requests of up to 8 MiB, up to 8 at once, and not in
  a single one. Reading one row group of 40 MB from a file with 100 columns went from 48 ms to 42 ms
  on S3, and from 480 ms to 152 ms with 20 ms of added latency and 100 MB/s for each connection.
  Iterating over that file takes about 40 MiB more peak memory.
- `ParquetDatasetWriter` writes up to four part files at once: at most two are encoded, and the
  others complete their uploads.
  Writing 2 M rows into 8 files went from 354 ms to 178 ms locally, at 78 instead of 72 MiB, and from
  798 ms to 436 ms on S3 with 20 ms of added latency, at 127 instead of 91 MiB.
  Batches whose column types don't match the schema are still refused by the `write_batch` call
  that passes them; a failure while encoding or writing a file (e.g. a full disk) is raised by the
  next `write_batch` or by `close`.
- URLs of the same bucket and options share one object store client, and with it its connections and
  TLS trust roots, for the life of the process (up to 16 clients). Opening another file from S3 and
  reading its metadata went from 4.2 ms to 1.1 ms.
- Iterating decodes the columns of a file on up to four threads, and so do `read()` and
  `read_row_groups()` with fewer row groups than threads. Batches are decoded in runs of up to 32 Ki rows, or of a whole batch if it
  is larger. `max_concurrent_io_ops=1` turns it off, and so does `read_ahead_batches=0` for
  iteration. Iterating over a file of 90 MiB on 4 cores went from 122 ms to 76 ms locally, for 11
  MiB more peak memory, and with 20 ms of added latency from 217 ms to 161 ms on S3, for no more.
- Iterating over a remote file fetches small row groups that follow each other with one request, up
  to a sixteenth of `read_ahead_bytes` (4 MiB). With 20 ms of added latency, iterating over a file
  of 90 MiB on S3 went from 461 ms to 198 ms with row groups of 16,384 rows, for 32 MiB more peak
  memory, and from 1,469 ms to 219 ms with 4,096 rows.
- Dataset metadata scans schedule a bounded window of footer reads. Local scans dispatch
  one blocking operation per file, with up to eight in flight.
- Writes to Python streams are batched up to 1 MiB, reducing the number of calls to `write()`.
- Iterating over a remote dataset opens 4 files ahead by default (`prefetch_files`, was 0). With
  20 ms of added latency, iterating over 100 small files on S3 went from 4.9 s to 0.58 s (with
  small-file caching), and over 8 files of 11 MiB from 634 ms to 250 ms. Prefetching starts with
  the first batch asked for. Prefetched files share a 64 MiB budget for speculative reads in
  addition to each file's current row group.
- Remote files are decoded on as many threads as there are CPUs (or `TOKIO_WORKER_THREADS`),
  rather than on 2, so that the files of a dataset are decoded in parallel. Reading 8 files of 11 MiB from S3 went from 83 ms to
  40 ms.
- Built with the `mimalloc` feature (`maturin build --release --features mimalloc`), the extension
  allocates with mimalloc rather than the system allocator. Reading a whole file locally takes up
  to a quarter less time, column reads from S3 a sixth; streaming, writing and reading over high
  latency take about the same. Peak memory is 1.5 to 2.5 times higher, as mimalloc keeps freed
  memory around for reuse: reading a file locally 258 → 413 MiB, writing one 28 → 70 MiB.
  Idle runtime threads hand the memory others freed into their mimalloc heaps back, rather than
  keeping it until they next allocate. Published wheels keep the system allocator.
- `ParquetDataset.read()` reads the files of a remote dataset concurrently, up to
  `max_concurrent_io_ops` (100 by default) at once, each on its own task, rather than one after
  the other (#29). Only that many tasks are scheduled at once and they share 64 MiB of
  speculative reads. Files are decoded in parallel too. With 20 ms of added latency, reading 100
  small files from S3 went from 13.9 s to 166 ms, and 8 files of 11 MiB from 1.67 s to 246 ms.
- When the 64 KiB footer read returns a whole remote file or Python file-like object, both
  `read()` and iteration use those bytes instead of fetching them again.
- Remote files are read with fewer round trips (#28):
  - The next row groups are fetched while the current one is decoded: up to 8 row groups and
    64 MiB ahead, and always the next one however large, each row group with one `get_ranges`
    call, by following the scan plan of arrow-rs' push decoder. Before, every row group waited
    for its own round trip.
  - The footer is read with one request for the last 64 KiB, instead of one for the 8-byte tail
    and another for the metadata.
  - With 20 ms of added latency, reading a 90 MiB file of 16 row groups from S3 went from 954 ms
    to 243 ms, two columns of it from 899 ms to 211 ms, one row group from 235 ms to 96 ms, and
    the footer from 90 ms to 47 ms.
- `ParquetFile` reads its footer once and keeps it, as pyarrow's `ParquetFile` does: `metadata()`
  and every read after the first reuse it, where each used to read it again (a request each for a
  remote file). `clear_metadata_cache()` forgets it, e.g. after the file was rewritten.
- `populate_metadata_cache()` loads the page indexes it is asked for from remote files, buffers
  and Python file-like objects too, not only from local paths.
- Reading from a Python file object, or from a buffer, takes a few large reads instead of thousands
  of small ones (#27). The data of a row group's column chunks is read with one call per run of
  nearby ranges (within 1 MiB), and the footer with one call (the last 64 KiB), where arrow-rs'
  synchronous reader read every page header and page body separately. Each read is a call into
  Python, and for a file object backed by a network a round trip: reading a 90 MiB file of 16 row
  groups from a file object that takes 1 ms per call went from 1966 calls and 2.5 s to 18 calls and
  0.14 s. An error raised by the file object itself is now raised as is, rather than wrapped in an
  `OSError` or a Parquet `ValueError`. The `bytes` each `read()` returns are kept as they are,
  not copied into a Rust buffer. A file-like that only implements `readinto` (an `io.RawIOBase`
  subclass) is read through `readinto`, skipping the extra buffer and copy of the inherited
  `read()`.
- Reading takes far fewer turns at the GIL, for each of which a busy Python thread makes it wait up
  to 5 ms. A table is handed to pyarrow at once rather than batch by batch, and `read_row_batches()`
  only releases the GIL if the next batch is not decoded yet. If it had to wait for the GIL, it
  decodes 3 more batches ahead, unless `read_ahead_batches` is given, and hands over all that are
  decoded at once. Next to a thread that never pauses, reading 16 row groups takes 65 ms instead of
  233 ms, streaming them 103 ms instead of 518 ms, and reading 100 small files 27 ms instead of
  1158 ms. With batches of the default 1024 rows, streaming takes 0.24 s instead of 8 s.
- Streaming batches of 1024 rows is about a third faster.
- `read_row_batches()` decodes `bytes`, `io.BytesIO` and Python file objects ahead in the background, as
  it does local files. File objects are still only read by the thread that asks for a batch.
- The first batch of a stream only waits for the first row group, even if that has few rows.
- Python file objects are read ahead: the calling thread reads the next row group while others decode
  the current one. Small row groups are read together, up to 4 MiB at once, unless there is much data
  of other columns between them, and large ones in parts of up to 24 MiB. If the calls of the file
  object prove slow, more is read at once, up to `read_ahead_bytes` (64 MiB): with 20 ms per call,
  reading a 90 MiB file of 16 row groups went from 372 ms and 17 calls to 125 ms and 3 calls.
  `ParquetFile(io.BytesIO(...))` uses the contents as they are when it is opened, without copying
  them, so the `BytesIO` may be changed or closed afterwards.
- `ParquetFileWriter` refuses a text-mode stream (`io.StringIO`, a file opened with `"w"`) with a
  `TypeError`, as well as a read-only (`TypeError`) or closed (`ValueError`) file, before writing
  anything. A text stream used to be accepted and have the Parquet bytes decoded into it as UTF-8,
  failing part-way through. Python file-like objects are now handled by
  [`pyo3-io`](https://github.com/jonasdedden/pyo3-io) instead of `pyo3-file`, which also gives
  `ParquetFile` the same up-front checks (a write-only file raises `TypeError`).
- Reading a Parquet file from a Python file-like object makes far fewer calls into Python. Page
  headers were decoded through an unbuffered reader, one `seek()` and `read(1)` per byte, and every
  short read took a separate trip into Python: a 15 MiB file took 1573 `read()` calls, now 102. Each
  read now attaches to Python once and completes there, and a non-seekable stream is read whole
  under a single attach. For a file-like object with 100 µs of latency per call, as a
  network-backed one has, reading that file drops from 261 ms to 22 ms.
  One that cannot seek is asked for more and more at once, up to half of what has been read, if each
  call proves slow: with 1 ms per call, reading a file of 69 MB went from 1,053 calls and 1.19 s to
  14 calls and 73 ms, at 85 instead of 66 MiB peak memory.
- The writers refuse a batch whose columns differ from the writer's schema by name or order with a
  `ValueError`, as pyarrow does. arrow-rs only compares column types, so a batch with columns
  `b, a` written to a schema `a, b` of the same types used to be written into the wrong columns.
- Reading a remote file's footer is retried on transient object store failures, as intended.
  The retry only fired for object store errors, but those always arrived wrapped in a Parquet
  error, so it never fired. For the same reason, a failing remote read now raises `OSError`
  (`Object store error: ...`) instead of `ValueError` (`Parquet error: External(...)`).
- Dataset metadata is now deterministic. `schema`, `version`, `created_by` and `column_compression`
  were taken from whichever file footer a concurrent read happened to finish first; they now always
  come from the dataset's alphanumerically first file.
- `ParquetDatasetWriter.close()` no longer fails when the writer received no batches and the output
  directory does not yet exist.
- `ParquetDatasetWriter.is_closed()` returned `True` for a writer that had never been written to.
- `Statistics.num_bytes` counted the whole underlying array rather than the rows in scope, so it was
  wrong for sliced arrays and for null rows with a non-empty range. `num_lines` and `num_chars` were
  already correct.
- Assigning to `ParquetDataset.metadata_sidecar_file` did not invalidate the cached file listing, so
  the sidecar could remain wrongly included in or excluded from the dataset.
- Reading a sidecar under a dataset path containing glob metacharacters either panicked (`[`
  unbalanced) or silently failed to find an existing sidecar (`[...]`, `*`).
- Reading a local Parquet file no longer transfers the same bytes twice. Byte ranges are served by
  positioned reads (`pread`) from a single descriptor instead of a duplicated descriptor wrapped in a
  buffer, removing the read amplification a large read buffer used to cause: on an 80 MiB dataset
  with a 16 MiB `file_buffer_size`, 160 MiB was read and 960 MiB requested from the kernel; now
  81 MiB and 82 MiB. Non-read syscalls drop by 84% — no descriptor duplication, no `lseek`, and one `statx`
  per file instead of two.
- Requesting a column a file does not have now raises `KeyError` instead of silently returning
  batches without that column. The statistics path already raised for the same mistake.
- The local sidecar exclusion compared a substring of the whole path, so a data file whose name
  merely ended with the sidecar name (`data_metadata.parquet` for a sidecar `_metadata.parquet`)
  was wrongly dropped from the dataset. It now matches whole path components.
- Corrected stub declarations in `__init__.pyi` that did not match the module: `__version__` is a
  `str` rather than an `int`, and `max_concurrent_io_ops` is not optional. `RowGroupMetadata.file_name`
  and `ParquetFile.read_row_group`'s `table_batch_size` were also wrong, and are covered under
  Changed below since the module side moved to meet them.

### Changed

- `ParquetFile.read_row_group()` with a `row_selection` that selects no rows returns an empty table
  with the file's schema, as `read()` does, instead of raising.
- A `bytes` argument to `ParquetFile(...)` is now read as the file's contents. Before, it was
  taken as a path (via `os.fspath`); pass a `str` or `pathlib.Path` for that instead.
- **Breaking change**: `ParquetFile.from_s3`, `ParquetDataset.from_s3` and `S3Config` are gone:
  every source is opened by the constructor, an object store by URL. Instead of
  `ParquetDataset.from_s3(S3Config(bucket, region=..., endpoint=...), prefix)` write
  `ParquetDataset(f"s3://{bucket}/{prefix}", storage_options={"aws_region": ..., "aws_endpoint":
  ...})`. The constructor's keyword arguments are now keyword-only, and the dataset takes
  `prefetch_files` and `read_ahead_batches` for object stores as `from_s3` did.
- **Breaking change**: a dataset's files are named relative to its `source`, locally and in object
  stores alike: `exclude_files`, `metadata_sidecar_file` and the `files` and `exclude_files`
  properties all use names like `"part-1.parquet"` or `"year=2024/part-1.parquet"`, with `/`
  separators. A name starting with `/` is taken from the root of the filesystem or store instead.
  `from_s3`'s `exclude_keys` and `metadata_sidecar_key` were full keys within the store; `files`
  returned absolute paths. `source` of a file or dataset opened from an object store is its URL,
  and so is what `str()` shows, instead of the key.
- **Breaking change**: `disco.parquet` is one flat namespace, like `pyarrow.parquet`, and
  `disco.parquet.utils` is gone, along with its `div_ceil` helper and `concat` (see below). The API
  reference groups the namespace into sections (reading, row selection, writing, write options,
  metadata, ...) instead.
- **Breaking change**: the public API is trimmed to what has a counterpart in `pyarrow.parquet` or
  arro3, so that `disco.parquet` is about reading and writing Parquet and nothing around it.
  Removed, with what to use instead:
  - `repartition_dataset` and `concat`: read with `ParquetDataset`/`ParquetFile` and write the
    batches with `ParquetDatasetWriter`/`ParquetFileWriter`.
  - `cast_array` and `cast_record_batch`: pass `schema=` to `read_row_batches`/`read_row_group`, or
    cast with `pyarrow` (`Array.cast`, `RecordBatch.cast`).
  - `ParquetFileInfo`, `ParquetFile.file_info` and `gather_parquet_file_info` on both readers:
    `metadata().row_groups`, whose entries carry `file_name` and `num_rows`.
  - `ParquetFile.head` and `ParquetFile.tail`: `RowSelection.range(0, n)` and
    `RowSelection.range(num_rows - n, num_rows)`. To combine one with `RowSelection.intersection`,
    which keeps whatever the longer operand selects past the end of the shorter one, spell out the
    trailing skip as `head` did: `RowSelection.from_selectors([RowSelector.select(n),
    RowSelector.skip(num_rows - n)])`.
  - Dataset size estimates: `ParquetDataset.approx_num_rows`, the `max_files` parameter of
    `ParquetDataset.metadata` (which is now always exact), and `approximated_with_num_files`,
    `total_num_files`, `memory_size` and `additional_schemas` on `ParquetMetadata`. Use
    `ParquetDataset.num_files` for the file count.
  - The `ColumnPath` class: `column_compression` keys are column names, or sequences of names for
    nested columns, as before.
  - The `DEFAULT_*` constants. The defaults are those shown in the writers' signatures and
    docstrings.
- Classes report `disco.parquet` as their module, so reprs, error messages and `help()` show
  `disco.parquet.ParquetFile` rather than `builtins.ParquetFile`.
- **Breaking change**: column statistics are removed, so that `disco.parquet` is only about reading
  and writing Parquet files and datasets. This removes `ParquetFile.column_statistics`,
  `ParquetDataset.column_statistics` and the `Statistics` class, along with the
  `disco-parquet-compute` crate that implemented them. Line, byte and character counts can be
  computed on the batches the readers return, e.g. with `pyarrow.compute`.
- Remote files are read through a small `AsyncFileReader` of our own over `object_store`, instead
  of parquet's `ParquetObjectReader`, which arrow-rs deprecated (apache/arrow-rs#10308). It
  reads the same byte ranges, so request patterns do not change. parquet's `object_store`
  feature is no longer needed.
- **Breaking change**: `ParquetFile.read_row_group` always returns a `pyarrow.Table`, like
  `pyarrow.parquet.ParquetFile.read_row_group`. It used to return a `pyarrow.RecordBatch` unless
  `table_batch_size` was passed. `table_batch_size` now only sets the maximum chunk size of the
  table. A row group too large for a single batch is no longer an error but a multi-chunk table.
- The type stub is generated rather than hand-written. The hand-maintained
  `python/disco/parquet/__init__.pyi` is replaced by `python/disco/parquet/_lib.pyi`, produced by
  stock `maturin generate-stubs` from PyO3's `experimental-inspect` introspection data (`just stubs`)
  and held fresh by a `stubs-check` CI job. It passes `mypy --strict` and `stubtest`.
  User-visible consequence: `read_row_batches` now returns the named iterator classes `FileRecordBatchIterator` /
  `DatasetRecordBatchIterator` (exported from `disco.parquet._lib`) instead of `Any`; integer
  parameters accept any `SupportsIndex`.
- **Not for release yet**: PyO3 0.29 → 0.30.1, which needs arrow-rs on pyo3 0.30. No arrow-rs
  release has that yet, so `arrow`/`parquet` are pinned to the git head of apache/arrow-rs#11692
  (60.2.0 + the bump). Switch back to a crates.io version once one is out.
- The pinned Rust toolchain moves to 1.100 and the MSRV (`rust-version`) from 1.88 to 1.95, which
  object_store 0.14.3 and parking_lot 0.13 require. Every crate now inherits `rust-version`, so
  Cargo's MSRV-aware resolver honours it.
- arrow-rs 59.1 → 60.2, object_store 0.13 → 0.14, pyo3-file 0.17 → 0.19, pyo3-log 0.13.4 → 0.13.5.
  `RowGroupMetadata.ordinal` is an `i32` upstream now. `ParquetObjectReader` is deprecated upstream
  (apache/arrow-rs#10308); the uses are marked `#[expect(deprecated)]` until they are migrated.
- `ParquetCompression` is a plain alias for a union of single-value `Literal`s rather than a PEP 695
  `type` alias, so that `stubtest` can verify it without an allowlist. Type checkers see the same
  type. At runtime it is now a `typing.Union`, so `typing.get_args(ParquetCompression)` returns the
  `Literal`s rather than the strings.
- `ArrowSchemaExportable` / `ArrowArrayExportable` / `ArrowStreamExportable` now type their
  arguments and results as `CapsuleType` rather than `object`, which is what the PyCapsule interface
  passes and what `pyarrow-stubs` declares, so pyarrow's own classes satisfy them.
- `disco.parquet.utils.concat` typed `column_compression` as `dict[ColumnPath | str, ...]`, but the
  writers reject a `ColumnPath` instance outright — the accepted key is a `str` or a sequence of
  `str`. Annotation only; no runtime behaviour changed.
- **Breaking change**: Ray support is removed. The `disco.parquet.ray_utils` module, the `ray`
  optional dependency and extra, and their tests are gone. Ray Data changed its default block
  parallelism in 2.55, so `ray_utils.repartition_dataset` no longer produced the row group sizes it
  was asked for, and keeping the helper meant pinning Ray and adapting it to a moving target. Use
  `repartition_dataset` directly, or drive `ParquetDataset` from whichever scheduler you prefer.
- `arrow` and `parquet` move to 59.1.0 and `pyo3` to 0.29.0 (`pyo3-file` 0.17.0, `pyo3-log`
  0.13.4), alongside updates to the rest of the Rust and Python dependency sets. The minimum
  supported Rust version is now declared as 1.88 in `Cargo.toml`, and the toolchain used to build
  is 1.97.
- **Breaking change**: a `ParquetDataset` is now a snapshot of its files. The file listing and
  metadata are read once and never revalidated against storage, matching other Parquet libraries and
  removing a `stat` from every call. Files added after a dataset was first listed require a new
  `ParquetDataset`, or an assignment to `exclude_files` / `metadata_sidecar_file` to drop the caches.
- **Breaking change**: `close()` is idempotent on both writers. `ParquetFileWriter.close()`
  previously raised on a second call, which could mask the original error when `__exit__` called it
  after a failure inside the `with` block.
- **Breaking change**: `write_batch()` after `close()`, or after a failed `write_batch()`, now raises
  `ValueError: I/O operation on closed writer`. On `ParquetDatasetWriter` the former silently
  reopened and truncated the first output file.
- `ParquetMetadata.num_rows` is reported as a signed value, matching `RowGroupMetadata.num_rows` and
  the Parquet format. No effect on Python callers.
- **Breaking change**: `RowGroupMetadata.file_name` is now a `str` rather than a `Path`, for the same
  reason `ParquetDataset.source` became one in 0.5.0: for a remote dataset it is an object-store key,
  which has no filesystem-path semantics.
- **Breaking change**: `ParquetFile.read_row_group`'s `table_batch_size`, `row_selection` and
  `row_selection_policy` are now keyword-only.
- **Breaking change**: `file_buffer_size` is removed from `ParquetDataset` and both writers; drop
  the argument. It no longer tuned anything:
  - Reading: column data is fetched exactly, so read-ahead only serves the small structural reads
    (footer length, page headers). Any read-ahead of 32 bytes or more already reached the minimum
    number of reads, and above that it only over-read. Local files now always get a fixed 8 KiB.
  - Writing local paths: arrow-rs already buffers the output itself, and since arrow-rs 60 an
    extra buffer of any size up to 1 MiB left the number of writes unchanged. Local files are
    now written without one.
- `max_concurrent_io_ops=0` is rejected at construction. It previously became a semaphore with no
  permits, so any metadata read hung forever.
- Read-only `ParquetDataset` and `ParquetFile` methods no longer take a mutable borrow, so several
  can be used concurrently on the same object.
- `ParquetDataset.read_row_batches` now documents that `row_selection` applies per file rather than
  across the dataset. Behaviour is unchanged; it was simply undocumented.

## [0.5.0] - 2026-05-04

### Added

- Object store read support: `from_s3` constructor on `ParquetFile` and `ParquetDataset`, and `S3Config` class for reading Parquet directly from S3-compatible object storage

### Changed

- **Breaking change**: `ParquetDataset.source` and `ParquetFile.source` type changed from `Path` to `str` to support both local paths and remote (S3) key prefixes

## [0.4.4] - 2026-03-23

### Added

- Added `disco.parquet.ray_utils` to provide common distributed parquet processing utilities for data pipelines on Ray. Including: `repartition_dataset`, `rename_sharded_files`, `ray_data_execution_context`.

## [0.4.3] - 2026-02-10

### Added

- Experimental methods `populate_metadata_cache` and `clear_metadata_cache` to `ParquetFile` for reading page indexes
- Experimental parameter `row_selection_policy` to `read_row_group` and `read_row_batches` of `ParquetFile` for
  adjusting how row selections should be materialized.
- Enums `PageIndexPolicy` and `RowSelectionPolicy` for controlling the above-mentioned parameters

### Changed

- Switched `arrow-rs` and `parquet` versions to commit `d738d35` of `jonded94` fork as the bugfix in the previous 
  version is potentially wrong

## [0.4.2] - 2026-02-09 (POTENTIALLY BROKEN RELEASE - DO NOT USE)

### Added

- `ParquetFile.read_row_group` now accepts the `row_selection` parameter

### Changed

- Switched `arrow-rs` and `parquet` versions to commit `b52e04` of `jonded94` fork (https://github.com/jonded94/arrow-rs/commit/b52e04378433306e1179274e282c8c3cddf2f558)
  to fix an upstream bug around decoding data pages with `row_selection`

## [0.4.1] - 2026-02-05

### Changed

- Raised `arrow-rs` and `parquet` versions to the newest `main` commit, `pyo3` to `0.27.1`

## [0.4.0] - 2025-12-12

### Added

- `RowSelector` and `RowSelection` for selecting to read only specific rows in a parquet file or datasets
- `row_selection` parameter to `ParquetFile.read_row_batches` and `ParquetDataset.read_row_batches`
- `head` and `tail` methods on `ParquetFile` for generating `RowSelector` that select the first or last N rows
- `ParquetFile.read_row_group` has a new parameter `table_batch_size` which can be set to an integer to let the
  return type of that function be `pyarrow.Table` instead of `pyarrow.RecordBatch`. This solves a critical issue with
  parquet files that have row groups that are so large that they can't be expressed as a singular `RecordBatch`.
  The `pyarrow.Table` object solves this by internally expressing the column arrays as `pyarrow.ChunkedArray`, which are
  just split up representations of the entire column.
- A `concat` function at `disco.parquet.utils` for concatenating arbitrary `ParquetFile` or `ParquetDataset` into a
  parquet file or parquet dataset output
- `WriterVersion` enum for specifying the parquet writer version to use
- Parameter `writer_version` to `ParquetFileWriter`, `ParquetDatasetWriter`, `repartition_dataset` and `utils.concat`
- `file_buffer_size` parameter to `Parquet[File/Dataset]` and `Parquet[File/Dataset]Writer` for enabling & configuring
  IO buffering

### Fixed

- `ParquetDataset.[metadata/approx_num_rows/column_statistics]` now does not crash on datasets with less than 10 files
- `ParquetFile.read_row_group` now actually checks whether the full row group was read into a singular `RecordBatch`
  instead of silently potentially omitting output

### Changed

- Write parquet files with `WriterVersion::V2` by default (V1 was the default before, while most tools such as `pyarrow`
  also write parquet files with V2 per default as this has both compression and performance benefits)
- Re-enabled Rust tests again
- Enforce a lot of stricter linting rules and apply them to all packages in the workspace
- `repartition_dataset` now logs a message on start and end of the repartitioning, as well as status messages during
  repartitioning.
- `repartition_dataset` now no longer artificially hardcodes the record batch size it uses for reading to 1024, but sets
  it to `target_rows_per_row_group` by default or is configurable through `batch_size`
- `repartition_dataset` now releases the GIL during the reading & writing operation of each batch
- All functions across `ParquetFile`, `ParquetDataset`, `ParquetFileWriter` and `ParquetDatasetWriter` now release GIL
  in operations that might take a long time
- All file IOs are by default buffered with a 1 MiB buffer

## [0.3.2] - 2025-09-26

### Fixed

- Correctly export `cast_arrow` and `cast_record_batch`

## [0.3.1] - 2025-09-26

### Added

- Methods `cast_record_batch` & `cast_arrow` that expose the type coercion methods introduced in 0.3.0
- Python Protocols `ArrowSchemaExportable`, `ArrowArrayExportable` and `ArrowStreamExportable` for checking whether a
  Python object implements the required PyCapsule interface methods (https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html)
- Wrapper classes `PyCapsuleArrowSchemaAdapter`, `PyCapsuleArrowArrayAdapter` and `PyCapsuleArrowStreamAdapter` for
  testing whether a certain object behaves correctly with objects solely exposing the PyCapsuleInterface and nothing
  else

### Changed

- Parameter `schema` now correctly type hinted with `ArrowSchemaExportable` as an additional allowed input type in
  - `ParquetFile.read_row_batches`
  - `ParquetFile.read_row_group`
  - `ParquetDataset.read_row_batches`
  - `repartition_dataset`
  - `ParquetFileWriter.__init__`
  - `ParquetDatasetWriter.__init__`
- Parameter `batch` now correctly type hinted with `ArrowArrayExportable` as an additional allowed input type in
  - `ParquetFileWriter.write_batch`
  - `ParquetDatasetWriter.write_batch`
- All the above-mentioned methods are tested whether they work both normally and with the `PyCapsule[...]Adapter`s

## [0.3.0] - 2025-09-16

### Added
- `schema` parameter is added to perform best-effort data coercion on read/write via:
    - `repartition_dataset`
    - `ParquetDataset.read_row_batches`
    - `ParquetFile.read_row_batches`
    - `ParquetFile.read_row_group`
- New `additional_schemas` property on `ParquetMetadata`

### Changed
- Major refactor of monolithic crate into 3 more granular crates in one workspace:
    - `disco-parquet-core`: Core functionality for performing IO and metadata inspection
    - `disco-parquet-compute`: Auxiliary functionality for statistics
    - `disco-parquet-pyo3`: Python bindings layer

## [0.2.3] - 2025-08-06

### Fixed

- `gather_parquet_file_info` of `ParquetDataset` no longer skips files that are empty, but returns a `ParquetFileInfo`
  object with `num_row_groups` == 0

## [0.2.2] - 2025-07-04

### Added

- `ParquetDataset.exclude_files` property:
  - Accepts a sequence of relative and/or absolute paths inside the dataset which shall be excluded from all
    computations on the dataset

### Changed

- Begin using `fs_err` crate for filesystem operations, resulting in more descriptive error messages which should
  always contain the absolute paths of files for which operations failed

### Fixed

- Enable truncation of page-level statistic headers, which previously could not be truncated, causing PyArrow to
  be unable to read some files written through `disco-parquet`.

## [0.2.1] - 2025-06-03

### Added

- Expose new `coerce_types`, `statistics_enabled`, `statistics_truncate_length` and `column_index_truncate_length`
  parameters for all classes and functions writing parquet output
  - Current issues:
    - `statistics_truncate_length` and/or `column_index_truncate_length` appear to still be bugged somehow though
      (https://github.com/apache/arrow-rs/issues/7489#issuecomment-2877156966)
    - `coerce_type` seems to not solve an issue with slightly different list array schemata between `pyarrow` and
      `disco-parquet`
- New `DEFAULT_STATISTICS_TRUNCATE_LENGTH` and `DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH` constants
- New `EnabledStatistics` Enum-esque class

### Changed

- `ParquetDataset` now also reads datasets which consist of symlinks

## [0.2.0] - 2025-04-28

### Changed
- **Breaking** - Begin building Python 3.12 wheels instead of 3.10
- `Parquet[File/Dataset]Writer` implement `Send` now, making it possible to use them in a multi-threaded context
    as long as they are not directly passed between threads.
        - Note that they still perform writes in a blocking fashion, therefore this is not providing any
          direct performance gain but simply unblocking usage in a threaded context.

## [0.1.12] - 2025-04-10

### Fixed

- `Parquet[File/Dataset]Writer` now also write user-defined key-value file metadata into the Parquet metadata, not only
  implicitly as part of the Arrow schema
- Declared `pyarrow` version `19.0.0` as explicitly incompatible with `disco-parquet` since files written with
  `Parquet[File/Dataset]Writer` can't be read with `pyarrow.ParquetFile` in this `pyarrow` version
- Let `cargo clippy` warnings also fail the CI job instead of just emitting a silent warning in stderr

## [0.1.11] - 2025-04-04

### Added

- `ParquetFileWriter` and `ParquetDatasetWriter` for writing parquet files and datasets
  - They can write larger than memory files and only keep buffers of as little data as possible
- `ParquetDataset.metadata()` method which mirrors `ParquetFile.metadata()`
  - This will look at all files in the dataset per default to retrieve the total row count, although for performance
    reasons this can be limited to a subset of the files, whose results will be extrapolated
- Parameters `compression` and `column_compression` on everything which writes data to set which compression algorithm
  shall be used
- `DEFAULT_NUM_ROWS_PER_ROW_GROUP`, `DEFAULT_NUM_ROWS_PER_FILE` and `DEFAULT_COMPRESSION` constants 
- `Compression` and `ColumnPath` classes
- CI jobs for building Backstage & API documentation (using `pdoc`)

### Changed

- Update `arrow-rs` to the current git dev version (move to 55.0.0 as soon as that releases) to enable updating PyO3 to 
  0.24
- Update `PyO3` to 0.24.1
- Extensively documented all classes, attributes and methods which are exposed to Python
- Expose compression algorith in `RowGroupMetadata`

### Fixed

- `repartition_dataset()` does no longer crash on an empty dataset
- `ParquetDataset.read_row_batches()` does no longer prematurely exit if one of the parquet files happens to be empty

## [0.1.10] - 2025-03-24

### Added

- The `repartition_dataset` function was added: for now, this is single-threaded 

### Changed

- Sort parquet dataset files in `ParquetDataset.traverse()` alphanumerically instead of lexicographically
- Various test improvements

### Fixed

- Fix 1-indexing padding bug on dataset with exactly 10\*\*N files
- Consume parquet files in `ParquetDataset` the right way round (front-to-back)

## [0.1.9] - 2025-03-07

### Added

- The `column_statistics` function was also added to `ParquetFile`

### Changed

- The `column_statistics` call now has a `num_rows` parameter instead of `num_row_batches` and `num_rows_per_row_batch`
- Extensive internal code cleanup, moved `ParquetFile` and `ParquetDataset` implementations into their own dedicated 
  files

## [0.1.8] - 2025-03-04

### Added

- A bunch more documentation to commonly used functions of `ParquetFile` and `ParquetDataset`
- A `column_names` parameter to every RowGroup reader which can be used to limit the columns to read
  - Done with a new `get_column_filter_projection` function copied over from `rust-pqrs`
    (let's merge these two codebases ASAP)
- A `approx_num_rows` function to `ParquetDataset` for approximating the total number of rows of a dataset by looking
  at a subset of its file footers
- A `column_statistics` function to `ParquetDataset` for computing statistics (with `utils::statistics`) for a given set
  of columns
- A `num_files` property to `ParquetDataset` to determine the number of files that the dataset consists of
- Add CI job for executing Rust unittests with `cargo test`
- A new `TakeOptIterator` trait in new `utils::itertools` module which enables every `Iterator` to have a `take_opt` 
  method which can be used to either not do anything or to limit the amount of items retrieved from an iterator
- `utf8_length` and `length_flattened` methods in a new `utils::compute` module
- `utils::statistics` for column specific statistics such as `num_rows`, `num_lines`, `num_bytes`, `num_chars` for 
  list-type arrays

### Changed

- Sped up builds even more by implement platform specific caches (instead of caching all build artifacts of all 
  platforms in one key)
- Use new modern `k8s-arm` ARM CI runners instead of `macos-arm-container`
- Overhauled test data generation, now an arbitrary amount of columns with arbitrary types can be requested

## [0.1.7] - 2025-02-06

### Added

- A proper `__version__` module constant + tests that validate that `Cargo.toml` is up to date with the `__version__` 
  constant

### Changed

- Instead of Python version specific wheels, `disco-parquet` is now built in stable ABI mode,
  which should allow consuming this package from every Python version >= 3.10
- Build improvements
  - Implemented caching of the `CARGO_HOME` and `CARGO_TARGET_DIR`
  - macOS wheels are now built with a new custom macOS VM image that has most tools already installed
