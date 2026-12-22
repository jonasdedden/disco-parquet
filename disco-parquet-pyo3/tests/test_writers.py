import asyncio
import functools
import io
import itertools
import textwrap
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pyarrow
import pyarrow.parquet
import pytest

from disco.parquet import (
    Compression,
    EnabledStatistics,
    ParquetDataset,
    ParquetDatasetWriter,
    ParquetFile,
    ParquetFileWriter,
    WriterVersion,
)
from tests.conftest import PyCapsuleArrowArrayAdapter, PyCapsuleArrowSchemaAdapter
from tests.testutils import IOEvent, div_ceil, requires_strace, row_group_sizes, trace_io_syscalls


@pytest.mark.parametrize(
    "compression, expected_pyarrow_compression",
    [
        ("uncompressed", "UNCOMPRESSED"),
        (Compression("uncompressed"), "UNCOMPRESSED"),
        ("snappy", "SNAPPY"),
        (Compression("snappy"), "SNAPPY"),
        ("gzip(1)", "GZIP"),
        (Compression(compression="gzip", compression_level=4), "GZIP"),
        ("brotli(1)", "BROTLI"),
        (Compression(compression="brotli", compression_level=2), "BROTLI"),
        ("lz4_legacy", "UNKNOWN"),  # lz4 is not supported by PyArrow
        (Compression(compression="lz4_legacy"), "UNKNOWN"),  # lz4 is not supported by PyArrow
        ("zstd(1)", "ZSTD"),
        (Compression(compression="zstd", compression_level=3), "ZSTD"),
        ("lz4", "LZ4"),  # LZ4_RAW internally
        (Compression(compression="lz4"), "LZ4"),  # LZ4_RAW internally
    ],
)
def test_compressions(tmp_path: Path, compression: Compression | str, expected_pyarrow_compression: str) -> None:
    file_path = tmp_path / "0.parquet"
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    row_nums = 10_000
    with ParquetFileWriter(file_path, schema, compression=compression) as writer:
        writer.write_batch(pyarrow.RecordBatch.from_pydict({"A": list(range(row_nums))}, schema=schema))
    parquet_file = ParquetFile(file_path)
    assert list(
        itertools.chain.from_iterable(record_batch.to_pylist() for record_batch in parquet_file.read_row_batches())
    ) == [{"A": i} for i in range(row_nums)]

    actual_column_compression = parquet_file.metadata().column_compression
    assert actual_column_compression
    used_compression = actual_column_compression["A"]
    expected_compression = (
        Compression.from_string(compression) if isinstance(compression, str) else compression
    ).compression
    assert used_compression == expected_compression

    # Double-check compressions with PyArrow
    pyarrow_meta = pyarrow.parquet.ParquetFile(file_path).metadata
    pyarrow_compression = pyarrow_meta.row_group(0).column(0).compression
    assert pyarrow_compression == expected_pyarrow_compression


@pytest.mark.parametrize("compression", ["uncompressed", "snappy", "gzip(1)", "brotli(1)", "lz4", "zstd(1)", "lz4_raw"])
@pytest.mark.parametrize("target_rows_per_row_group", [10, 100, 1_000, 3_254, 9_999, 10_000, 10_001])
@pytest.mark.parametrize("use_pycapsule_adapter", [True, False])
def test_file(tmp_path: Path, compression: str, target_rows_per_row_group: int, use_pycapsule_adapter: bool) -> None:
    schema = pyarrow.schema(
        [
            pyarrow.field("A", type=pyarrow.int64(), nullable=True, metadata={b"foo": b"bar"}),
        ],
        metadata={b"biz": b"baz"},
    )

    file_path = tmp_path / "test.parquet"
    row_write_batches = [9_000, 1, 90, 9, 900]  # Total sum is 10_000
    total_num_rows = sum(row_write_batches)
    with ParquetFileWriter(
        file_path,
        PyCapsuleArrowSchemaAdapter(schema) if use_pycapsule_adapter else schema,
        target_rows_per_row_group=target_rows_per_row_group,
        compression=compression,
    ) as writer:
        i = 0
        for row_nums in row_write_batches:
            record_batch = pyarrow.RecordBatch.from_pydict({"A": list(range(i, i + row_nums))}, schema=schema)
            writer.write_batch(PyCapsuleArrowArrayAdapter(record_batch) if use_pycapsule_adapter else record_batch)
            i += row_nums

    file = ParquetFile(file_path)
    assert list(itertools.chain.from_iterable(row_batch.to_pylist() for row_batch in file.read_row_batches())) == [
        {"A": i} for i in range(total_num_rows)
    ]
    metadata = file.metadata()
    assert metadata.num_rows == total_num_rows
    assert metadata.num_row_groups == div_ceil(total_num_rows, target_rows_per_row_group)
    assert metadata.schema == schema
    assert metadata.schema.field("A").metadata == schema.field("A").metadata
    assert metadata.schema.metadata == schema.metadata
    arrow_metadata = pyarrow.parquet.ParquetFile(file_path).metadata.metadata
    # Popping 'ARROW:schema' simultaneously ensures that we store the original arrow schema, as well it enables the
    # check for the test of user-defined key-value metadata to work
    assert arrow_metadata
    arrow_metadata.pop(b"ARROW:schema")
    assert arrow_metadata == schema.metadata
    assert all(row_group.num_rows == target_rows_per_row_group for row_group in metadata.row_groups[:-1])
    assert metadata.row_groups[-1].num_rows <= target_rows_per_row_group
    assert metadata.column_compression == {"A": Compression.from_string(compression).compression}


def test_file_buffer() -> None:
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    row_nums = 10_000
    buffer = io.BytesIO()
    with ParquetFileWriter(buffer, schema) as writer:
        writer.write_batch(pyarrow.RecordBatch.from_pydict({"A": list(range(row_nums))}, schema=schema))
    assert pyarrow.parquet.read_table(buffer).to_pylist() == [{"A": i} for i in range(row_nums)]


@pytest.mark.parametrize("compression", ["uncompressed", "snappy", "gzip(1)", "lz4", "zstd(1)", "lz4_raw"])
@pytest.mark.parametrize("target_rows_per_row_group", [10, 100, 1_000, 3_254, 9_999, 10_000, 10_001])
@pytest.mark.parametrize("target_rows_per_file", [100, 1_000, 9_000, 9_999, 10_000, 10_001])
@pytest.mark.parametrize("use_pycapsule_adapter", [True, False])
def test_dataset(
    tmp_path: Path,
    compression: str,
    target_rows_per_row_group: int,
    target_rows_per_file: int,
    use_pycapsule_adapter: bool,
) -> None:
    schema = pyarrow.schema(
        [
            pyarrow.field("A", type=pyarrow.int64(), nullable=True, metadata={b"foo": b"bar"}),
        ],
        metadata={b"biz": b"baz"},
    )

    dataset_path = tmp_path / "dataset"
    row_write_batches = [9_000, 1, 90, 9, 900]  # Total sum is 10_000
    total_num_rows = sum(row_write_batches)
    num_expected_files = div_ceil(total_num_rows, target_rows_per_file)

    if target_rows_per_file < target_rows_per_row_group:
        with pytest.raises(ValueError):
            ParquetDatasetWriter(
                dataset_path,
                PyCapsuleArrowSchemaAdapter(schema) if use_pycapsule_adapter else schema,
                target_rows_per_row_group=target_rows_per_row_group,
                target_rows_per_file=target_rows_per_file,
                compression=compression,
            )
        return

    with ParquetDatasetWriter(
        dataset_path,
        schema,
        target_rows_per_row_group=target_rows_per_row_group,
        target_rows_per_file=target_rows_per_file,
        compression=compression,
        num_expected_files=num_expected_files,
    ) as writer:
        i = 0
        for row_nums in row_write_batches:
            record_batch = pyarrow.RecordBatch.from_pydict({"A": list(range(i, i + row_nums))}, schema=schema)
            writer.write_batch(PyCapsuleArrowArrayAdapter(record_batch) if use_pycapsule_adapter else record_batch)
            i += row_nums

    dataset = ParquetDataset(dataset_path)
    assert list(itertools.chain.from_iterable(row_batch.to_pylist() for row_batch in dataset.read_row_batches())) == [
        {"A": i} for i in range(total_num_rows)
    ]

    metadata = dataset.metadata()
    assert metadata.schema == schema
    assert metadata.schema.field("A").metadata == schema.field("A").metadata
    arrow_metadata = pyarrow.parquet.ParquetFile(Path(dataset.source) / dataset.files[0]).metadata.metadata
    # Popping 'ARROW:schema' simultaneously ensures that we store the original arrow schema, as well it enables the
    # check for the test of user-defined key-value metadata to work
    assert arrow_metadata
    arrow_metadata.pop(b"ARROW:schema")
    assert arrow_metadata == schema.metadata
    assert metadata.schema.metadata == schema.metadata
    assert metadata.column_compression == {"A": Compression.from_string(compression).compression}
    assert metadata.num_rows == total_num_rows
    assert dataset.num_files == div_ceil(total_num_rows, target_rows_per_file)
    files = [Path(dataset.source) / file for file in dataset.files]
    expected_idx_length = len(str(num_expected_files))
    assert all(
        file.name == f"part-{idx + 1:0{expected_idx_length}d}-of-{num_expected_files}.parquet"
        for idx, file in enumerate(files)
    )

    max_row_groups_per_file = div_ceil(target_rows_per_file, target_rows_per_row_group)
    for idx, file in enumerate(files):
        rows_per_row_group = row_group_sizes(file)
        assert all(num_rows == target_rows_per_row_group for num_rows in rows_per_row_group[:-1])
        assert rows_per_row_group[-1] <= target_rows_per_row_group
        if idx < len(files) - 1:
            assert sum(rows_per_row_group) == target_rows_per_file
            assert len(rows_per_row_group) == max_row_groups_per_file
        else:
            assert sum(rows_per_row_group) <= target_rows_per_file
            assert len(rows_per_row_group) <= max_row_groups_per_file


@pytest.mark.parametrize("target_rows_per_file", [99, 100, 101, 1_000, 9_999, 10_000, 10_001])
@pytest.mark.parametrize("filename_index_digits", [None, 0, 1, 2, 3, 4])
@pytest.mark.parametrize("set_num_expected_files", [False, True])
def test_dataset_filename_formatting(
    tmp_path: Path, target_rows_per_file: int, filename_index_digits: int | None, set_num_expected_files: bool
) -> None:
    dataset_path = tmp_path / "dataset"
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    row_write_batches = [9_000, 1, 90, 9, 900]  # Total sum is 10_000
    total_num_rows = sum(row_write_batches)
    expected_num_files = div_ceil(total_num_rows, target_rows_per_file)
    with ParquetDatasetWriter(
        dataset_path,
        schema,
        target_rows_per_row_group=target_rows_per_file,
        target_rows_per_file=target_rows_per_file,
        filename_index_digits=filename_index_digits,
        num_expected_files=expected_num_files if set_num_expected_files else None,
    ) as writer:
        i = 0
        for row_nums in row_write_batches:
            writer.write_batch(pyarrow.RecordBatch.from_pydict({"A": list(range(i, i + row_nums))}, schema=schema))
            i += row_nums

    dataset = ParquetDataset(dataset_path)
    assert list(itertools.chain.from_iterable(row_batch.to_pylist() for row_batch in dataset.read_row_batches())) == [
        {"A": i} for i in range(total_num_rows)
    ]
    files = [Path(dataset.source) / file for file in dataset.files]
    expected_idx_length = len(str(expected_num_files))

    # if filename_index_digits is explicitly set, pad indexes by that amount
    if filename_index_digits is not None:
        index_strings = [f"{idx + 1:0{filename_index_digits}d}" for idx in range(len(files))]
    # if it's not explicitly set, but num of expected files is set, the writer shall infer an index padding
    elif filename_index_digits is None and set_num_expected_files:
        index_strings = [f"{idx + 1:0{expected_idx_length}d}" for idx in range(len(files))]
    # otherwise, don't pad at all
    else:
        index_strings = [f"{idx + 1}" for idx in range(len(files))]
    suffix = f"-of-{expected_num_files}" if set_num_expected_files else ""

    assert all(file.name == f"part-{index_strings[idx]}{suffix}.parquet" for idx, file in enumerate(files))


@pytest.mark.parametrize(
    "writer_type",
    [
        ParquetFileWriter,
        ParquetDatasetWriter,
    ],
)
def test_threading(writer_type: type[ParquetFileWriter] | type[ParquetDatasetWriter], tmp_path: Path) -> None:
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    writer: ParquetFileWriter | ParquetDatasetWriter
    if writer_type is ParquetFileWriter:
        path = tmp_path / "test.parquet"
        writer = ParquetFileWriter(path, schema)
    elif writer_type is ParquetDatasetWriter:
        path = tmp_path
        writer = ParquetDatasetWriter(path, schema)
    else:
        raise TypeError

    def gen_batch(start: int, num_rows: int) -> pyarrow.RecordBatch:
        return pyarrow.RecordBatch.from_pydict({"A": list(range(start, start + num_rows))}, schema=schema)

    async def write_batch_async(
        async_writer: ParquetFileWriter | ParquetDatasetWriter, batch: pyarrow.RecordBatch
    ) -> None:
        async_writer.write_batch(batch)

    async def write_batches(async_writer: ParquetFileWriter | ParquetDatasetWriter) -> None:
        await asyncio.gather(*[write_batch_async(async_writer, gen_batch(i, 100)) for i in range(0, 500, 100)])

    asyncio.run(write_batches(writer))

    def write_batch_thread(thread_writer: ParquetFileWriter | ParquetDatasetWriter, batch: pyarrow.RecordBatch) -> None:
        thread_writer.write_batch(batch)

    with ThreadPoolExecutor(max_workers=5) as pool:
        func = functools.partial(write_batch_thread, writer)
        list(pool.map(func, [gen_batch(i, 100) for i in range(500, 1000, 100)]))

    writer.close()

    reader: ParquetFile | ParquetDataset
    if writer_type is ParquetFileWriter:
        reader = ParquetFile(path)
    elif writer_type is ParquetDatasetWriter:
        reader = ParquetDataset(path)
    else:
        raise TypeError

    full_data = list(
        itertools.chain.from_iterable(record_batch.to_pylist() for record_batch in reader.read_row_batches())
    )
    async_data, thread_data = full_data[:500], full_data[500:]
    # Data written async is guaranteed to be exactly sorted, since the underlying call is actually blocking and thereby
    # the writes are sequential
    assert async_data == [{"A": i} for i in range(500)]
    # Data written threaded is not strictly guaranteed to be sorted, but at least the batches of 100 rows have to stay
    # intact since the underlying call is using locks
    thread_data_split = [thread_data[i : i + 100] for i in range(0, 500, 100)]
    assert all([{"A": j} for j in range(i, i + 100)] in thread_data_split for i in range(500, 1000, 100))


@pytest.mark.parametrize(
    "statistics_level,statistics_truncate_length",
    [
        (EnabledStatistics.NONE, 1),
        (EnabledStatistics.CHUNK, 1024),
        (EnabledStatistics.CHUNK, 7 * 1024 * 1024),
        (EnabledStatistics.CHUNK, 8 * 1024 * 1024),
        (EnabledStatistics.CHUNK, None),
        (EnabledStatistics.PAGE, 1024),
        (EnabledStatistics.PAGE, 7 * 1024 * 1024),
        (EnabledStatistics.PAGE, 8 * 1024 * 1024),
        (EnabledStatistics.PAGE, None),
    ],
)
def test_page_statistics_pyarrow_compatibility(
    statistics_level: EnabledStatistics, statistics_truncate_length: int | None, tmp_path: Path
) -> None:
    # Originally, this test tested for this 'arrow' issue: https://github.com/apache/arrow/issues/46404
    # Apparently with 'arrow-rs' 56.X something changed to no longer make this test fail at all
    # We're testing nevertheless to shield against potential feature regressions

    # 16MiB, to get statistic headers definitely above 16MiB which pyarrow doesn't support right now (version 20.0.0)
    length = 16 * 1024 * 1024

    schema = pyarrow.schema([pyarrow.field("data", pyarrow.binary())])
    data = [{"data": b"0" * length} for _ in range(2)]

    b = pyarrow.RecordBatch.from_pylist(data, schema=schema)

    path = tmp_path / "test.parquet"
    with ParquetFileWriter(
        path,
        schema,
        statistics_enabled=statistics_level,
        statistics_truncate_length=statistics_truncate_length,
        column_index_truncate_length=statistics_truncate_length,
    ) as writer:
        writer.write_batch(b)

    reader = pyarrow.parquet.ParquetFile(path)
    assert reader.read_row_group(0) == pyarrow.table(b)


# `coerce_types` seems to not be able to coerce every RecordBatches given into the standard list array format,
# but will only accept RecordBatches conforming to the expected schema
# and then coerce during writing to disk.
#
# Raises this right now:
#   ArrowError(
#       Incompatible type.
#       Field 'http_headers' has type
#          List(Field { name: \"item\", [...] }),
#       array has type
#          List(Field { name: \"element\", [...] })
#   )
# TODO: Investigate this further
@pytest.mark.skip()
def test_list_naming_pyarrow_compatibility(tmp_path: Path) -> None:
    schema = pyarrow.schema(
        (("http_headers", pyarrow.list_(pyarrow.binary())),),
    )

    src = tmp_path / "src.parquet"
    dst = tmp_path / "dst.parquet"
    table = pyarrow.Table.from_pylist([{}, {}], schema=schema)
    pyarrow.parquet.write_table(table, src)
    with ParquetFileWriter(dst, schema, coerce_types=True) as writer:
        batches = ParquetFile(src).read_row_batches()
        for batch in batches:
            writer.write_batch(batch)


@pytest.mark.parametrize("writer_version", [WriterVersion.V1_0, WriterVersion.V2_0])
def test_writer_version(tmp_path: Path, writer_version: WriterVersion) -> None:
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    file_path = tmp_path / "test.parquet"
    with ParquetFileWriter(file_path, schema, writer_version=writer_version) as writer:
        writer.write_batch(pyarrow.RecordBatch.from_pydict({"A": [1]}, schema=schema))
    assert ParquetFile(file_path).metadata().version == {WriterVersion.V1_0: 1, WriterVersion.V2_0: 2}[writer_version]


@requires_strace
@pytest.mark.io_syscalls
# The writer adds no buffer of its own: arrow-rs wraps every sink in a `BufWriter` (`TrackedWrite`),
# and since arrow-rs 60 (apache/arrow-rs#10353) pages are spliced with `write_all` rather than
# `io::copy` and its 8 KiB chunks. Measured on 60, an extra buffer of 1 B to 1 MiB on top changed
# nothing (3 writes), so a large write count here is a regression in arrow-rs, not in us.
def test_write_file_io(tmp_path: Path) -> None:
    num_rows = 10
    length_string = 8 * 1024**2
    file_path = tmp_path / "test.parquet"

    # The written column is one distinct value repeated `num_rows` times, so the output should be
    # one value plus indices, not `num_rows` copies. Getting that requires sizing the dictionary to
    # hold every distinct value: parquet encodes one dictionary entry as a 4 byte length prefix plus
    # the value's bytes, and abandons the dictionary as soon as that estimate exceeds
    # `dictionary_page_size_limit`. There is exactly one distinct value here, hence
    # `length_string + 4` — plus 1 KiB of slack, because the estimate also counts the index buffer
    # as it grows: at exactly `length_string + 4` it crosses the limit partway through the batch and
    # the remaining values still fall back, which costs 40 MiB instead of 8 MiB. `length_string + 8`
    # is the measured minimum; the slack keeps this off the boundary.
    #
    # Without this, parquet 59 writes all 80 MiB: values larger than a page get one page each, and
    # both the dictionary and DELTA_BYTE_ARRAY only deduplicate within a page. That would inflate
    # every count below tenfold, which is a write regression and not something to encode as the
    # expectation.
    dictionary_page_size_limit = length_string + 4 + 1024

    # Create a helper script that performs the write operation
    helper_script = tmp_path / "write_helper.py"
    helper_script.write_text(
        textwrap.dedent(
            f"""
        import string
        import random
        import pyarrow
        from disco.parquet import ParquetFileWriter

        schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.string())])
        random_string = "".join(random.choice(string.printable) for _ in range({length_string}))
        record_batch = pyarrow.RecordBatch.from_pydict({{"A": [random_string] * {num_rows}}}, schema=schema)

        with ParquetFileWriter({repr(str(file_path))}, schema, dictionary_page_size_limit={dictionary_page_size_limit}) as writer:
            writer.write_batch(record_batch)
        """
        )
    )

    io_stats = trace_io_syscalls(helper_script, file_path)

    assert io_stats.events == {
        IOEvent.WRITE: 3,
        IOEvent.OPENAT: 1,
        IOEvent.CLOSE: 1,
        IOEvent.FCNTL: 1,
    }
    # Output is written strictly sequentially, so exactly the file gets written and nothing more.
    assert io_stats.total_bytes_transferred() == file_path.stat().st_size
    assert io_stats.total_bytes_requested() == file_path.stat().st_size


@requires_strace
@pytest.mark.io_syscalls
# Ten files' worth of the same counts as `test_write_file_io`; see the note there.
def test_write_dataset_io(tmp_path: Path) -> None:
    num_rows = 10
    length_string = 8 * 1024**2
    dataset_path = tmp_path / "dataset"

    # Create a helper script that performs the write operation
    helper_script = tmp_path / "write_helper.py"
    helper_script.write_text(
        textwrap.dedent(
            f"""
        import string
        import random
        import pyarrow
        from disco.parquet import ParquetDatasetWriter

        schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.string())])
        random_string = "".join(random.choice(string.printable) for _ in range({length_string}))
        record_batch = pyarrow.RecordBatch.from_pydict({{"A": [random_string] * {num_rows}}}, schema=schema)

        with ParquetDatasetWriter({repr(str(dataset_path))}, schema, target_rows_per_row_group=1, target_rows_per_file=1) as writer:
            writer.write_batch(record_batch)
        """
        )
    )

    # `-f`: each part file is encoded, and so written, on a thread of its own.
    io_stats = trace_io_syscalls(helper_script, dataset_path, additional_args=["-f"])

    assert io_stats.events == {
        IOEvent.CLOSE: 10,
        IOEvent.OPENAT: 10,
        IOEvent.WRITE: 30,
        IOEvent.FCNTL: 10,
    }
    dataset_bytes = sum(file.stat().st_size for file in dataset_path.glob("*.parquet"))
    assert io_stats.total_bytes_transferred() == dataset_bytes
    assert io_stats.total_bytes_requested() == dataset_bytes


def test_write_over_existing_file(tmp_path: Path) -> None:
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    file_path = tmp_path / "test.parquet"
    file_path.touch()
    with ParquetFileWriter(file_path, schema) as writer:
        writer.write_batch(pyarrow.RecordBatch.from_pydict({"A": [1]}, schema=schema))
    assert ParquetFile(file_path).metadata().num_rows == 1


@pytest.mark.parametrize("writer_type", [ParquetFileWriter, ParquetDatasetWriter])
def test_writer_lifecycle__is_closed_tracks_state(
    tmp_path: Path, writer_type: type[ParquetFileWriter] | type[ParquetDatasetWriter]
) -> None:
    """`is_closed` must distinguish "nothing written yet" from "closed".

    The dataset writer used to represent both as an absent writer, so a brand-new writer reported
    itself as already closed.
    """
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    target = tmp_path / ("out.parquet" if writer_type is ParquetFileWriter else "out")
    writer = writer_type(target, schema)

    assert not writer.is_closed()
    writer.write_batch(pyarrow.RecordBatch.from_pydict({"A": [1, 2, 3]}, schema=schema))
    assert not writer.is_closed()
    writer.close()
    assert writer.is_closed()


@pytest.mark.parametrize("writer_type", [ParquetFileWriter, ParquetDatasetWriter])
def test_writer_lifecycle__close_is_idempotent(
    tmp_path: Path, writer_type: type[ParquetFileWriter] | type[ParquetDatasetWriter]
) -> None:
    """`__exit__` calls `close` unconditionally, so a second `close` must not raise and mask the
    error that caused the block to exit early."""
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    target = tmp_path / ("out.parquet" if writer_type is ParquetFileWriter else "out")

    with writer_type(target, schema) as writer:
        writer.write_batch(pyarrow.RecordBatch.from_pydict({"A": [1]}, schema=schema))
        writer.close()
    writer.close()

    assert writer.is_closed()


@pytest.mark.parametrize("writer_type", [ParquetFileWriter, ParquetDatasetWriter])
def test_writer_lifecycle__write_after_close_is_rejected(
    tmp_path: Path, writer_type: type[ParquetFileWriter] | type[ParquetDatasetWriter]
) -> None:
    """The dataset writer used to silently reopen and truncate `part-1` on a write after close."""
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    target = tmp_path / ("out.parquet" if writer_type is ParquetFileWriter else "out")

    with writer_type(target, schema) as writer:
        writer.write_batch(pyarrow.RecordBatch.from_pydict({"A": [1, 2, 3]}, schema=schema))

    with pytest.raises(ValueError, match="I/O operation on closed writer"):
        writer.write_batch(pyarrow.RecordBatch.from_pydict({"A": [4]}, schema=schema))

    # The already-written data must be intact, not truncated by the rejected write.
    reader = ParquetFile(target) if writer_type is ParquetFileWriter else ParquetDataset(target)
    assert [row["A"] for batch in reader.read_row_batches() for row in batch.to_pylist()] == [1, 2, 3]


def test_dataset_writer__close_without_writes_creates_missing_directory(tmp_path: Path) -> None:
    """Closing a dataset writer that never received a batch still emits one empty output file.

    The directory was only created by `write_batch`, so this failed with a `FileNotFoundError`
    whenever the output directory did not already exist.
    """
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    output_dir = tmp_path / "does" / "not" / "exist"

    with ParquetDatasetWriter(output_dir, schema):
        pass

    dataset = ParquetDataset(output_dir)
    assert dataset.num_files == 1
    assert dataset.metadata().num_rows == 0


def test_documented_defaults(tmp_path: Path) -> None:
    """The defaults the writers' docstrings state, checked with pyarrow against what is written.

    The values have no Python-visible constants, so this is what keeps the documentation honest.
    """
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    default_rows_per_row_group = 5120
    default_rows_per_file = 256 * default_rows_per_row_group
    num_rows = default_rows_per_file + 1

    dataset_path = tmp_path / "dataset"
    with ParquetDatasetWriter(dataset_path, schema) as writer:
        writer.write_batch(pyarrow.RecordBatch.from_pydict({"A": list(range(num_rows))}, schema=schema))

    first_file, second_file = (dataset_path / file for file in ParquetDataset(dataset_path).files)
    assert sum(row_group_sizes(first_file)) == default_rows_per_file
    assert set(row_group_sizes(first_file)) == {default_rows_per_row_group}
    assert row_group_sizes(second_file) == [1]

    metadata = pyarrow.parquet.ParquetFile(first_file).metadata
    assert metadata.format_version == "2.6"
    assert metadata.row_group(0).column(0).compression == "SNAPPY"
    statistics = metadata.row_group(0).column(0).statistics
    assert statistics is not None and statistics.has_min_max

    long_value_path = tmp_path / "long-value.parquet"
    string_schema = pyarrow.schema([pyarrow.field("S", type=pyarrow.string())])
    with ParquetFileWriter(long_value_path, string_schema) as file_writer:
        file_writer.write_batch(pyarrow.RecordBatch.from_pydict({"S": ["a" * 2000]}, schema=string_schema))
    string_statistics = pyarrow.parquet.ParquetFile(long_value_path).metadata.row_group(0).column(0).statistics
    assert string_statistics is not None
    assert string_statistics.min == "a" * 1024


@pytest.mark.parametrize(
    "text_stream", [io.StringIO, lambda: io.TextIOWrapper(io.BytesIO())], ids=["StringIO", "TextIOWrapper"]
)
def test_file_writer_rejects_text_stream(text_stream: Any) -> None:
    """Parquet is binary: a text stream is refused up front instead of having bytes decoded into it."""
    schema = pyarrow.schema([pyarrow.field("A", pyarrow.int64())])
    stream = text_stream()
    with pytest.raises(TypeError, match="binary"):
        ParquetFileWriter(stream, schema)
    assert stream.tell() == 0


def test_file_writer_rejects_read_only_and_closed_files(tmp_path: Path) -> None:
    schema = pyarrow.schema([pyarrow.field("A", pyarrow.int64())])
    path = tmp_path / "file.parquet"
    path.write_bytes(b"")
    with path.open("rb") as read_only, pytest.raises(TypeError, match="writable"):
        ParquetFileWriter(read_only, schema)
    closed = path.open("wb")
    closed.close()
    with pytest.raises(ValueError, match="closed file"):
        ParquetFileWriter(closed, schema)


def test_file_writer_to_duck_typed_sink() -> None:
    """Any object with a binary `write()` is a sink, `flush()` being optional."""

    class Sink:
        def __init__(self) -> None:
            self.chunks: list[bytes] = []

        def write(self, data: bytes) -> int:
            self.chunks.append(bytes(data))
            return len(data)

    schema = pyarrow.schema([pyarrow.field("A", pyarrow.int64())])
    sink = Sink()
    with ParquetFileWriter(sink, schema) as writer:
        writer.write_batch(pyarrow.RecordBatch.from_pydict({"A": list(range(100))}, schema=schema))
    table = pyarrow.parquet.read_table(pyarrow.BufferReader(b"".join(sink.chunks)))
    assert table.column("A").to_pylist() == list(range(100))


def test_file_like_batches_writes_and_propagates_close_errors() -> None:
    class Sink(io.BytesIO):
        calls = 0

        def write(self, data: Any, /) -> int:
            self.calls += 1
            return super().write(data)

    table = pyarrow.table({"id": range(10_000)})
    sink = Sink()
    with ParquetFileWriter(sink, table.schema, target_rows_per_row_group=500) as writer:
        writer.write_table(table)
    assert sink.calls == 1
    assert pyarrow.parquet.read_table(pyarrow.BufferReader(sink.getvalue())).equals(table)

    broken = Sink()
    writer = ParquetFileWriter(broken, table.schema)
    writer.write_table(table)
    broken.close()
    with pytest.raises((OSError, ValueError), match="closed"):
        writer.close()


def test_dataset_writer_parts_encoded_in_parallel_keep_their_order(tmp_path: Path) -> None:
    """More parts than are encoded at once, fed in batches that straddle them: the files and the
    sidecar's row groups come out in order."""
    table = pyarrow.table({"idx": range(2300)})
    with ParquetDatasetWriter(
        tmp_path,
        table.schema,
        target_rows_per_row_group=40,
        target_rows_per_file=100,
        metadata_sidecar_file=True,
    ) as writer:
        for batch in table.to_batches(max_chunksize=70):
            writer.write_batch(batch)
    files = sorted(tmp_path.glob("*.parquet"), key=lambda file: int(file.stem.removeprefix("part-")))
    assert len(files) == 23
    assert all(row_group_sizes(file) == [40, 40, 20] for file in files)
    assert pyarrow.concat_tables(pyarrow.parquet.read_table(file) for file in files).equals(table)
    sidecar = ParquetDataset(tmp_path, metadata_sidecar_file=True).metadata()
    assert [row_group.file_name for row_group in sidecar.row_groups][::3] == [file.name for file in files]


@pytest.mark.parametrize("batch_size", [100, 10_000])
def test_only_repetitive_columns_get_a_dictionary(tmp_path: Path, batch_size: int) -> None:
    """Decided for each leaf, however the rows arrive. Arrow dictionaries stay ones: PyArrow cannot
    read them from the encodings that replace a dictionary."""
    unique = [f"value-{i * 7919 % 10_000}" for i in range(10_000)]
    few = [f"value-{i * 7919 % 100}" for i in range(10_000)]
    table = pyarrow.table(
        {
            "unique": unique,
            "few": few,
            "nested": [[{"unique": a, "few": b}] for a, b in zip(unique, few, strict=True)],
            "dictionary": pyarrow.array(unique).dictionary_encode(),
        }
    )
    file = tmp_path / "file.parquet"
    with ParquetFileWriter(file, table.schema, target_rows_per_row_group=4000) as writer:
        for batch in table.to_batches(max_chunksize=batch_size):
            writer.write_batch(batch)

    assert row_group_sizes(file) == [4000, 4000, 2000]
    assert pyarrow.parquet.read_table(file).to_pylist() == table.to_pylist()
    metadata = pyarrow.parquet.read_metadata(file)
    for row_group in map(metadata.row_group, range(metadata.num_row_groups)):
        columns = map(row_group.column, range(row_group.num_columns))
        assert {column.path_in_schema: column.has_dictionary_page for column in columns} == {
            "unique": False,
            "few": True,
            "nested.list.item.unique": False,
            "nested.list.item.few": True,
            "dictionary": True,
        }
