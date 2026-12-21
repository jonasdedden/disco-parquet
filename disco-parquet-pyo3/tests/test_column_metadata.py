"""Per-column-chunk metadata and footer statistics, checked property by property against pyarrow."""

import datetime
import decimal
from pathlib import Path
from typing import Any

import pyarrow
import pyarrow.parquet
import pytest

from disco.parquet import (
    ColumnChunkMetadata,
    Compression,
    EnabledStatistics,
    ParquetDataset,
    ParquetFile,
    ParquetFileWriter,
    RowGroupMetadata,
    Statistics,
)

COLUMN_CHUNK_PROPERTIES = [
    "path_in_schema",
    "physical_type",
    "compression",
    "num_values",
    "total_compressed_size",
    "total_uncompressed_size",
    "data_page_offset",
    "dictionary_page_offset",
    "has_dictionary_page",
    "has_column_index",
    "has_offset_index",
    "bloom_filter_offset",
    "bloom_filter_length",
]


def typed_table() -> pyarrow.Table:
    """One column per type whose statistics decode differently, each with a null."""
    utc = datetime.UTC
    return pyarrow.table(
        {
            "int64": pyarrow.array([1, -2, None], pyarrow.int64()),
            "int8": pyarrow.array([1, -2, None], pyarrow.int8()),
            "int16": pyarrow.array([300, -2, None], pyarrow.int16()),
            "uint8": pyarrow.array([1, 255, None], pyarrow.uint8()),
            "uint32": pyarrow.array([1, 2**32 - 1, None], pyarrow.uint32()),
            "uint64": pyarrow.array([1, 2**64 - 1, None], pyarrow.uint64()),
            "float32": pyarrow.array([1.5, -2.0, None], pyarrow.float32()),
            "float64": pyarrow.array([1.5, -2.25, None], pyarrow.float64()),
            "bool": pyarrow.array([True, False, None]),
            "string": pyarrow.array(["apple", "zebra", None]),
            "large_string": pyarrow.array(["apple", "zebra", None], pyarrow.large_string()),
            "binary": pyarrow.array([b"\x00\x01", b"\xff", None]),
            "fixed_binary": pyarrow.array([b"ab", b"cd", None], pyarrow.binary(2)),
            "date32": pyarrow.array([datetime.date(2020, 1, 1), datetime.date(1960, 1, 2), None]),
            "timestamp_ms": pyarrow.array(
                [datetime.datetime(2020, 1, 1, 12), datetime.datetime(1999, 1, 1), None], pyarrow.timestamp("ms")
            ),
            "timestamp_us_tz": pyarrow.array(
                [datetime.datetime(2020, 1, 1, tzinfo=utc), datetime.datetime(1999, 1, 1, tzinfo=utc), None],
                pyarrow.timestamp("us", tz="Europe/Berlin"),
            ),
            # Multiples of 1000, because neither pyarrow nor we can return a sub-microsecond
            # `datetime` without pandas.
            "timestamp_ns": pyarrow.array([1_000, 2_000_000, None], pyarrow.timestamp("ns")),
            "timestamp_ns_tz": pyarrow.array([1_000, 2_000_000, None], pyarrow.timestamp("ns", tz="UTC")),
            "timestamp_s": pyarrow.array([1, 2, None], pyarrow.timestamp("s")),
            "time32": pyarrow.array([1, 2, None], pyarrow.time32("ms")),
            "time64": pyarrow.array([1, 2, None], pyarrow.time64("us")),
            "decimal_small": pyarrow.array(
                [decimal.Decimal("1.23"), decimal.Decimal("-4.56"), None], pyarrow.decimal128(5, 2)
            ),
            "decimal_medium": pyarrow.array(
                [decimal.Decimal("1.23"), decimal.Decimal("-4.56"), None], pyarrow.decimal128(15, 2)
            ),
            "decimal_large": pyarrow.array(
                [decimal.Decimal("1.23"), decimal.Decimal("-4.56"), None], pyarrow.decimal128(38, 2)
            ),
            "decimal_256": pyarrow.array(
                [decimal.Decimal("1.23"), decimal.Decimal("-4.56"), None], pyarrow.decimal256(50, 2)
            ),
            "list": pyarrow.array([[1, 2], [3], None], pyarrow.list_(pyarrow.int32())),
            "struct": pyarrow.array(
                [{"x": 1, "y": "a"}, {"x": 2, "y": "b"}, None],
                pyarrow.struct([("x", pyarrow.int32()), ("y", pyarrow.string())]),
            ),
            "all_null": pyarrow.array([None, None, None], pyarrow.int32()),
            "dictionary": pyarrow.array(["a", "b", "a"]).dictionary_encode(),
            "float16": pyarrow.array([1.5, 2.5, None], pyarrow.float16()),
            "duration": pyarrow.array([1, 2, None], pyarrow.duration("ms")),
        }
    )


def python_value(get: Any) -> Any:
    """The value of a property, or the type of the error it raises, so failures compare too."""
    try:
        return get()
    except Exception as err:  # noqa: BLE001
        return type(err)


def is_total_order_float(statistics: Statistics) -> bool:
    """Whether arrow-rs writes this column's min/max under the `IEEE_754_TOTAL_ORDER` column order.

    Arrow C++ (pyarrow 26) does not know that column order yet, so it falls back to the deprecated
    min/max fields, which arrow-rs leaves empty, and reports no min/max. We report what is stored.
    """
    return statistics.physical_type in ("FLOAT", "DOUBLE") or statistics.logical_type == "FLOAT16"


def assert_statistics_match(ours: Statistics | None, theirs: Any) -> None:
    assert (ours is None) == (theirs is None)
    if ours is None:
        return
    if ours.has_min_max and not theirs.has_min_max and is_total_order_float(ours):
        assert ours.null_count == theirs.null_count
        return
    assert ours.has_min_max == theirs.has_min_max
    assert ours.null_count == theirs.null_count
    assert ours.distinct_count == theirs.distinct_count
    assert ours.physical_type == theirs.physical_type
    logical_type = theirs.logical_type.type
    assert ours.logical_type == (None if logical_type == "NONE" else logical_type)
    for bound in ("min", "max"):
        our_value = python_value(lambda: getattr(ours, bound))  # noqa: B023
        their_value = python_value(lambda: getattr(theirs, bound))  # noqa: B023
        assert type(our_value) is type(their_value), bound
        assert repr(our_value) == repr(their_value), bound
    assert isinstance(ours.min_raw, bytes if ours.has_min_max else type(None))
    assert isinstance(ours.max_raw, bytes if ours.has_min_max else type(None))


def assert_column_matches(ours: ColumnChunkMetadata, theirs: Any) -> None:
    for name in COLUMN_CHUNK_PROPERTIES:
        assert getattr(ours, name) == getattr(theirs, name), (ours.path_in_schema, name)
    # The footer keeps encodings as a set, so only pyarrow knows the order they were written in.
    assert sorted(ours.encodings) == sorted(theirs.encodings)
    assert isinstance(ours.encodings, tuple)
    assert (ours.file_path or "") == theirs.file_path
    assert_statistics_match(ours.statistics, theirs.statistics)


def assert_row_group_matches(ours: RowGroupMetadata, theirs: Any) -> None:
    assert ours.num_columns == theirs.num_columns
    assert len(ours.columns) == theirs.num_columns
    assert ours.total_compressed_size == sum(theirs.column(i).total_compressed_size for i in range(theirs.num_columns))
    for i, column in enumerate(ours.columns):
        assert_column_matches(column, theirs.column(i))
        assert ours.column(i).path_in_schema == column.path_in_schema


def assert_file_matches_pyarrow(path: Path) -> None:
    ours = ParquetFile(path).metadata()
    theirs = pyarrow.parquet.ParquetFile(path).metadata
    assert ours.num_row_groups == theirs.num_row_groups
    for i, row_group in enumerate(ours.row_groups):
        assert_row_group_matches(row_group, theirs.row_group(i))


def write_with_disco(path: Path, table: pyarrow.Table, **kwargs: Any) -> None:
    with ParquetFileWriter(path, table.schema, **kwargs) as writer:
        for batch in table.to_batches():
            writer.write_batch(batch)


@pytest.mark.parametrize(
    "write_kwargs",
    [
        pytest.param({}, id="default"),
        pytest.param({"use_dictionary": False, "compression": "zstd"}, id="plain-zstd"),
        pytest.param({"write_page_index": True, "compression": "none"}, id="page-index"),
        pytest.param({"write_statistics": False}, id="no-statistics"),
        pytest.param({"write_statistics": ["int64", "string"]}, id="some-statistics"),
        pytest.param({"data_page_version": "2.0", "compression": "gzip"}, id="data-page-v2"),
    ],
)
def test_pyarrow_written_file_matches_pyarrow(tmp_path: Path, write_kwargs: dict[str, Any]) -> None:
    path = tmp_path / "file.parquet"
    pyarrow.parquet.write_table(typed_table(), path, **write_kwargs)
    assert_file_matches_pyarrow(path)


@pytest.mark.parametrize(
    "writer_kwargs",
    [
        pytest.param({}, id="default"),
        pytest.param({"statistics_enabled": EnabledStatistics.CHUNK}, id="chunk-statistics"),
        pytest.param({"statistics_enabled": EnabledStatistics.NONE}, id="no-statistics"),
        pytest.param({"compression": None}, id="uncompressed"),
        pytest.param({"compression": "lz4"}, id="lz4"),
        pytest.param({"compression": Compression("zstd", 3)}, id="zstd"),
        pytest.param({"compression": Compression("gzip", 6)}, id="gzip"),
        pytest.param({"compression": Compression("brotli", 1)}, id="brotli"),
        pytest.param({"coerce_types": True}, id="coerce-types"),
        pytest.param({"target_rows_per_row_group": 2}, id="several-row-groups"),
    ],
)
def test_disco_written_file_matches_pyarrow(tmp_path: Path, writer_kwargs: dict[str, Any]) -> None:
    path = tmp_path / "file.parquet"
    write_with_disco(path, typed_table(), **writer_kwargs)
    assert_file_matches_pyarrow(path)


def test_json_statistics_are_bytes(tmp_path: Path) -> None:
    path = tmp_path / "json.parquet"
    values = ['{"a":1}', '{"z":2}']
    table = pyarrow.table({"json": pyarrow.array(values, pyarrow.json_()), "text": values})
    pyarrow.parquet.write_table(table, path)
    assert_file_matches_pyarrow(path)
    stats = ParquetFile(path).metadata().row_groups[0].column(0).statistics
    assert stats is not None
    assert (stats.min, stats.max) == (b'{"a":1}', b'{"z":2}')


def test_column_survives_footer_cache_reset(tmp_path: Path) -> None:
    path = tmp_path / "data.parquet"
    pyarrow.parquet.write_table(pyarrow.table({"a": [1, 2]}), path, row_group_size=1)
    file = ParquetFile(path)
    column = file.metadata().row_groups[1].column(0)
    file.clear_metadata_cache()
    pyarrow.parquet.write_table(pyarrow.table({"a": [3]}), path)
    assert file.metadata().num_row_groups == 1
    stats = column.statistics
    assert stats is not None
    assert stats.min == 2


def test_decoded_values(tmp_path: Path) -> None:
    """The decoded values themselves, not only that they agree with pyarrow."""
    path = tmp_path / "file.parquet"
    pyarrow.parquet.write_table(typed_table(), path)
    row_group = ParquetFile(path).metadata().row_groups[0]
    statistics = {column.path_in_schema: column.statistics for column in row_group.columns}

    def min_max(name: str) -> tuple[object, object]:
        stats = statistics[name]
        assert stats is not None
        return stats.min, stats.max

    utc = datetime.UTC
    assert min_max("int64") == (-2, 1)
    assert min_max("uint64") == (1, 2**64 - 1)
    assert min_max("float64") == (-2.25, 1.5)
    assert min_max("bool") == (False, True)
    assert min_max("string") == ("apple", "zebra")
    assert min_max("binary") == (b"\x00\x01", b"\xff")
    assert min_max("date32") == (datetime.date(1960, 1, 2), datetime.date(2020, 1, 1))
    assert min_max("timestamp_ms") == (datetime.datetime(1999, 1, 1), datetime.datetime(2020, 1, 1, 12))
    assert min_max("timestamp_us_tz") == (
        datetime.datetime(1999, 1, 1, tzinfo=utc),
        datetime.datetime(2020, 1, 1, tzinfo=utc),
    )
    assert min_max("decimal_small") == (decimal.Decimal("-4.56"), decimal.Decimal("1.23"))
    assert min_max("decimal_256") == (decimal.Decimal("-4.56"), decimal.Decimal("1.23"))
    assert min_max("list.list.element") == (1, 3)
    assert min_max("struct.x") == (1, 2)
    assert min_max("struct.y") == ("a", "b")
    assert min_max("dictionary") == ("a", "b")

    int64 = statistics["int64"]
    assert int64 is not None
    assert int64.min_raw == (-2).to_bytes(8, "little", signed=True)
    assert int64.max_raw == (1).to_bytes(8, "little", signed=True)
    assert int64.null_count == 1
    assert int64.distinct_count is None
    assert int64.physical_type == "INT64"
    assert int64.logical_type is None
    assert repr(int64) == (
        "Statistics(has_min_max=True, min=-2, max=1, null_count=1, distinct_count=None, physical_type=INT64, logical_type=None)"
    )

    all_null = statistics["all_null"]
    assert all_null is not None
    assert not all_null.has_min_max
    assert all_null.min is None
    assert all_null.min_raw is None
    assert all_null.null_count == 3


def test_disco_written_float_statistics(tmp_path: Path) -> None:
    """Float min/max that pyarrow 26 cannot read (see `is_total_order_float`) still decode here."""
    path = tmp_path / "file.parquet"
    write_with_disco(path, typed_table())
    columns = {column.path_in_schema: column for column in ParquetFile(path).metadata().row_groups[0].columns}
    for name, expected in [("float32", (-2.0, 1.5)), ("float64", (-2.25, 1.5))]:
        statistics = columns[name].statistics
        assert statistics is not None
        assert (statistics.min, statistics.max) == expected


def test_truncated_string_statistics(tmp_path: Path) -> None:
    """A truncated min/max is reported as stored, as pyarrow reports it."""
    path = tmp_path / "file.parquet"
    table = pyarrow.table({"s": ["aaaaaaaaaa", "zzzzzzzzza"], "b": [b"aaaaaaaaaa", b"zzzzzzzzza"]})
    write_with_disco(path, table, statistics_truncate_length=4)
    assert_file_matches_pyarrow(path)
    column = ParquetFile(path).metadata().row_groups[0].column(0)
    assert column.statistics is not None
    assert column.statistics.min == "aaaa"
    assert column.statistics.max == "zzz{"


def test_compression_names_for_lz4(tmp_path: Path) -> None:
    path = tmp_path / "file.parquet"
    table = pyarrow.table({"a": [1, 2, 3], "b": [4, 5, 6]})
    write_with_disco(path, table, column_compression={"a": "lz4", "b": "lz4_legacy"})
    columns = ParquetFile(path).metadata().row_groups[0].columns
    # pyarrow calls the deprecated Hadoop-framed codec "UNKNOWN"; we give it a name.
    assert [column.compression for column in columns] == ["LZ4", "LZ4_LEGACY"]
    pyarrow_columns = pyarrow.parquet.ParquetFile(path).metadata.row_group(0)
    assert pyarrow_columns.column(0).compression == "LZ4"


def test_column_index_out_of_range(tmp_path: Path) -> None:
    path = tmp_path / "file.parquet"
    pyarrow.parquet.write_table(pyarrow.table({"a": [1], "b": [2]}), path)
    row_group = ParquetFile(path).metadata().row_groups[0]
    assert row_group.num_columns == 2
    assert row_group.column(1).path_in_schema == "b"
    with pytest.raises(IndexError):
        row_group.column(2)
    with pytest.raises(IndexError):
        row_group.column(-1)


def test_column_chunk_repr(tmp_path: Path) -> None:
    path = tmp_path / "file.parquet"
    pyarrow.parquet.write_table(pyarrow.table({"a": [1, 2]}), path, use_dictionary=False, compression="none")
    column = ParquetFile(path).metadata().row_groups[0].column(0)
    assert repr(column).startswith(
        "ColumnChunkMetadata(path_in_schema=a, physical_type=INT64, compression=UNCOMPRESSED, encodings=("
    )
    assert repr(column).endswith("has_statistics=True)")


def write_dataset(directory: Path, num_files: int) -> list[pyarrow.parquet.FileMetaData]:
    """Write one file per part with pyarrow, returning their footers with `file_path` set."""
    directory.mkdir()
    table = typed_table()
    collected = []
    for i in range(num_files):
        name = f"part-{i}.parquet"
        collector: list[pyarrow.parquet.FileMetaData] = []
        pyarrow.parquet.write_table(table, directory / name, metadata_collector=collector)
        collector[0].set_file_path(name)
        collected.extend(collector)
    return collected


def test_dataset_footer_scan_matches_pyarrow(tmp_path: Path) -> None:
    directory = tmp_path / "dataset"
    write_dataset(directory, num_files=3)
    metadata = ParquetDataset(source=directory).metadata()
    assert metadata.num_row_groups == 3
    for row_group in metadata.row_groups:
        theirs = pyarrow.parquet.ParquetFile(directory / row_group.file_name).metadata.row_group(0)
        assert_row_group_matches(row_group, theirs)
        assert all(column.file_path is None for column in row_group.columns)


def test_dataset_sidecar_matches_pyarrow(tmp_path: Path) -> None:
    directory = tmp_path / "dataset"
    collected = write_dataset(directory, num_files=3)
    sidecar = directory / "_metadata"
    pyarrow.parquet.write_metadata(typed_table().schema, sidecar, metadata_collector=collected)

    metadata = ParquetDataset(source=directory, metadata_sidecar_file=True).metadata()
    theirs = pyarrow.parquet.read_metadata(sidecar)
    assert metadata.num_row_groups == theirs.num_row_groups == 3
    for i, row_group in enumerate(metadata.row_groups):
        assert_row_group_matches(row_group, theirs.row_group(i))
        assert {column.file_path for column in row_group.columns} == {row_group.file_name}
