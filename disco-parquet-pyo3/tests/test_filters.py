"""`filters=` predicate pushdown, checked against `pyarrow.parquet.read_table(filters=...)`."""

import datetime
import itertools
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pyarrow
import pyarrow.compute
import pyarrow.parquet
import pytest

from disco.parquet import ParquetDataset, ParquetFile, RowSelection
from tests.conftest import S3DatasetFixture, s3_options, s3_url

NUM_ROWS = 200
ROWS_PER_GROUP = 20
UTC = datetime.UTC


def _value_or_null(i: int, value: Any) -> Any:
    return None if i % 7 == 3 else value


def make_table() -> pyarrow.Table:
    """A table sorted by `i` (so the statistics allow pruning), with nulls in every value column."""
    ids = list(range(NUM_ROWS))
    return pyarrow.table(
        {
            "id": pyarrow.array(ids, pyarrow.int64()),
            "i": pyarrow.array([_value_or_null(i, i) for i in ids], pyarrow.int64()),
            "u": pyarrow.array([_value_or_null(i, i % 256) for i in ids], pyarrow.uint8()),
            "f": pyarrow.array(
                [_value_or_null(i, float("nan") if i % 11 == 5 else i / 2) for i in ids], pyarrow.float64()
            ),
            "s": pyarrow.array([_value_or_null(i, f"s{i:03d}") for i in ids], pyarrow.string()),
            "y": pyarrow.array([_value_or_null(i, f"y{i % 10}".encode()) for i in ids], pyarrow.binary()),
            "b": pyarrow.array([_value_or_null(i, i % 3 == 0) for i in ids], pyarrow.bool_()),
            "d": pyarrow.array(
                [_value_or_null(i, datetime.date(2020, 1, 1) + datetime.timedelta(days=i)) for i in ids],
                pyarrow.date32(),
            ),
            "ts": pyarrow.array(
                [_value_or_null(i, datetime.datetime(2020, 1, 1) + datetime.timedelta(hours=i)) for i in ids],
                pyarrow.timestamp("us"),
            ),
            "tsz": pyarrow.array(
                [
                    _value_or_null(i, datetime.datetime(2020, 1, 1, tzinfo=UTC) + datetime.timedelta(hours=i))
                    for i in ids
                ],
                pyarrow.timestamp("ns", tz="UTC"),
            ),
            "cat": pyarrow.array([_value_or_null(i, f"c{i % 4}") for i in ids]).dictionary_encode(),
        }
    )


@pytest.fixture
def filter_file(tmp_path: Path) -> Path:
    path = tmp_path / "filters.parquet"
    pyarrow.parquet.write_table(make_table(), path, row_group_size=ROWS_PER_GROUP)
    return path


def ids_of(batches: Iterable[pyarrow.RecordBatch]) -> list[int]:
    return [row_id for batch in batches for row_id in batch.column("id").to_pylist()]


def expected_ids(path: Path, filters: Any) -> list[int]:
    return pyarrow.parquet.read_table(path, filters=filters).column("id").to_pylist()


D = datetime.date
DT = datetime.datetime

FILTERS = [
    # Every operator, on int with nulls.
    [("i", "==", 42)],
    [("i", "=", 42)],
    [("i", "!=", 42)],
    [("i", "<", 42)],
    [("i", "<=", 42)],
    [("i", ">", 150)],
    [("i", ">=", 150)],
    [("i", "in", [1, 2, 3, 100, 1000])],
    [("i", "not in", [1, 2, 3, 100])],
    [("i", "in", [])],
    [("i", "not in", [])],
    [("i", "in", {5, 6})],
    [("i", "in", (5, 6))],
    # Null literals and value sets with null.
    [("i", "==", None)],
    [("i", "!=", None)],
    [("i", "in", [5, None])],
    [("i", "not in", [5, None])],
    # Mixed numeric types and out-of-range literals.
    [("i", "<", 42.5)],
    [("i", "==", 42.5)],
    [("u", "<", -1)],
    [("u", ">", -1)],
    [("u", "<", 300)],
    [("u", "==", 7)],
    # Floats, with NaN.
    [("f", ">", 50.0)],
    [("f", "<=", 10)],
    [("f", "!=", 1.0)],
    [("f", "==", float("nan"))],
    [("f", "in", [float("nan"), 2.0])],
    [("f", "not in", [2.0])],
    # Strings and binary.
    [("s", "==", "s042")],
    [("s", ">=", "s150")],
    [("s", "<", "s010")],
    [("s", "in", ["s001", "s199", "nope"])],
    [("s", "not in", ["s001"])],
    [("s", "==", b"s042")],
    [("y", "==", b"y3")],
    [("y", "==", "y3")],
    [("cat", "==", "c1")],
    [("cat", "in", ["c0", "c3"])],
    # Booleans.
    [("b", "==", True)],
    [("b", "!=", True)],
    [("b", "==", False)],
    # Temporal.
    [("d", ">", D(2020, 6, 1))],
    [("d", "==", D(2020, 1, 11))],
    [("d", "<", DT(2020, 1, 5, 12))],
    [("ts", ">=", DT(2020, 1, 5))],
    [("ts", "<", D(2020, 1, 3))],
    [("ts", "in", [DT(2020, 1, 1, 5), DT(2020, 1, 2, 2)])],
    [("tsz", ">", DT(2020, 1, 5, tzinfo=UTC))],
    [("tsz", "==", DT(2020, 1, 1, 8, tzinfo=UTC))],
    # Conjunctions and disjunctions.
    [("i", ">", 10), ("i", "<", 30), ("s", "!=", "s020")],
    [[("i", "<", 10)], [("i", ">", 190)]],
    [[("i", "<", 10), ("b", "==", True)], [("s", "==", "s100")], [("f", "!=", 0.5)]],
    [[("i", "==", 5)]],
    (("i", ">", 100),),
]


@pytest.mark.parametrize("filters", FILTERS, ids=[repr(f) for f in FILTERS])
def test_matches_pyarrow(filter_file: Path, filters: Any) -> None:
    expected = expected_ids(filter_file, filters)
    assert ids_of(ParquetFile(filter_file).read_row_batches(filters=filters)) == expected
    assert ids_of(ParquetFile(filter_file).read_row_batches(filters=filters, batch_size=7)) == expected


def test_aware_datetime_in_other_timezone(filter_file: Path) -> None:
    """pyarrow rejects a literal in a different timezone than the column; it is the same instant, so this accepts it."""
    plus_two = datetime.timezone(datetime.timedelta(hours=2))
    actual = ids_of(
        ParquetFile(filter_file).read_row_batches(filters=[("tsz", "==", DT(2020, 1, 1, 10, tzinfo=plus_two))])
    )
    assert actual == expected_ids(filter_file, [("tsz", "==", DT(2020, 1, 1, 8, tzinfo=UTC))]) == [8]


def test_filter_on_every_type_matches_some_rows(filter_file: Path) -> None:
    """Sanity check that the matrix above is not vacuous."""
    assert len(expected_ids(filter_file, [("tsz", ">", DT(2020, 1, 5, tzinfo=UTC))])) > 0
    assert len(expected_ids(filter_file, [("cat", "==", "c1")])) > 0


def test_filter_column_not_projected(filter_file: Path) -> None:
    filters: Any = [("i", "<", 10)]
    batches = list(ParquetFile(filter_file).read_row_batches(column_names=["s"], filters=filters))
    assert all(batch.schema.names == ["s"] for batch in batches)
    rows = [s for batch in batches for s in batch.column("s").to_pylist()]
    expected = pyarrow.parquet.read_table(filter_file, columns=["s"], filters=filters)
    assert rows == expected.column("s").to_pylist()


def test_filter_compares_with_file_type_before_coercion(filter_file: Path) -> None:
    table = make_table()
    schema = table.schema.set(table.schema.get_field_index("i"), pyarrow.field("i", pyarrow.float64()))
    batches = list(ParquetFile(filter_file).read_row_batches(schema=schema, filters=[("i", "<", 5)]))
    assert all(batch.schema.field("i").type == pyarrow.float64() for batch in batches)
    assert ids_of(batches) == expected_ids(filter_file, [("i", "<", 5)])


def test_row_group_pruning_skips_row_groups(filter_file: Path) -> None:
    """Corrupt the data of row group 2: a filter that prunes it must still read, one that doesn't must fail."""
    metadata = pyarrow.parquet.ParquetFile(filter_file).metadata
    row_group = metadata.row_group(2)
    data = bytearray(filter_file.read_bytes())
    for column in range(row_group.num_columns):
        chunk = row_group.column(column)
        start = chunk.dictionary_page_offset or chunk.data_page_offset
        data[start : start + chunk.total_compressed_size] = b"\xff" * chunk.total_compressed_size
    filter_file.write_bytes(bytes(data))

    file = ParquetFile(filter_file)
    # Row group 2 holds ids 40..59.
    assert ids_of(file.read_row_batches(filters=[("i", "<", 30)])) == [i for i in range(30) if i % 7 != 3]
    assert ids_of(file.read_row_batches(filters=[("s", ">=", "s100")])) == [
        i for i in range(100, NUM_ROWS) if i % 7 != 3
    ]
    assert ids_of(file.read_row_batches(filters=[[("i", "<", 5)], [("i", ">", 195)]])) == [0, 1, 2, 4, 196, 197, 198]
    assert ids_of(file.read_row_batches(filters=[("d", ">=", D(2020, 5, 1))])) == [
        i for i in range(121, NUM_ROWS) if i % 7 != 3
    ]
    with pytest.raises(Exception):  # noqa: B017, PT011 - any decode error proves the row group was read
        ids_of(file.read_row_batches(filters=[("i", "==", 45)]))


def test_row_group_ids_combined_with_filters(filter_file: Path) -> None:
    file = ParquetFile(filter_file)
    batches = file.read_row_batches(row_group_ids=[7, 1, 5], filters=[("i", ">=", 100)])
    # Row groups are read in the given order; 1 is pruned, 7 and 5 are filtered.
    assert ids_of(batches) == [i for i in [*range(140, 160), *range(100, 120)] if i % 7 != 3]


def test_row_selection_then_filter(filter_file: Path) -> None:
    file = ParquetFile(filter_file)
    selection = RowSelection.from_indices([5, 10, 105, 150, 199])
    # Rows 5 and 10 sit in pruned row groups; the selection must still address the same positions.
    assert ids_of(file.read_row_batches(row_selection=selection, filters=[("id", ">=", 100)])) == [105, 150, 199]
    assert ids_of(file.read_row_batches(row_selection=RowSelection.range(0, 50), filters=[("i", ">=", 30)])) == [
        i for i in range(30, 50) if i % 7 != 3
    ]


def test_row_selection_with_row_group_ids_and_filter(filter_file: Path) -> None:
    file = ParquetFile(filter_file)
    # Positions are relative to the concatenation of row groups 2 and 6 (ids 40..59, then 120..139).
    selection = RowSelection.from_indices([0, 1, 25, 39])
    batches = file.read_row_batches(row_group_ids=[2, 6], row_selection=selection, filters=[("id", ">", 100)])
    assert ids_of(batches) == [125, 139]


def test_read_row_group_with_filters(filter_file: Path) -> None:
    file = ParquetFile(filter_file)
    table = file.read_row_group(3, filters=[("i", "<", 65)])
    assert table.column("id").to_pylist() == [60, 61, 62, 63, 64]
    assert table.schema.names == make_table().schema.names

    empty = file.read_row_group(3, column_names=["s", "id"], filters=[("i", ">", 1000)])
    assert empty.num_rows == 0
    assert empty.schema.names == ["id", "s"]

    selected = file.read_row_group(3, row_selection=RowSelection.range(0, 3), filters=[("i", "!=", 61)])
    assert selected.column("id").to_pylist() == [60, 62]


@pytest.mark.parametrize(
    ("filters", "error", "match"),
    [
        ([("nope", "==", 1)], KeyError, "nope"),
        ([("i", "==", "1")], ValueError, "cannot compare"),
        ([("b", "==", 1)], ValueError, "cannot compare"),
        ([("tsz", ">", DT(2020, 1, 1))], ValueError, "cannot compare"),
        ([("ts", ">", DT(2020, 1, 1, tzinfo=UTC))], ValueError, "cannot compare"),
        ([("i", "~", 1)], ValueError, "not a valid operator"),
        ([], ValueError, "Malformed filters"),
        ([[]], ValueError, "Malformed filters"),
        ([[("i", "==", 1)], []], ValueError, "Malformed filters"),
        ([("i", "==")], ValueError, "Malformed filters"),
        ([("i", "in", 3)], TypeError, "iterable"),
        ([("i", "in", "12")], TypeError, "collection"),
        ([("i", "==", object())], TypeError, "Unsupported filter value"),
        ([("i", "==", 2**70)], OverflowError, "64 bits"),
        ("i == 1", TypeError, "filters must be"),
    ],
)
def test_invalid_filters(filter_file: Path, filters: Any, error: type[Exception], match: str) -> None:
    with pytest.raises(error, match=match):
        list(ParquetFile(filter_file).read_row_batches(filters=filters))


def test_expression_filters_raise_type_error(filter_file: Path) -> None:
    expression = pyarrow.compute.field("i") > 5
    with pytest.raises(TypeError, match="Expression"):
        ParquetFile(filter_file).read_row_batches(filters=expression)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="Expression"):
        ParquetDataset(filter_file.parent).read_row_batches(filters=expression)  # type: ignore[arg-type]


@pytest.fixture
def filter_dataset(tmp_path: Path) -> Path:
    table = make_table()
    root = tmp_path / "dataset"
    root.mkdir()
    for part in range(4):
        chunk = table.slice(part * 50, 50)
        pyarrow.parquet.write_table(chunk, root / f"part-{part}.parquet", row_group_size=ROWS_PER_GROUP)
    return root


@pytest.mark.parametrize(
    "filters",
    [
        [("i", ">=", 120)],
        [("s", "in", ["s001", "s120", "s199"])],
        [[("i", "<", 10)], [("b", "==", True), ("d", ">", D(2020, 6, 1))]],
        [("i", "not in", [1, 2])],
    ],
)
def test_dataset_matches_pyarrow(filter_dataset: Path, filters: Any) -> None:
    expected = sorted(expected_ids(filter_dataset, filters))
    batches = ParquetDataset(filter_dataset).read_row_batches(filters=filters, column_names=["id"])
    assert ids_of(batches) == expected


def test_dataset_filter_with_row_selection(filter_dataset: Path) -> None:
    # The selection applies per file (the first 10 rows of each), the filter after it.
    batches = ParquetDataset(filter_dataset).read_row_batches(
        row_selection=RowSelection.range(0, 10), filters=[("i", "<", 105)]
    )
    assert ids_of(batches) == [i for start in (0, 50, 100) for i in range(start, min(start + 10, 105)) if i % 7 != 3]


def test_s3_file_with_filters(s3_dataset: S3DatasetFixture) -> None:
    key = f"{s3_dataset.prefix}part-01-of-02.parquet"
    file = ParquetFile(s3_url(s3_dataset, key), storage_options=s3_options(s3_dataset))
    batches = list(file.read_row_batches(column_names=["value"], filters=[("idx", ">=", 45)]))
    assert all(batch.schema.names == ["value"] for batch in batches)
    assert [v for b in batches for v in b.column("value").to_pylist()] == [f"val-{i}" for i in range(45, 50)]
    table = file.read_row_group(0, filters=[("value", "in", ["val-3", "val-7", "val-99"])])
    assert table.column("idx").to_pylist() == [3, 7]


def test_s3_dataset_with_filters(s3_dataset: S3DatasetFixture) -> None:
    dataset = ParquetDataset(s3_url(s3_dataset, s3_dataset.prefix), storage_options=s3_options(s3_dataset))
    batches = dataset.read_row_batches(filters=[[("idx", "<", 3)], [("idx", ">", 96)]])
    rows = list(itertools.chain.from_iterable(batch.to_pylist() for batch in batches))
    assert rows == [row for row in s3_dataset.data if row["idx"] < 3 or row["idx"] > 96]


def test_s3_unknown_filter_column_raises(s3_dataset: S3DatasetFixture) -> None:
    dataset = ParquetDataset(s3_url(s3_dataset, s3_dataset.prefix), storage_options=s3_options(s3_dataset))
    with pytest.raises(KeyError, match="nope"):
        list(dataset.read_row_batches(filters=[("nope", "==", 1)]))


def test_read_row_group_empty_selection_without_filter(tmp_path: Path) -> None:
    """Selecting no row returns an empty table with the schema, as with a filter that matches
    nothing, and as `read` does."""
    path = tmp_path / "file.parquet"
    pyarrow.parquet.write_table(pyarrow.table({"i": [1, 2, 3], "s": ["a", "b", "c"]}), path)
    file = ParquetFile(path)
    table = file.read_row_group(0, row_selection=RowSelection.from_indices([]))
    assert table.num_rows == 0
    assert table.schema == file.read().schema
    assert table.schema == file.read_row_group(0, filters=[("i", ">", 99)]).schema
