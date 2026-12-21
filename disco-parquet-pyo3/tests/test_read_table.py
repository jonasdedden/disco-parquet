"""`ParquetFile.read`, `ParquetFile.read_row_groups` and `ParquetDataset.read`: whole tables at once."""

import re
from pathlib import Path

import pyarrow
import pyarrow.parquet
import pytest

from disco.parquet import ParquetDataset, ParquetFile, RowSelection, RowSelectionPolicy
from tests.conftest import (
    ParquetColumnRequestParams,
    ParquetDataRequest,
    ParquetDataRequestParams,
    S3DatasetFixture,
    s3_options,
    s3_url,
)

COLUMNS = {
    "A": ParquetColumnRequestParams(pyarrow_type=pyarrow.string()),
    "B": ParquetColumnRequestParams(pyarrow_type=pyarrow.int64()),
    "C": ParquetColumnRequestParams(pyarrow_type=pyarrow.list_(pyarrow.int32()), num_list_items=3),
}

# One file, 5 row groups of 20 rows and a last one of 10.
SINGLE_FILE = ParquetDataRequestParams(num_rows=110, num_rows_per_row_group=20, num_rows_per_file=110, columns=COLUMNS)
# 4 files of 50 rows (the last one 30), 2 row groups each.
MULTI_FILE = ParquetDataRequestParams(num_rows=180, num_rows_per_row_group=25, num_rows_per_file=50, columns=COLUMNS)


def assert_tables_equal(actual: pyarrow.Table, expected: pyarrow.Table) -> None:
    """Equal schema (but for the schema-level metadata pyarrow restores) and equal contents."""
    assert actual.schema.remove_metadata() == expected.schema.remove_metadata()
    assert actual.equals(expected)


def dataset_files(path: Path) -> list[Path]:
    return [path / file for file in ParquetDataset(path).files]


def test_coerce_to_empty_schema_preserves_rows(tmp_path: Path) -> None:
    path = tmp_path / "data.parquet"
    pyarrow.parquet.write_table(pyarrow.table({"a": [1, 2, 3]}), path)
    table = ParquetFile(path).read(schema=pyarrow.schema([]))
    assert table.shape == (3, 0)


@pytest.mark.parametrize("policy", [RowSelectionPolicy.MASK, RowSelectionPolicy.SELECTORS])
def test_stepped_selection_across_groups(tmp_path: Path, policy: RowSelectionPolicy) -> None:
    path = tmp_path / "data.parquet"
    pyarrow.parquet.write_table(pyarrow.table({"a": range(1000)}), path, row_group_size=73)
    selection = RowSelection.range(28, 951, 3)
    result = ParquetFile(path).read(row_selection=selection, row_selection_policy=policy)
    assert result["a"].to_pylist() == list(range(28, 951, 3))


@pytest.mark.parametrize("parquet_data_request", [SINGLE_FILE], indirect=True)
def test_file_read_equals_pyarrow(parquet_data_request: ParquetDataRequest) -> None:
    path, _, _ = parquet_data_request
    table = ParquetFile(path).read()

    assert_tables_equal(table, pyarrow.parquet.read_table(path))
    # About one chunk per row group: batches are as large as the largest row group.
    assert [len(chunk) for chunk in table.column("A").chunks] == [20, 20, 20, 20, 20, 10]


@pytest.mark.parametrize("parquet_data_request", [SINGLE_FILE], indirect=True)
@pytest.mark.parametrize("row_group_ids", [[0], [1, 3], [5, 0, 2], []])
def test_file_read_row_groups_equals_pyarrow(
    parquet_data_request: ParquetDataRequest, row_group_ids: list[int]
) -> None:
    path, _, _ = parquet_data_request
    file = ParquetFile(path)
    expected = pyarrow.parquet.ParquetFile(path).read_row_groups(row_group_ids)

    assert_tables_equal(file.read_row_groups(row_group_ids), expected)
    assert_tables_equal(file.read(row_group_ids=row_group_ids), expected)


@pytest.mark.parametrize("parquet_data_request", [SINGLE_FILE], indirect=True)
@pytest.mark.parametrize("column_names", [["B"], ["C", "A"], []])
def test_file_read_columns_equals_pyarrow(parquet_data_request: ParquetDataRequest, column_names: list[str]) -> None:
    path, _, _ = parquet_data_request
    table = ParquetFile(path).read(column_names=column_names)

    # Columns come in file order, as for `read_row_batches`, whatever order they are asked in.
    expected_names = [name for name in COLUMNS if name in column_names]
    assert table.column_names == expected_names
    assert_tables_equal(table, pyarrow.parquet.read_table(path, columns=expected_names))


@pytest.mark.parametrize("parquet_data_request", [SINGLE_FILE], indirect=True)
def test_file_read_unknown_column_raises(parquet_data_request: ParquetDataRequest) -> None:
    path, _, _ = parquet_data_request
    with pytest.raises(Exception, match="Could not find column .nope."):
        ParquetFile(path).read(column_names=["nope"])


@pytest.mark.parametrize("parquet_data_request", [SINGLE_FILE], indirect=True)
def test_file_read_with_schema(parquet_data_request: ParquetDataRequest) -> None:
    path, _, _ = parquet_data_request
    target = pyarrow.schema(
        [
            pyarrow.field("B", pyarrow.float64()),
            pyarrow.field("A", pyarrow.large_string()),
            pyarrow.field("missing", pyarrow.int8(), nullable=True),
        ]
    )
    table = ParquetFile(path).read(schema=target)

    source = pyarrow.parquet.read_table(path)
    expected = pyarrow.table(
        [
            source.column("B").cast(pyarrow.float64()),
            source.column("A").cast(pyarrow.large_string()),
            pyarrow.nulls(len(source), pyarrow.int8()),
        ],
        schema=target,
    )
    assert table.schema == target
    assert_tables_equal(table, expected)


@pytest.mark.parametrize("parquet_data_request", [SINGLE_FILE], indirect=True)
@pytest.mark.parametrize("policy", [None, RowSelectionPolicy.SELECTORS, RowSelectionPolicy.MASK])
def test_file_read_row_selection(parquet_data_request: ParquetDataRequest, policy: RowSelectionPolicy | None) -> None:
    path, _, _ = parquet_data_request
    file = ParquetFile(path)
    source = pyarrow.parquet.read_table(path)

    table = file.read(row_selection=RowSelection.range(15, 47), row_selection_policy=policy)
    assert_tables_equal(table, source.slice(15, 32))

    indices = [0, 3, 21, 99, 109]
    table = file.read(row_selection=RowSelection.from_indices(indices), row_selection_policy=policy)
    assert_tables_equal(table, source.take(indices))

    # Relative to the concatenation of the selected row groups, as for `read_row_batches`.
    table = file.read_row_groups([1, 4], row_selection=RowSelection.range(15, 25), row_selection_policy=policy)
    expected = pyarrow.parquet.ParquetFile(path).read_row_groups([1, 4]).slice(15, 10)
    assert_tables_equal(table, expected)


@pytest.mark.parametrize("parquet_data_request", [SINGLE_FILE], indirect=True)
def test_file_read_matches_read_row_batches(parquet_data_request: ParquetDataRequest) -> None:
    path, _, _ = parquet_data_request
    file = ParquetFile(path)
    kwargs = {"column_names": ["A", "C"], "row_group_ids": [2, 3], "row_selection": RowSelection.range(5, 30)}
    expected = pyarrow.Table.from_batches(list(file.read_row_batches(**kwargs)))  # type: ignore[arg-type]
    assert_tables_equal(file.read(**kwargs), expected)  # type: ignore[arg-type]


@pytest.mark.parametrize("parquet_data_request", [SINGLE_FILE], indirect=True)
def test_file_read_empty_selection_keeps_schema(parquet_data_request: ParquetDataRequest) -> None:
    path, _, _ = parquet_data_request
    file = ParquetFile(path)
    schema = file.read().schema

    for table in (
        file.read(row_selection=RowSelection.from_indices([])),
        file.read(row_group_ids=[]),
        file.read_row_groups([]),
        file.read_row_group(0, row_selection=RowSelection.from_indices([])),
    ):
        assert table.num_rows == 0
        assert table.schema == schema

    table = file.read(row_group_ids=[], column_names=["C"])
    assert table.schema == pyarrow.schema([schema.field("C")])
    target = pyarrow.schema([pyarrow.field("B", pyarrow.int32()), pyarrow.field("D", pyarrow.string())])
    assert file.read(row_group_ids=[], schema=target).schema == target


def write_empty_file(path: Path, schema: pyarrow.Schema) -> None:
    pyarrow.parquet.write_table(schema.empty_table(), path)


@pytest.mark.parametrize(
    "schema",
    [
        pyarrow.schema([pyarrow.field("a", pyarrow.string()), pyarrow.field("b", pyarrow.int16())]),
        pyarrow.schema(
            [
                pyarrow.field("list", pyarrow.list_(pyarrow.large_string())),
                pyarrow.field("struct", pyarrow.struct([pyarrow.field("x", pyarrow.float32())])),
                pyarrow.field("map", pyarrow.map_(pyarrow.string(), pyarrow.int64())),
                pyarrow.field("ts", pyarrow.timestamp("ms", tz="UTC"), nullable=False),
            ]
        ),
        pyarrow.schema([]),
    ],
)
def test_file_read_without_rows(tmp_path: Path, schema: pyarrow.Schema) -> None:
    path = tmp_path / "empty.parquet"
    write_empty_file(path, schema)

    table = ParquetFile(path).read()
    assert table.num_rows == 0
    assert table.schema == schema
    assert_tables_equal(table, pyarrow.parquet.read_table(path))


def test_file_read_without_row_groups(tmp_path: Path) -> None:
    path = tmp_path / "no-row-groups.parquet"
    schema = pyarrow.schema([pyarrow.field("a", pyarrow.string())])
    with pyarrow.parquet.ParquetWriter(path, schema):
        pass
    assert pyarrow.parquet.ParquetFile(path).metadata.num_row_groups == 0

    table = ParquetFile(path).read()
    assert table.num_rows == 0
    assert table.schema == schema


def test_file_read_without_rows_validates_schema(tmp_path: Path) -> None:
    path = tmp_path / "empty.parquet"
    write_empty_file(path, pyarrow.schema([pyarrow.field("a", pyarrow.string())]))

    target = pyarrow.schema([pyarrow.field("b", pyarrow.string(), nullable=False)])
    with pytest.raises(Exception, match=re.escape("Column 'b' (non-nullable in super schema) not found in file")):
        ParquetFile(path).read(schema=target)


@pytest.mark.parametrize("parquet_data_request", [MULTI_FILE], indirect=True)
def test_dataset_read_equals_pyarrow(parquet_data_request: ParquetDataRequest) -> None:
    path, data, _ = parquet_data_request
    files = dataset_files(path)
    assert len(files) == 4

    table = ParquetDataset(path).read()
    expected = pyarrow.concat_tables(pyarrow.parquet.read_table(file) for file in files)
    assert_tables_equal(table, expected)
    assert table.to_pylist() == data
    assert [len(chunk) for chunk in table.column("A").chunks] == [25, 25] * 3 + [25, 5]


@pytest.mark.parametrize("parquet_data_request", [MULTI_FILE], indirect=True)
def test_dataset_read_options(parquet_data_request: ParquetDataRequest) -> None:
    path, _, _ = parquet_data_request
    files = dataset_files(path)
    dataset = ParquetDataset(path)

    table = dataset.read(column_names=["B"])
    expected = pyarrow.concat_tables(pyarrow.parquet.read_table(file, columns=["B"]) for file in files)
    assert_tables_equal(table, expected)

    # The selection applies per file.
    table = dataset.read(row_selection=RowSelection.range(10, 28))
    expected = pyarrow.concat_tables(pyarrow.parquet.read_table(file).slice(10, 18) for file in files)
    assert_tables_equal(table, expected)

    target = pyarrow.schema([pyarrow.field("B", pyarrow.float64()), pyarrow.field("A", pyarrow.large_string())])
    table = dataset.read(schema=target)
    assert table.schema == target
    assert_tables_equal(
        table, expected_cast(pyarrow.concat_tables(pyarrow.parquet.read_table(f) for f in files), target)
    )

    # Matches `read_row_batches` given the same options.
    kwargs = {"column_names": ["C"], "row_selection": RowSelection.from_indices([1, 2, 25])}
    batches = list(dataset.read_row_batches(**kwargs))  # type: ignore[arg-type]
    assert_tables_equal(dataset.read(**kwargs), pyarrow.Table.from_batches(batches))  # type: ignore[arg-type]


def expected_cast(table: pyarrow.Table, target: pyarrow.Schema) -> pyarrow.Table:
    return pyarrow.table([table.column(field.name).cast(field.type) for field in target], schema=target)


@pytest.mark.parametrize("parquet_data_request", [MULTI_FILE], indirect=True)
def test_dataset_read_exclude_files(parquet_data_request: ParquetDataRequest) -> None:
    path, _, _ = parquet_data_request
    files = dataset_files(path)

    table = ParquetDataset(path, exclude_files=[files[0], files[2].relative_to(path)]).read()
    expected = pyarrow.concat_tables(pyarrow.parquet.read_table(file) for file in (files[1], files[3]))
    assert_tables_equal(table, expected)


@pytest.mark.parametrize("parquet_data_request", [MULTI_FILE], indirect=True)
def test_dataset_read_empty_selection_keeps_schema(parquet_data_request: ParquetDataRequest) -> None:
    path, _, _ = parquet_data_request
    dataset = ParquetDataset(path)
    schema = dataset.read().schema

    table = dataset.read(row_selection=RowSelection.from_indices([]))
    assert table.num_rows == 0
    assert table.schema == schema

    table = dataset.read(row_selection=RowSelection.from_indices([]), column_names=["A"])
    assert table.schema == pyarrow.schema([schema.field("A")])


def test_dataset_read_with_empty_files(tmp_path: Path) -> None:
    schema = pyarrow.schema([pyarrow.field("html", pyarrow.string())])
    for name, rows in {"0.parquet": [{"html": "0"}], "1.parquet": [], "2.parquet": [{"html": "2"}]}.items():
        pyarrow.parquet.write_table(pyarrow.Table.from_pylist(rows, schema=schema), tmp_path / name)

    table = ParquetDataset(tmp_path).read()
    assert table.schema == schema
    assert table.to_pylist() == [{"html": "0"}, {"html": "2"}]

    (tmp_path / "0.parquet").unlink()
    (tmp_path / "2.parquet").unlink()
    table = ParquetDataset(tmp_path).read()
    assert table.num_rows == 0
    assert table.schema == schema


def test_dataset_read_without_files(tmp_path: Path) -> None:
    assert ParquetDataset(tmp_path).read() == pyarrow.table({})

    target = pyarrow.schema([pyarrow.field("a", pyarrow.string())])
    table = ParquetDataset(tmp_path).read(schema=target)
    assert table.num_rows == 0
    assert table.schema == target


def test_dataset_read_heterogeneous_schemas(tmp_path: Path) -> None:
    pyarrow.parquet.write_table(pyarrow.table({"a": [1, 2]}), tmp_path / "0.parquet")
    pyarrow.parquet.write_table(pyarrow.table({"a": [3], "b": ["x"]}), tmp_path / "1.parquet")
    dataset = ParquetDataset(tmp_path)

    with pytest.raises(Exception, match="has a different schema than the files before it; pass `schema`"):
        dataset.read()

    target = pyarrow.schema([pyarrow.field("a", pyarrow.int64()), pyarrow.field("b", pyarrow.string())])
    table = dataset.read(schema=target)
    assert table.to_pylist() == [{"a": 1, "b": None}, {"a": 2, "b": None}, {"a": 3, "b": "x"}]
    assert dataset.read(column_names=["a"]).to_pylist() == [{"a": 1}, {"a": 2}, {"a": 3}]


def test_parquet_file_from_s3_read(
    s3_single_file: tuple[str, list[dict[str, object]]], s3_dataset: S3DatasetFixture
) -> None:
    key, expected_data = s3_single_file
    file = ParquetFile(s3_url(s3_dataset, key), storage_options=s3_options(s3_dataset))

    table = file.read()
    assert table.to_pylist() == expected_data
    assert table.schema == pyarrow.schema(
        [pyarrow.field("idx", pyarrow.uint64()), pyarrow.field("value", pyarrow.string())]
    )
    assert file.read_row_groups([0], column_names=["value"]).to_pylist() == [
        {"value": row["value"]} for row in expected_data
    ]
    assert file.read(row_selection=RowSelection.range(3, 5)).to_pylist() == expected_data[3:5]

    empty = file.read(row_group_ids=[])
    assert empty.num_rows == 0
    assert empty.schema == table.schema


def test_parquet_dataset_from_s3_read(s3_dataset: S3DatasetFixture) -> None:
    dataset = ParquetDataset(s3_url(s3_dataset, s3_dataset.prefix), storage_options=s3_options(s3_dataset))
    table = dataset.read()
    assert table.to_pylist() == s3_dataset.data

    table = dataset.read(row_selection=RowSelection.range(0, 2), column_names=["idx"])
    assert table.to_pylist() == [{"idx": idx} for idx in (0, 1, 50, 51)]

    empty = dataset.read(row_selection=RowSelection.from_indices([]))
    assert empty.num_rows == 0
    assert empty.schema.names == ["idx", "value"]


def test_parquet_dataset_from_s3_read_exclude_files(s3_dataset: S3DatasetFixture) -> None:
    dataset = ParquetDataset(
        s3_url(s3_dataset, s3_dataset.prefix),
        storage_options=s3_options(s3_dataset),
        exclude_files=["part-01-of-02.parquet"],
    )
    assert dataset.read().to_pylist() == s3_dataset.data[50:]


@pytest.mark.parametrize("method", ["read", "read_row_groups", "read_row_batches"])
def test_out_of_range_row_group_ids_raise(tmp_path: Path, method: str) -> None:
    path = tmp_path / "file.parquet"
    pyarrow.parquet.write_table(pyarrow.table({"a": [1, 2, 3]}), path, row_group_size=2)
    file = ParquetFile(path)
    with pytest.raises(ValueError, match="row group 2 does not exist"):
        if method == "read":
            file.read(row_group_ids=[0, 2])
        elif method == "read_row_groups":
            file.read_row_groups([2])
        else:
            list(file.read_row_batches(row_group_ids=[2]))
