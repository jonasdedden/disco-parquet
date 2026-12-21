import itertools
import os
import re
import textwrap
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import boto3
import pyarrow
import pyarrow.parquet
import pytest

from disco.parquet import (
    ParquetDataset,
    ParquetFile,
    ParquetFileWriter,
    RowSelection,
    RowSelector,
)
from tests.conftest import (
    DEFAULT_METADATA_FILENAME,
    ParquetColumnRequestParams,
    ParquetDataRequest,
    ParquetDataRequestParams,
    S3DatasetFixture,
    s3_options,
    s3_url,
)
from tests.testutils import (
    IOEvent,
    requires_strace,
    row_group_sizes,
    row_groups_by_file,
    trace_io_syscalls,
)


def read_entire_dataset(dataset: ParquetDataset) -> list[dict[str, Any]]:
    return list(itertools.chain.from_iterable(batch.to_pylist() for batch in dataset.read_row_batches()))


def test_init_with_invalid_path_raises() -> None:
    invalid_path = Path("/no/data/here/")
    with pytest.raises(
        FileNotFoundError,
        match=re.escape(f"Failed to query metadata of file `{invalid_path}`: No such file or directory (os error 2)"),
    ):
        ParquetDataset(source=invalid_path)


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=1_000,
            num_rows_per_file=2_000,
            metadata_filename=DEFAULT_METADATA_FILENAME,
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_init_with_non_directory_path_raises(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request
    with pytest.raises(ValueError, match=f"Path {path} is not a valid directory of parquet files"):
        ParquetDataset(source=path)


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=10,
            num_rows_per_file=100,
            columns={
                "idx": ParquetColumnRequestParams(idx=True, pyarrow_type=pyarrow.uint64(), metadata={b"foo": b"bar"}),
            },
            file_metadata={b"biz": b"baz"},
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_basic_roundtrip(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request

    dataset = ParquetDataset(source=path)

    assert read_entire_dataset(dataset) == data
    schema = ParquetFile(path / dataset.files[0]).metadata().schema
    assert schema.metadata == params.file_metadata
    assert schema.field("idx").metadata == params.columns["idx"].metadata


def test_dataset_is_a_snapshot_of_its_files(tmp_path: Path) -> None:
    """A `ParquetDataset` lists its files once and then keeps that listing.

    The listing is deliberately never revalidated against the filesystem, which is how other
    Parquet libraries behave and which keeps a `stat` off every call. A dataset instance is
    therefore a snapshot: files added afterwards are picked up by a new instance, not by the
    existing one.
    """
    dataset_dir = tmp_path / "dataset"
    dataset_dir.mkdir()

    table = pyarrow.Table.from_pydict({"A": [1, 2, 3]})
    first_file = dataset_dir / "part-1.parquet"
    pyarrow.parquet.write_table(table, first_file)

    dataset = ParquetDataset(source=dataset_dir)

    assert dataset.num_files == 1
    assert dataset.files == [first_file.name]
    assert read_entire_dataset(dataset) == [{"A": 1}, {"A": 2}, {"A": 3}]
    assert dataset.metadata().num_rows == 3

    table = pyarrow.Table.from_pydict({"A": [4, 5, 6]})
    second_file = dataset_dir / "part-2.parquet"
    pyarrow.parquet.write_table(table, second_file)

    # The existing instance still reports its snapshot.
    assert dataset.num_files == 1
    assert dataset.files == [first_file.name]
    assert read_entire_dataset(dataset) == [{"A": 1}, {"A": 2}, {"A": 3}]
    assert dataset.metadata().num_rows == 3

    # A fresh instance sees both files.
    reopened = ParquetDataset(source=dataset_dir)
    assert reopened.num_files == 2
    assert reopened.files == [first_file.name, second_file.name]
    assert read_entire_dataset(reopened) == [{"A": 1}, {"A": 2}, {"A": 3}, {"A": 4}, {"A": 5}, {"A": 6}]
    assert reopened.metadata().num_rows == 6


def test_setters_drop_the_cached_listing(tmp_path: Path) -> None:
    """Assigning to `exclude_files` invalidates the cache, so the same instance re-lists."""
    dataset_dir = tmp_path / "dataset"
    dataset_dir.mkdir()

    table = pyarrow.Table.from_pydict({"A": [1, 2, 3]})
    first_file = dataset_dir / "part-1.parquet"
    pyarrow.parquet.write_table(table, first_file)

    dataset = ParquetDataset(source=dataset_dir)
    assert dataset.num_files == 1

    second_file = dataset_dir / "part-2.parquet"
    pyarrow.parquet.write_table(table, second_file)

    # Explicitly changing configuration is the one thing that forces a re-listing.
    dataset.exclude_files = None
    assert dataset.num_files == 2
    assert dataset.files == [first_file.name, second_file.name]


def assert_row_groups_cover_dataset(row_groups: dict[str, list[int]], params: ParquetDataRequestParams) -> None:
    """The row groups of every file add up to the requested data, listed in file order."""
    num_full_row_groups, remainder_rowgroup_size = divmod(params.num_rows, params.num_rows_per_row_group)
    all_row_group_sizes = list(itertools.chain.from_iterable(row_groups.values()))
    assert len(all_row_group_sizes) == num_full_row_groups + bool(remainder_rowgroup_size)
    assert sum(all_row_group_sizes) == params.num_rows
    assert list(row_groups) == sorted(row_groups)


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=1_000,
            num_rows_per_file=2_000,
            metadata_filename=DEFAULT_METADATA_FILENAME,
        ),
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=1_500,
            num_rows_per_file=3_000,
            metadata_filename=DEFAULT_METADATA_FILENAME,
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_row_groups_from_default_sidecar_metadata_file(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request
    assert (path / "_metadata").exists()
    row_groups = row_groups_by_file(ParquetDataset(source=path, metadata_sidecar_file=True))
    assert_row_groups_cover_dataset(row_groups, params)


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=1_000,
            num_rows_per_file=2_000,
            metadata_filename="special_metadata_location.parquet",
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_row_groups_from_explicit_sidecar_metadata_file(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request
    assert (path / "special_metadata_location.parquet").exists()
    row_groups = row_groups_by_file(
        ParquetDataset(source=path, metadata_sidecar_file="special_metadata_location.parquet")
    )
    assert_row_groups_cover_dataset(row_groups, params)


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=1,
            num_rows_per_row_group=10_000,
            num_rows_per_file=20_000,
        ),
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
        ),
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=1_000,
            num_rows_per_file=5_000,
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_row_groups_without_sidecar_metadata_file(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request

    directory_path = path if path.is_dir() else path.parent
    dataset = ParquetDataset(source=directory_path)
    row_groups = row_groups_by_file(dataset)

    assert_row_groups_cover_dataset(row_groups, params)
    # Without a sidecar the footers are the source, so each file's entry is exactly its footer.
    assert row_groups == {file: row_group_sizes(directory_path / file) for file in dataset.files}


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=1,
            num_rows_per_row_group=10_000,
            num_rows_per_file=20_000,
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_metadata__missing_sidecar_metadata_file__raises(
    parquet_data_request: ParquetDataRequest,
) -> None:
    path, data, params = parquet_data_request

    directory_path = path if path.is_dir() else path.parent

    with pytest.raises(ValueError):
        ParquetDataset(source=directory_path, metadata_sidecar_file=True).metadata()


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=100,
            columns={
                "A": ParquetColumnRequestParams(),
                "B": ParquetColumnRequestParams(),
            },
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_read_single_column(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request

    directory_path = path if path.is_dir() else path.parent
    file = ParquetDataset(source=directory_path)

    for column_name in params.columns:
        row_batches = itertools.chain.from_iterable(
            batch.to_pylist() for batch in file.read_row_batches(column_names=[column_name])
        )
        assert list(row_batches) == [{column_name: datapoint[column_name]} for datapoint in data]


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=200,
            num_rows_per_file=500,
            columns={
                "A": ParquetColumnRequestParams(),
            },
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_num_files(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request

    directory_path = path if path.is_dir() else path.parent
    file = ParquetDataset(source=directory_path)

    assert file.num_files == params.num_rows / params.num_rows_per_file


def test_iterator_with_empties(tmp_path_factory: pytest.TempPathFactory) -> None:
    source = tmp_path_factory.mktemp("source")
    schema = pyarrow.schema(
        (("html", pyarrow.string()),),
    )
    data = {
        "0.parquet": [{"html": "0"}],
        "1.parquet": [],
        "2.parquet": [{"html": "2"}],
    }
    for path, batches in data.items():
        with pyarrow.parquet.ParquetWriter(source / path, schema=schema) as writer:
            writer.write(pyarrow.RecordBatch.from_pylist(batches, schema=schema))

    assert len(list(ParquetDataset(source).read_row_batches())) == 2


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            # 20 files total, 5 row groups per file
            num_rows=10_000,
            num_rows_per_row_group=100,
            num_rows_per_file=500,
            columns={
                "A": ParquetColumnRequestParams(metadata={b"A": b"A"}, compression="BROTLI"),
                "B": ParquetColumnRequestParams(metadata={b"B": b"B"}, compression="ZSTD"),
                "C": ParquetColumnRequestParams(metadata={b"C": b"C"}, compression="LZ4"),
                "D": ParquetColumnRequestParams(metadata={b"D": b"D"}, compression="GZIP"),
                "E": ParquetColumnRequestParams(metadata={b"E": b"E"}, compression="SNAPPY"),
                "F": ParquetColumnRequestParams(metadata={b"F": b"F"}, compression="NONE"),
            },
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_metadata(parquet_data_request: ParquetDataRequest) -> None:
    path, _, params = parquet_data_request

    directory_path = path if path.is_dir() else path.parent
    actual_metadata = ParquetDataset(source=directory_path).metadata()
    expected_schema = pyarrow.schema(
        [
            pyarrow.field(name, column_request.pyarrow_type, metadata=column_request.metadata)
            for name, column_request in params.columns.items()
        ]
    )

    assert actual_metadata.created_by
    assert actual_metadata.created_by.startswith(f"parquet-cpp-arrow version {pyarrow.cpp_version}")
    assert actual_metadata.num_rows == params.num_rows
    assert actual_metadata.num_row_groups == params.num_rows / params.num_rows_per_row_group
    assert actual_metadata.schema == expected_schema
    assert len(actual_metadata.row_groups) == params.num_rows / params.num_rows_per_row_group
    assert actual_metadata.column_compression
    assert set(actual_metadata.column_compression.keys()) == set(params.columns.keys())
    pyarrow_to_rust_compression = {"NONE": "uncompressed"}
    for col_path, compression in actual_metadata.column_compression.items():
        assert compression == pyarrow_to_rust_compression.get(
            params.columns[col_path].compression, params.columns[col_path].compression.lower()
        )


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            # 20 files total, 5 row groups per file
            num_rows=10_000,
            num_rows_per_row_group=100,
            num_rows_per_file=500,
            columns={
                "A": ParquetColumnRequestParams(metadata={b"A": b"A"}, compression="BROTLI"),
                "B": ParquetColumnRequestParams(metadata={b"B": b"B"}, compression="ZSTD"),
                "C": ParquetColumnRequestParams(metadata={b"C": b"C"}, compression="LZ4"),
                "D": ParquetColumnRequestParams(metadata={b"D": b"D"}, compression="GZIP"),
                "E": ParquetColumnRequestParams(metadata={b"E": b"E"}, compression="SNAPPY"),
                "F": ParquetColumnRequestParams(metadata={b"F": b"F"}, compression="NONE"),
            },
            metadata_filename="_metadata",
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_metadata_from_sidecar_file(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request

    directory_path = path if path.is_dir() else path.parent
    actual_metadata = ParquetDataset(source=directory_path, metadata_sidecar_file=True).metadata()
    expected_schema = pyarrow.schema(
        [
            pyarrow.field(name, column_request.pyarrow_type, metadata=column_request.metadata)
            for name, column_request in params.columns.items()
        ]
    )

    assert actual_metadata.created_by
    assert actual_metadata.created_by.startswith(f"parquet-cpp-arrow version {pyarrow.cpp_version}")
    assert actual_metadata.num_rows == params.num_rows
    assert actual_metadata.num_row_groups == params.num_rows / params.num_rows_per_row_group
    assert actual_metadata.schema == expected_schema
    assert actual_metadata.column_compression
    assert set(actual_metadata.column_compression.keys()) == set(params.columns.keys())
    pyarrow_to_rust_compression = {"NONE": "uncompressed"}
    for col_path, compression in actual_metadata.column_compression.items():
        assert compression == pyarrow_to_rust_compression.get(
            params.columns[col_path].compression, params.columns[col_path].compression.lower()
        )
    assert len(actual_metadata.row_groups) == params.num_rows / params.num_rows_per_row_group


def test_metadata_is_cached_per_instance(tmp_path: Path) -> None:
    """Metadata is computed once per instance and then reused.

    As with the file listing, it is not revalidated against the filesystem; a new instance picks
    up files written since.
    """
    dataset_dir = tmp_path / "dataset"
    dataset_dir.mkdir()

    table = pyarrow.Table.from_pydict({"A": [1, 2, 3]})
    first_file = dataset_dir / "part-1.parquet"
    pyarrow.parquet.write_table(table, first_file)

    dataset = ParquetDataset(source=dataset_dir)
    metadata = dataset.metadata()
    assert len(metadata.row_groups) == 1
    assert metadata.num_rows == 3

    table = pyarrow.Table.from_pydict({"A": [4, 5, 6]})
    pyarrow.parquet.write_table(table, dataset_dir / "part-2.parquet")

    metadata = dataset.metadata()
    assert len(metadata.row_groups) == 1
    assert metadata.num_rows == 3

    metadata = ParquetDataset(source=dataset_dir).metadata()
    assert len(metadata.row_groups) == 2
    assert metadata.num_rows == 6


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=10,
            num_rows_per_file=100,
            columns={
                "idx": ParquetColumnRequestParams(idx=True, pyarrow_type=pyarrow.uint64()),
            },
            subdir=Path("real_dataset"),
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_roundtrip_from_symlinks(parquet_data_request: ParquetDataRequest) -> None:
    real_path, data, params = parquet_data_request

    symlink_path = real_path.parent / "symlink_dataset"
    symlink_path.mkdir()
    # In the new "symlink" directory, create a symlink pointing to each "real" parquet file
    for file_path in real_path.iterdir():
        (symlink_path / file_path.name).symlink_to(file_path)

    dataset = ParquetDataset(source=symlink_path)

    assert read_entire_dataset(dataset) == data


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=10,
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_metadata_operations_with_broken_symlinks__raise_descriptive_exception(
    parquet_data_request: ParquetDataRequest,
) -> None:
    """
    Test that metadata operations (which access files through tokio::fs) return descriptive
    error messages when there are failures to read individual file footers, like in the case of
    broken symlinks in the dataset.
    """
    real_path, _, _ = parquet_data_request
    symlink_path = real_path.parent / "symlink_dataset"
    symlink_path.mkdir()
    for file_path in real_path.iterdir():
        (symlink_path / file_path.name).symlink_to(file_path)

    dataset = ParquetDataset(source=symlink_path)
    file_to_delete = os.listdir(real_path)[0]
    (real_path / file_to_delete).unlink()
    broken_symlink_path = symlink_path / file_to_delete
    expected_error_contents = f"Failed to open file `{broken_symlink_path}`: No such file or directory (os error 2)"

    with pytest.raises(FileNotFoundError, match=re.escape(expected_error_contents)):
        dataset.metadata()


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=10,
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_metadata_operations_with_permission_error__raise_descriptive_exception(
    parquet_data_request: ParquetDataRequest,
) -> None:
    """
    Test that metadata operations (which access files through tokio::fs) return descriptive
    error messages when there are failures to read individual files in the dataset due to permission
    errors
    """
    path, _, _ = parquet_data_request
    dataset = ParquetDataset(source=path)
    bad_file = os.listdir(path)[0]
    bad_file_path = path / bad_file
    bad_file_path.chmod(222)  # Write-only
    expected_error_contents = f"Failed to open file `{bad_file_path}`: Permission denied (os error 13)"

    with pytest.raises(PermissionError, match=re.escape(expected_error_contents)):
        dataset.metadata()


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        # 5 files with random values in the A column
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=20,
            num_rows_per_file=20,
            columns={
                "A": ParquetColumnRequestParams(idx=True, pyarrow_type=pyarrow.uint16()),
            },
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_read_row_batches_exclude_files(
    parquet_data_request: ParquetDataRequest, tmp_path_factory: pytest.TempPathFactory
) -> None:
    data_path = parquet_data_request.final_path
    file_to_skip = data_path / os.listdir(data_path)[0]
    expected_dataset_len = parquet_data_request.params.num_rows - ParquetFile(file_to_skip).metadata().num_rows
    batch_iterator = ParquetDataset(data_path, exclude_files=[file_to_skip]).read_row_batches()
    dataset = list(itertools.chain.from_iterable(batch.to_pylist() for batch in batch_iterator))
    skipped_file_contents = list(
        itertools.chain.from_iterable(batch.to_pylist() for batch in ParquetFile(file_to_skip).read_row_batches())
    )
    assert len(dataset) == expected_dataset_len
    # Check that the skipped file's data doesn't appear in the dataset we read
    dataset_column_values = set(row["A"] for row in dataset)
    skipped_file_column_values = set(row["A"] for row in skipped_file_contents)
    assert not dataset_column_values.intersection(skipped_file_column_values)


def test_metadata_recalculated_after_file_excluded(tmp_path: Path) -> None:
    dataset_dir = tmp_path / "dataset"
    dataset_dir.mkdir()

    first_table = pyarrow.Table.from_pydict({"A": [1, 2, 3]})
    first_file = dataset_dir / "part-1.parquet"
    pyarrow.parquet.write_table(first_table, first_file)
    second_table = pyarrow.Table.from_pydict({"A": [1, 2, 3]})
    second_file = dataset_dir / "part-2.parquet"
    pyarrow.parquet.write_table(second_table, second_file)

    dataset = ParquetDataset(source=dataset_dir)
    metadata = dataset.metadata()
    assert len(metadata.row_groups) == 2
    assert metadata.num_rows == 6

    file_list = dataset.files
    assert set(file_list) == {first_file.name, second_file.name}

    time.sleep(0.01)

    dataset.exclude_files = [second_file]  # Exclude a file
    metadata = dataset.metadata()
    assert len(metadata.row_groups) == 1
    assert metadata.num_rows == 3
    file_list = dataset.files
    assert file_list == [first_file.name]

    dataset.exclude_files = None  # Include all files again
    metadata = dataset.metadata()
    assert len(metadata.row_groups) == 2
    assert metadata.num_rows == 6


@pytest.mark.parametrize(
    "invalid_exclude_path",
    [Path("/some/absolute/path/outisde/the/dataset.parquet"), Path("some/relative/path/not/in/dataset.parquet")],
)
def test_set_exclude_files__path_not_in_dataset__raises(tmp_path: Path, invalid_exclude_path: Path) -> None:
    with pytest.raises(
        ValueError,
        match=(
            "Invalid parameters: Members of 'exclude_files' must exist and be relative to the dataset, "
            f"or be absolute paths inside the dataset. Received: '{invalid_exclude_path}'"
        ),
    ):
        ParquetDataset(tmp_path, exclude_files=[invalid_exclude_path])

    valid_dataset = ParquetDataset(tmp_path, exclude_files=None)
    with pytest.raises(
        ValueError,
        match=(
            "Invalid parameters: Members of 'exclude_files' must exist and be relative to the dataset, "
            f"or be absolute paths inside the dataset. Received: '{invalid_exclude_path}'"
        ),
    ):
        valid_dataset.exclude_files = [invalid_exclude_path]


def test_metadata__multiple_schemas_in_dataset(tmp_path: Path) -> None:
    tmp_path.mkdir(exist_ok=True, parents=True)
    schema_fields_1: list[pyarrow.Field[Any]] = [
        pyarrow.field("A", type=pyarrow.string()),
        pyarrow.field("B", type=pyarrow.int32()),
    ]
    schema_fields_2: list[pyarrow.Field[Any]] = [
        pyarrow.field("A", type=pyarrow.large_string()),
        pyarrow.field("B", type=pyarrow.int64()),
    ]

    first_schema = pyarrow.schema(schema_fields_1)
    second_schema = pyarrow.schema(schema_fields_2)

    data = {"A": ["1", "2", "3"], "B": [1, 2, 3]}

    # Write 2 files with each schema, so that neither schema wins merely by being in the majority
    pyarrow.parquet.write_table(pyarrow.table(data, schema=first_schema), where=tmp_path / "part-0.parquet")
    pyarrow.parquet.write_table(pyarrow.table(data, schema=first_schema), where=tmp_path / "part-1.parquet")
    pyarrow.parquet.write_table(pyarrow.table(data, schema=second_schema), where=tmp_path / "part-2.parquet")
    pyarrow.parquet.write_table(pyarrow.table(data, schema=second_schema), where=tmp_path / "part-3.parquet")

    actual_metadata = ParquetDataset(source=tmp_path).metadata()

    # The primary schema comes from the alphanumerically first file (`part-0.parquet`), not from
    # whichever concurrent footer read happened to finish first, so this is stable across runs.
    assert actual_metadata.schema == first_schema


def test_metadata__is_deterministic_for_heterogeneous_dataset(tmp_path: Path) -> None:
    """File footers are fetched concurrently and complete in arbitrary order.

    The metadata fields that necessarily come from one single file (schema, version, created_by,
    column_compression) must be picked deterministically rather than by completion order.
    """
    tmp_path.mkdir(exist_ok=True, parents=True)
    first_schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.string())])
    second_schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.large_string())])
    data = {"A": ["1", "2", "3"]}

    # `part-00` is the alphanumerically first file and differs from every other file in both
    # schema and compression, so it must win every single time.
    pyarrow.parquet.write_table(
        pyarrow.table(data, schema=first_schema), where=tmp_path / "part-00.parquet", compression="gzip"
    )
    for index in range(1, 12):
        pyarrow.parquet.write_table(
            pyarrow.table(data, schema=second_schema),
            where=tmp_path / f"part-{index:02d}.parquet",
            compression="snappy",
        )

    # A fresh instance per iteration, since metadata is cached on the instance.
    for _ in range(15):
        actual_metadata = ParquetDataset(source=tmp_path).metadata()
        assert actual_metadata.schema == first_schema
        assert actual_metadata.column_compression == {"A": "gzip"}
        assert actual_metadata.num_rows == 12 * 3


def test_metadata__compression_ignores_files_without_row_groups(tmp_path: Path) -> None:
    """A file with no row groups says nothing about compression and must not become authoritative,
    even when it sorts first.

    Files with zero row groups are what our own writers emit for an empty output (see
    `ParquetDatasetWriter.close`), so this shape occurs in practice.
    """
    tmp_path.mkdir(exist_ok=True, parents=True)
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.string())])

    with ParquetFileWriter(tmp_path / "part-00.parquet", schema):
        pass
    pyarrow.parquet.write_table(
        pyarrow.table({"A": ["1"]}, schema=schema), where=tmp_path / "part-01.parquet", compression="gzip"
    )

    actual_metadata = ParquetDataset(source=tmp_path).metadata()
    assert actual_metadata.column_compression == {"A": "gzip"}


def test_metadata__small_dataset(tmp_path: Path) -> None:
    tmp_path.mkdir(exist_ok=True, parents=True)
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.list_(pyarrow.string()))])

    pyarrow.parquet.write_table(
        pyarrow.Table.from_pydict({"A": [["1"]]}, schema=schema), where=tmp_path / "part-0.parquet"
    )

    dataset = ParquetDataset(source=tmp_path)
    metadata = dataset.metadata()
    assert metadata.schema == schema
    assert metadata.num_rows == 1
    assert metadata.num_row_groups == 1


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=120,
            num_rows_per_row_group=10,
            num_rows_per_file=30,
            columns={
                "idx": ParquetColumnRequestParams(idx=True, pyarrow_type=pyarrow.uint64()),
            },
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_row_selector(parquet_data_request: ParquetDataRequest) -> None:
    path, _, params = parquet_data_request
    dataset = ParquetDataset(source=path)
    num_rows_per_file = params.num_rows_per_file
    num_files = params.num_rows // params.num_rows_per_file
    assert dataset.num_files == num_files

    def consume(reader: Iterable[pyarrow.RecordBatch]) -> list[int]:
        return list(itertools.chain.from_iterable(batch.to_pydict()["idx"] for batch in reader))

    # Select index 5 to 15
    assert consume(
        dataset.read_row_batches(
            row_selection=RowSelection.from_selectors([RowSelector.skip(5), RowSelector.select(10)])
        )
    ) == list(
        itertools.chain.from_iterable(
            range(5 + num_rows_per_file * n, 15 + num_rows_per_file * n) for n in range(num_files)
        )
    )
    # Select index 0 to 5 + 15 to 20
    assert consume(
        dataset.read_row_batches(
            row_selection=RowSelection.from_selectors(
                [RowSelector.select(5), RowSelector.skip(10), RowSelector.select(5)]
            )
        )
    ) == list(
        itertools.chain.from_iterable(
            itertools.chain(
                range(num_rows_per_file * n, 5 + num_rows_per_file * n),
                range(15 + num_rows_per_file * n, 20 + num_rows_per_file * n),
            )
            for n in range(num_files)
        )
    )
    # Select index 0 to 5
    assert consume(dataset.read_row_batches(row_selection=RowSelection.range(0, 5))) == list(
        itertools.chain.from_iterable(range(num_rows_per_file * n, 5 + num_rows_per_file * n) for n in range(num_files))
    )
    # Select index 25 to 30
    assert consume(
        dataset.read_row_batches(row_selection=RowSelection.range(num_rows_per_file - 5, num_rows_per_file))
    ) == list(
        itertools.chain.from_iterable(
            range(25 + num_rows_per_file * n, 30 + num_rows_per_file * n) for n in range(num_files)
        )
    )
    # Select index 0 to 5 + 25 to 30
    assert consume(
        dataset.read_row_batches(
            row_selection=RowSelection.union(
                RowSelection.range(0, 5), RowSelection.range(num_rows_per_file - 5, num_rows_per_file)
            )
        )
    ) == list(
        itertools.chain.from_iterable(
            itertools.chain(
                range(0 + num_rows_per_file * n, 5 + num_rows_per_file * n),
                range(25 + num_rows_per_file * n, 30 + num_rows_per_file * n),
            )
            for n in range(num_files)
        )
    )
    # Select index 1, 4 and 25
    assert consume(dataset.read_row_batches(row_selection=RowSelection.from_indices([1, 4, 25]))) == list(
        itertools.chain.from_iterable(
            (1 + num_rows_per_file * n, 4 + num_rows_per_file * n, 25 + num_rows_per_file * n) for n in range(num_files)
        )
    )
    # Select index 0 to 2 + 25 and 27
    assert consume(
        dataset.read_row_batches(
            row_selection=RowSelection.union(RowSelection.range(0, 2), RowSelection.from_indices([25, 27]))
        )
    ) == list(
        itertools.chain.from_iterable(
            itertools.chain(
                range(num_rows_per_file * n, 2 + num_rows_per_file * n),
                (25 + num_rows_per_file * n, 27 + num_rows_per_file * n),
            )
            for n in range(num_files)
        )
    )
    # Select index 10 to 20
    assert consume(
        dataset.read_row_batches(
            row_selection=RowSelection.intersection(
                # ---10xxx20xxx30
                # xxx10xxx20---30
                # =>
                # ---10xxx20---30
                RowSelection.from_selectors([RowSelector.skip(10), RowSelector.select(20)]),
                RowSelection.from_selectors([RowSelector.select(20), RowSelector.skip(10)]),
            )
        )
    ) == list(
        itertools.chain.from_iterable(
            range(10 + num_rows_per_file * n, 20 + num_rows_per_file * n) for n in range(num_files)
        )
    )


def test_parquet_dataset_from_s3_read_row_batches(s3_dataset: S3DatasetFixture) -> None:
    dataset = ParquetDataset(s3_url(s3_dataset, s3_dataset.prefix), storage_options=s3_options(s3_dataset))
    actual = read_entire_dataset(dataset)
    assert actual == s3_dataset.data


def test_parquet_dataset_from_s3_metadata(s3_dataset: S3DatasetFixture) -> None:
    dataset = ParquetDataset(s3_url(s3_dataset, s3_dataset.prefix), storage_options=s3_options(s3_dataset))
    meta = dataset.metadata()
    assert meta.num_rows == len(s3_dataset.data)
    assert meta.num_row_groups == 2  # 2 files, 1 row group each
    assert meta.schema.names == ["idx", "value"]


def test_parquet_dataset_from_s3_metadata_cached(s3_dataset_mutable: S3DatasetFixture) -> None:
    """metadata() should return stale cached data even after a new file is added to the bucket."""
    dataset = ParquetDataset(
        s3_url(s3_dataset_mutable, s3_dataset_mutable.prefix), storage_options=s3_options(s3_dataset_mutable)
    )
    meta1 = dataset.metadata()

    # Copy one of the existing dataset files to a new key within the same prefix
    source_key = f"{s3_dataset_mutable.prefix}part-01-of-02.parquet"
    extra_key = f"{s3_dataset_mutable.prefix}extra-cached-test.parquet"
    s3 = boto3.client(
        "s3",
        region_name=s3_dataset_mutable.region,
        endpoint_url=s3_dataset_mutable.endpoint_url,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    s3.copy_object(
        Bucket=s3_dataset_mutable.bucket,
        CopySource={"Bucket": s3_dataset_mutable.bucket, "Key": source_key},
        Key=extra_key,
    )

    try:
        # Second call should return the cached (stale) result, not reflecting the new file
        meta2 = dataset.metadata()
        assert meta2.num_rows == meta1.num_rows
        assert meta2.num_row_groups == meta1.num_row_groups
    finally:
        s3.delete_object(Bucket=s3_dataset_mutable.bucket, Key=extra_key)


def test_parquet_dataset_from_s3_metadata_sidecar(s3_dataset: S3DatasetFixture) -> None:
    """Using a sidecar _metadata key should return accurate metadata without scanning footers."""
    # Named from the root of the store, as the fixture keeps the sidecar outside the dataset.
    assert s3_dataset.sidecar_key is not None
    dataset = ParquetDataset(
        s3_url(s3_dataset, s3_dataset.prefix),
        storage_options=s3_options(s3_dataset),
        metadata_sidecar_file=f"/{s3_dataset.sidecar_key}",
    )
    meta = dataset.metadata()
    assert meta.num_rows == len(s3_dataset.data)
    assert meta.num_row_groups == 2


def test_parquet_dataset_from_s3_num_files(s3_dataset: S3DatasetFixture) -> None:
    dataset = ParquetDataset(s3_url(s3_dataset, s3_dataset.prefix), storage_options=s3_options(s3_dataset))
    assert dataset.num_files == 2


def test_parquet_dataset_from_s3_exclude_keys(s3_dataset: S3DatasetFixture) -> None:
    dataset = ParquetDataset(
        s3_url(s3_dataset, s3_dataset.prefix),
        storage_options=s3_options(s3_dataset),
        exclude_files=["part-01-of-02.parquet"],
    )
    assert dataset.num_files == 1
    actual = read_entire_dataset(dataset)
    # Only the second half of the data should be present
    assert actual == s3_dataset.data[50:]


@pytest.mark.parametrize("prefetch_files", [0, 1, 2, 10])
def test_parquet_dataset_from_s3_prefetch_files_correct_data(s3_dataset: S3DatasetFixture, prefetch_files: int) -> None:
    """prefetch_files values (including > num_files) should all yield the same rows."""
    dataset = ParquetDataset(
        s3_url(s3_dataset, s3_dataset.prefix), storage_options=s3_options(s3_dataset), prefetch_files=prefetch_files
    )
    assert read_entire_dataset(dataset) == s3_dataset.data


@pytest.mark.parametrize("read_ahead_batches", [0, 1, 4, 16])
def test_parquet_dataset_from_s3_read_ahead_batches_correct_data(
    s3_dataset: S3DatasetFixture, read_ahead_batches: int
) -> None:
    """read_ahead_batches values (including 0, which clamps to 1) should all yield the same rows."""
    dataset = ParquetDataset(
        s3_url(s3_dataset, s3_dataset.prefix),
        storage_options=s3_options(s3_dataset),
        read_ahead_batches=read_ahead_batches,
    )
    assert read_entire_dataset(dataset) == s3_dataset.data


def write_local_dataset(path: Path, num_files: int = 5, rows_per_file: int = 1000) -> pyarrow.Table:
    tables = []
    for i in range(num_files):
        table = pyarrow.table({"id": range(i * rows_per_file, (i + 1) * rows_per_file), "file": [i] * rows_per_file})
        pyarrow.parquet.write_table(table, path / f"part-{i:02}.parquet", row_group_size=rows_per_file // 4)
        tables.append(table)
    return pyarrow.concat_tables(tables)


@pytest.mark.parametrize("read_ahead_batches", [0, 1, 4])
@pytest.mark.parametrize("prefetch_files", [0, 1, 2, 10])
def test_local_prefetch_and_read_ahead_keep_the_order(
    tmp_path: Path, prefetch_files: int, read_ahead_batches: int
) -> None:
    """Files decoded ahead on other threads still come out in order, batch by batch."""
    expected = write_local_dataset(tmp_path)
    dataset = ParquetDataset(tmp_path, prefetch_files=prefetch_files, read_ahead_batches=read_ahead_batches)
    batches = list(dataset.read_row_batches(batch_size=100))
    assert [batch.num_rows for batch in batches] == [100] * 50
    assert pyarrow.Table.from_batches(batches).equals(expected)


def test_local_iteration_can_stop_early(tmp_path: Path) -> None:
    """Dropping an iterator whose files are still being decoded ahead neither hangs nor leaks."""
    write_local_dataset(tmp_path, num_files=8, rows_per_file=10_000)
    for _ in range(20):
        iterator = ParquetDataset(tmp_path, read_ahead_batches=2).read_row_batches(batch_size=10)
        assert next(iter(iterator)).num_rows == 10
        del iterator


def test_local_iteration_reports_a_broken_file_in_order(tmp_path: Path) -> None:
    """An error in a file decoded ahead surfaces when iteration reaches that file, not before."""
    write_local_dataset(tmp_path, num_files=3)
    broken = tmp_path / "part-01.parquet"
    data = broken.read_bytes()
    # Corrupt the column data but keep the footer, so that the file opens and fails to decode.
    broken.write_bytes(b"PAR1" + b"\xff" * (len(data) // 2 - 4) + data[len(data) // 2 :])
    rows = 0
    with pytest.raises(ValueError, match="Parquet"):
        for batch in ParquetDataset(tmp_path).read_row_batches(batch_size=100):
            rows += batch.num_rows
    assert rows == 1000


@requires_strace
@pytest.mark.io_syscalls
@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=10,
            num_rows_per_row_group=1,
            num_rows_per_file=1,
            columns={
                "A": ParquetColumnRequestParams(
                    pyarrow_type=pyarrow.string(),
                    num_scalar_length=8 * 1024**2,
                    true_random=False,
                ),
            },
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_read_dataset_io(
    parquet_data_request: ParquetDataRequest,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    path, data, params = parquet_data_request

    # The helper script must live outside the traced directory. For a multi-file dataset the
    # fixture returns `tmp_path` itself, so a helper written there would sit inside the dataset and
    # the path filter would count Python reading its own script as dataset IO.
    helper_script = tmp_path_factory.mktemp("read_helper") / "read_helper.py"
    helper_script.write_text(
        textwrap.dedent(
            f"""
        from disco.parquet import ParquetDataset

        dataset = ParquetDataset(source={repr(str(path))})
        record_batches = list(dataset.read_row_batches())
        assert sum(batch.num_rows for batch in record_batches) == {params.num_rows}
        """
        )
    )

    # `-f`: the file is decoded, and so read, on a background thread.
    io_stats = trace_io_syscalls(helper_script, path, additional_args=["-f"])
    dataset_bytes = sum(file.stat().st_size for file in path.glob("*.parquet"))

    # Every count below is IO on the dataset directory or the parquet files in it, and is close to
    # the floor for 10 files: one `openat`, one `statx` for the length, N positioned reads and one
    # `close` each. There is no `lseek` and no descriptor duplication, because every range is served
    # by a positioned read from one shared descriptor. The `fcntl` calls are CPython's, one per
    # descriptor the extension opens. The positioned reads are at their floor thanks to the built-in
    # read-ahead for structural reads; with none they were 450.
    assert io_stats.events == {
        IOEvent.PREAD64: 60,
        IOEvent.CLOSE: 11,
        IOEvent.FCNTL: 10,
        # One per file for its length, plus two for the directory. No `statx` to revalidate the
        # listing against the directory mtime, because caches are load-once.
        IOEvent.STATX: 12,
        IOEvent.OPENAT: 11,
        IOEvent.FSTAT: 1,
        IOEvent.GETDENTS64: 2,
    }

    # Byte volume, not just syscall count: reading a dataset must transfer it about once. Serving
    # ranges out of an over-large buffer used to read the payload twice (2.0x) and ask the kernel
    # for twelve times the data at a 16 MiB buffer.
    assert io_stats.total_bytes_transferred() <= dataset_bytes * 1.05
    assert io_stats.total_bytes_requested() <= dataset_bytes * 1.10


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            metadata_filename="special_metadata_location.parquet",
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_set_metadata_sidecar_file_invalidates_cached_file_list(
    parquet_data_request: ParquetDataRequest,
) -> None:
    """Changing the sidecar changes which files count as dataset members.

    The cached file listing is filtered by the sidecar name, so it has to be dropped alongside the
    cached metadata. Nothing else would recompute it: the listing is read once and never
    revalidated against the filesystem.
    """
    path, _, _ = parquet_data_request
    sidecar = Path("special_metadata_location.parquet")
    assert (path / sidecar).exists()

    dataset = ParquetDataset(source=path)
    # Populate the file-list cache while the sidecar still counts as a plain data file.
    files_before = dataset.files
    assert str(sidecar) in files_before

    dataset.metadata_sidecar_file = str(sidecar)

    assert str(sidecar) not in dataset.files
    assert dataset.num_files == len(files_before) - 1


@pytest.mark.parametrize("dirname", ["weird[name]", "weird[name", "star*name"])
def test_sidecar_lookup_with_glob_metacharacters_in_path(tmp_path: Path, dirname: str) -> None:
    """The dataset path and sidecar name were spliced into a glob pattern unescaped.

    Two distinct failures came out of that. An unbalanced `[` made `glob` return a pattern error
    that was `expect`ed on, so the call panicked. A *balanced* `[...]` or a `*` parsed fine but was
    then interpreted, so a sidecar that really existed was not found under its literal path.
    """
    dataset_dir = tmp_path / dirname
    dataset_dir.mkdir()
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    collected: list[Any] = []
    pyarrow.parquet.write_table(
        pyarrow.table({"A": [1, 2, 3]}, schema=schema),
        where=dataset_dir / "part-0.parquet",
        metadata_collector=collected,
    )
    collected[0].set_file_path("part-0.parquet")
    pyarrow.parquet.write_metadata(schema, str(dataset_dir / "_metadata"), metadata_collector=collected)

    dataset = ParquetDataset(source=dataset_dir, metadata_sidecar_file=True)
    assert dataset.metadata().num_rows == 3
    assert read_entire_dataset(dataset) == [{"A": 1}, {"A": 2}, {"A": 3}]


@pytest.mark.parametrize(
    "parquet_data_request",
    [ParquetDataRequestParams(num_rows=10, num_rows_per_row_group=5, num_rows_per_file=5)],
    indirect=["parquet_data_request"],
)
def test_unknown_column_name_raises(parquet_data_request: ParquetDataRequest) -> None:
    """A column the files do not have used to yield batches silently missing it."""
    path, _, _ = parquet_data_request

    dataset = ParquetDataset(source=path)
    with pytest.raises(KeyError, match="Could not find column 'nope'"):
        list(dataset.read_row_batches(column_names=["nope"]))

    file = ParquetFile(Path(dataset.source) / dataset.files[0])
    with pytest.raises(KeyError, match="Could not find column 'nope'"):
        list(file.read_row_batches(column_names=["nope"]))

    # A real column still works, and a mix of real and unknown still raises.
    assert list(dataset.read_row_batches(column_names=["A"]))
    with pytest.raises(KeyError, match="Could not find column 'nope'"):
        list(dataset.read_row_batches(column_names=["A", "nope"]))


def test_max_concurrent_io_ops_zero_raises(tmp_path: Path) -> None:
    """Zero permits would make every footer read wait forever, so reject it up front."""
    with pytest.raises(ValueError, match="'max_concurrent_io_ops' must be at least 1"):
        ParquetDataset(source=tmp_path, max_concurrent_io_ops=0)


def test_sidecar_exclusion_matches_whole_filename(tmp_path: Path) -> None:
    """The sidecar filter compared a substring of the whole path, so a data file whose name merely
    ended with the sidecar name was wrongly excluded from the dataset."""
    tmp_path.mkdir(exist_ok=True, parents=True)
    schema = pyarrow.schema([pyarrow.field("A", type=pyarrow.int64())])
    table = pyarrow.table({"A": [1, 2, 3]}, schema=schema)
    # `data_metadata.parquet` ends with the sidecar name `_metadata.parquet` as a string, but is a
    # different file.
    pyarrow.parquet.write_table(table, where=tmp_path / "data_metadata.parquet")
    pyarrow.parquet.write_table(table, where=tmp_path / "part-0.parquet")

    dataset = ParquetDataset(source=tmp_path, metadata_sidecar_file="_metadata.parquet")
    assert sorted(dataset.files) == ["data_metadata.parquet", "part-0.parquet"]
