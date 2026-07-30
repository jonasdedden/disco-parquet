import itertools
import logging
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
    repartition_dataset,
)
from disco.parquet.utils import div_ceil
from tests.conftest import (
    DEFAULT_METADATA_FILENAME,
    ParquetColumnRequestParams,
    ParquetDataRequest,
    ParquetDataRequestParams,
    S3DatasetFixture,
    s3_config,
)
from tests.testutils import IOEvent, requires_strace, trace_io_syscalls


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
    schema = ParquetFile(dataset.files[0]).metadata().schema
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
    assert dataset.files == [first_file]
    assert read_entire_dataset(dataset) == [{"A": 1}, {"A": 2}, {"A": 3}]
    assert dataset.approx_num_rows(None) == 3

    table = pyarrow.Table.from_pydict({"A": [4, 5, 6]})
    second_file = dataset_dir / "part-2.parquet"
    pyarrow.parquet.write_table(table, second_file)

    # The existing instance still reports its snapshot.
    assert dataset.num_files == 1
    assert dataset.files == [first_file]
    assert read_entire_dataset(dataset) == [{"A": 1}, {"A": 2}, {"A": 3}]
    assert dataset.approx_num_rows(None) == 3

    # A fresh instance sees both files.
    reopened = ParquetDataset(source=dataset_dir)
    assert reopened.num_files == 2
    assert reopened.files == [first_file, second_file]
    assert read_entire_dataset(reopened) == [{"A": 1}, {"A": 2}, {"A": 3}, {"A": 4}, {"A": 5}, {"A": 6}]
    assert reopened.approx_num_rows(None) == 6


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
    assert dataset.files == [first_file, second_file]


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
def test_gather_parquet_file_info_from_default_sidecar_metadata_file(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request
    assert (path / "_metadata").exists()
    file_info_objects = list(ParquetDataset(source=path, metadata_sidecar_file=True).gather_parquet_file_info())
    num_rows, row_group_size = params.num_rows, params.num_rows_per_row_group
    num_full_row_groups, remainder_rowgroup_size = divmod(num_rows, row_group_size)
    expected_total_num_row_groups = num_full_row_groups + bool(remainder_rowgroup_size)
    assert expected_total_num_row_groups == sum([rg.num_row_groups for rg in file_info_objects])
    all_row_group_sizes = list(itertools.chain.from_iterable(rg.num_rows_per_row_group for rg in file_info_objects))
    assert expected_total_num_row_groups == len(all_row_group_sizes)
    assert num_rows == sum(all_row_group_sizes)
    # Assert that parquet file info objects are ordered by filename
    actual_paths_ordered = [file_info.path for file_info in file_info_objects]
    assert actual_paths_ordered == sorted(actual_paths_ordered)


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
def test_gather_parquet_file_info_from_explicit_sidecar_metadata_file(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request
    assert (path / "special_metadata_location.parquet").exists()
    file_info_objects = list(
        ParquetDataset(
            source=path, metadata_sidecar_file="special_metadata_location.parquet"
        ).gather_parquet_file_info()
    )

    num_rows, row_group_size = params.num_rows, params.num_rows_per_row_group
    num_full_row_groups, remainder_rowgroup_size = divmod(num_rows, row_group_size)
    expected_total_num_row_groups = num_full_row_groups + bool(remainder_rowgroup_size)
    assert expected_total_num_row_groups == sum([rg.num_row_groups for rg in file_info_objects])
    all_row_group_sizes = list(itertools.chain.from_iterable(rg.num_rows_per_row_group for rg in file_info_objects))
    assert expected_total_num_row_groups == len(all_row_group_sizes)
    assert num_rows == sum(all_row_group_sizes)
    # Assert that parquet file info objects are ordered by filename
    actual_paths_ordered = [file_info.path for file_info in file_info_objects]
    assert actual_paths_ordered == sorted(actual_paths_ordered)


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
def test_gather_parquet_file_info_without_sidecar_metadata_file(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request

    directory_path = path if path.is_dir() else path.parent

    num_rows, row_group_size = params.num_rows, params.num_rows_per_row_group
    num_full_row_groups, remainder_rowgroup_size = divmod(num_rows, row_group_size)
    file_info_objects = list(ParquetDataset(source=directory_path).gather_parquet_file_info())
    expected_total_num_row_groups = num_full_row_groups + bool(remainder_rowgroup_size)
    assert all([rg.path.is_relative_to(path) for rg in file_info_objects])
    assert expected_total_num_row_groups == sum([rg.num_row_groups for rg in file_info_objects])
    all_row_group_sizes = list(itertools.chain.from_iterable(rg.num_rows_per_row_group for rg in file_info_objects))
    assert expected_total_num_row_groups == len(all_row_group_sizes)
    assert num_rows == sum(all_row_group_sizes)
    # Assert that parquet file info objects are ordered by filename
    actual_paths_ordered = [file_info.path for file_info in file_info_objects]
    assert actual_paths_ordered == sorted(actual_paths_ordered)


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
def test_gather_parquet_file_info__missing_sidecar_metadata_file__raises(
    parquet_data_request: ParquetDataRequest,
) -> None:
    path, data, params = parquet_data_request

    directory_path = path if path.is_dir() else path.parent

    num_rows, row_group_size = params.num_rows, params.num_rows_per_row_group
    num_max_size_rowgroups, remainder_rowgroup_size = divmod(num_rows, row_group_size)

    with pytest.raises(ValueError):
        ParquetDataset(source=directory_path, metadata_sidecar_file=True).gather_parquet_file_info()


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=1_000_000,
            num_rows_per_row_group=1_000,
            num_rows_per_file=2_000,
        ),
    ],
    indirect=["parquet_data_request"],
)
@pytest.mark.parametrize("num_footers", [1, 10, 30, 50, 100, None])
def test_approx_num_rows(parquet_data_request: ParquetDataRequest, num_footers: int) -> None:
    path, data, params = parquet_data_request

    directory_path = path if path.is_dir() else path.parent

    num_rows = params.num_rows

    assert ParquetDataset(source=directory_path).approx_num_rows(num_footers=num_footers) == num_rows


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=5_000,
            num_rows_per_row_group=200,
            num_rows_per_file=500,
            columns={
                "list_str_i32_i32": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pyarrow.list_(pyarrow.string()),
                ),
                "list_str_i64_i32": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pyarrow.large_list(pyarrow.string()),
                ),
                "list_str_i32_i64": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pyarrow.list_(pyarrow.large_string()),
                ),
                "list_str_i64_i64": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pyarrow.large_list(pyarrow.large_string()),
                ),
            },
        ),
        ParquetDataRequestParams(
            num_rows=5_000,
            num_rows_per_row_group=200,
            num_rows_per_file=500,
            columns={
                "list_bytes_i32_i32": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pyarrow.list_(pyarrow.binary()),
                ),
                "list_bytes_i64_i32": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pyarrow.large_list(pyarrow.binary()),
                ),
                "list_bytes_i32_i64": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pyarrow.list_(pyarrow.large_binary()),
                ),
                "list_bytes_i64_i64": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pyarrow.large_list(pyarrow.large_binary()),
                ),
            },
        ),
        ParquetDataRequestParams(
            num_rows=5_000,
            num_rows_per_row_group=200,
            num_rows_per_file=500,
            columns={
                "list_int_i32": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pyarrow.list_(pyarrow.int64()),
                ),
                "list_int_i64": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pyarrow.list_(pyarrow.int64()),
                ),
            },
        ),
    ],
    indirect=["parquet_data_request"],
)
@pytest.mark.parametrize(
    "extrapolate_num_rows",
    [
        3,
        27,
        845,
        1534,
        None,
    ],
)
def test_statistics(parquet_data_request: ParquetDataRequest, extrapolate_num_rows: int) -> None:
    path, data, params = parquet_data_request
    assert isinstance(params, ParquetDataRequestParams)

    directory_path = path if path.is_dir() else path.parent

    base_column = next(iter(parquet_data_request.params.columns.keys()))

    count_chars = "str" in base_column
    count_bytes = "bytes" in base_column or "str" in base_column

    num_rows, num_scalar_length, num_list_items = (
        params.num_rows,
        params.columns[base_column].num_scalar_length,
        params.columns[base_column].num_list_items,
    )

    parquet_dataset = ParquetDataset(source=directory_path)
    statistics = parquet_dataset.column_statistics(
        [base_column],
        count_chars=count_chars,
        count_bytes=count_bytes,
        num_rows=extrapolate_num_rows,
        extrapolate=False,
    )[base_column]

    if not count_chars:
        with pytest.raises(TypeError):
            parquet_dataset.column_statistics([base_column], count_lines=False, count_bytes=False, count_chars=True)

    if not count_bytes:
        with pytest.raises(TypeError):
            parquet_dataset.column_statistics([base_column], count_lines=False, count_bytes=True, count_chars=False)

    # Test whether statistics are sensible in itself
    assert statistics.num_lines == statistics.num_rows * num_list_items
    if count_bytes:
        assert statistics.num_bytes
        assert statistics.num_bytes == statistics.num_rows * num_list_items * num_scalar_length
    if count_chars:
        assert statistics.num_chars
        assert statistics.num_chars == statistics.num_rows * num_list_items * num_scalar_length

    # Test whether raw statistics can be used to extrapolate
    extrapolation_factor = num_rows / statistics.num_rows

    assert statistics.num_rows * extrapolation_factor == num_rows
    assert statistics.num_lines * extrapolation_factor == num_rows * num_list_items
    if count_bytes:
        assert statistics.num_bytes
        assert statistics.num_bytes * extrapolation_factor == num_rows * num_list_items * num_scalar_length
    if count_chars:
        assert statistics.num_chars
        assert statistics.num_chars * extrapolation_factor == num_rows * num_list_items * num_scalar_length

    # Test whether getting statistics of a single column at a time are equal to the base statistics
    for column in params.columns:
        assert (
            parquet_dataset.column_statistics(
                column_names=[column],
                num_rows=extrapolate_num_rows,
                count_chars=count_chars,
                count_bytes=count_bytes,
                extrapolate=False,
            )[column]
            == statistics
        )

    # Test whether getting statistics of all columns at once also works
    assert parquet_dataset.column_statistics(
        column_names=list(params.columns.keys()),
        num_rows=extrapolate_num_rows,
        count_chars=count_chars,
        count_bytes=count_bytes,
        extrapolate=False,
    ) == {column: statistics for column in params.columns}

    # Test whether builtin extrapolation features yields expected result
    statistics = parquet_dataset.column_statistics(
        [base_column],
        count_chars=count_chars,
        count_bytes=count_bytes,
        num_rows=extrapolate_num_rows,
        extrapolate=True,
    )[base_column]

    assert statistics.num_rows == num_rows
    assert statistics.num_lines == num_rows * num_list_items
    if count_bytes:
        assert statistics.num_bytes
        assert statistics.num_bytes == num_rows * num_list_items * num_scalar_length
    if count_chars:
        assert statistics.num_chars
        assert statistics.num_chars == num_rows * num_list_items * num_scalar_length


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


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=10,
            num_rows_per_file=100,
            columns={
                "idx": ParquetColumnRequestParams(idx=True, pyarrow_type=pyarrow.uint64()),
                "A": ParquetColumnRequestParams(true_random=True, metadata={b"column_foo": b"column_bar"}),
            },
            file_metadata={b"file_foo": b"file_bar"},
        ),
    ],
    indirect=["parquet_data_request"],
)
@pytest.mark.parametrize(
    "target_rows_per_file, target_rows_per_row_group",
    [
        (0, 10),
        (10, 0),
        (1, 10),
        (100, 10),
        (532, 65),
        (1000, 10),
        (1000, 85),
        (1000, 100),
        (1536, 295),
        (5282, 392),
        (10000, 572),
        (10000, 1000),
    ],
)
def test_repartition(
    parquet_data_request: ParquetDataRequest,
    tmp_path: Path,
    target_rows_per_file: int,
    target_rows_per_row_group: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    path, data, params = parquet_data_request
    assert isinstance(params, ParquetDataRequestParams)

    directory_path = path if path.is_dir() else path.parent
    original_dataset = ParquetDataset(source=directory_path)
    original_data = list(
        itertools.chain.from_iterable(batch.to_pylist() for batch in original_dataset.read_row_batches())
    )

    new_path = tmp_path / "repartitioned"

    if target_rows_per_file <= 0 or target_rows_per_row_group <= 0 or target_rows_per_file < target_rows_per_row_group:
        with pytest.raises(ValueError):
            repartition_dataset(
                original_dataset,
                new_path,
                target_rows_per_row_group=target_rows_per_row_group,
                target_rows_per_file=target_rows_per_file,
            )
        return

    with caplog.at_level(logging.INFO):
        repartition_dataset(
            original_dataset,
            new_path,
            target_rows_per_row_group=target_rows_per_row_group,
            target_rows_per_file=target_rows_per_file,
            schema=original_dataset.metadata().schema,
        )

    repartitioned_dataset = ParquetDataset(source=new_path)
    assert (
        list(itertools.chain.from_iterable(batch.to_pylist() for batch in repartitioned_dataset.read_row_batches()))
        == original_data
    )

    file_infos = repartitioned_dataset.gather_parquet_file_info()
    # Test whether there is an expected amount of files given 'target_rows_per_file'
    expected_num_files = div_ceil(params.num_rows, target_rows_per_file)
    expected_idx_length = len(str(expected_num_files))
    assert len(file_infos) == expected_num_files
    assert all(
        Path(file_info.path).name == f"part-{idx + 1:0{expected_idx_length}d}-of-{expected_num_files}.parquet"
        for idx, file_info in enumerate(file_infos)
    )
    assert re.search(
        rf"Repartitioning \d{{1,3}}\.\d{{2}}% complete \(\d+ / {params.num_rows} rows and \d+ / {expected_num_files} files written\)",
        caplog.text,
    )
    assert re.search(
        rf"\({params.num_rows} rows across {expected_num_files} files will be written\)",
        caplog.text,
    )

    # Test whether file- and column-level metadata is preserved
    schema = ParquetFile(file_infos[0].path).metadata().schema
    assert schema.metadata == params.file_metadata
    assert schema.field("A").metadata == params.columns["A"].metadata

    # Test whether there are an expected amount of row groups per file
    # given 'target_rows_per_row_group' and 'target_rows_per_file', at least in all files besides the last one
    expected_num_row_groups_per_file = div_ceil(target_rows_per_file, target_rows_per_row_group)
    assert all(file_info.num_row_groups == expected_num_row_groups_per_file for file_info in file_infos[:-1])
    # The last file is allowed to have fewer than expected row groups
    assert file_infos[-1].num_row_groups <= expected_num_row_groups_per_file

    for file_info in file_infos:
        # Test whether all row groups have the expected number of rows given 'target_rows_per_row_group'
        assert all(
            row_group_size == target_rows_per_row_group for row_group_size in file_info.num_rows_per_row_group[:-1]
        )
        # The last row group is allowed to have fewer than expected rows
        assert file_info.num_rows_per_row_group[-1] <= target_rows_per_row_group


def test_repartition_empty_dataset(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    source = tmp_path / "repartition-source"
    source.mkdir()
    schema = pyarrow.schema(
        (("A", pyarrow.string()),),
    )
    pyarrow.parquet.ParquetWriter(source / "0_out.parquet", schema=schema).close()
    sink = tmp_path / "repartitioned"
    sink.mkdir()
    with caplog.at_level(logging.INFO):
        repartition_dataset(ParquetDataset(source=source), sink, target_rows_per_row_group=1, target_rows_per_file=1)
    assert re.search(
        r"The input dataset at \"[^\\]+\" seems to be empty. There is no way to infer which compression shall be used. "
        r"Will write an empty output dataset with no compression.",
        caplog.text,
    )
    assert re.search(
        r"\(0 rows across 1 files will be written\)",
        caplog.text,
    )
    new_dataset = ParquetDataset(source=sink)
    assert read_entire_dataset(new_dataset) == []
    assert new_dataset.num_files == 1
    assert new_dataset.files == [Path(sink / "part-1-of-1.parquet")]
    assert ParquetFile(new_dataset.files[0]).metadata().schema == schema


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
@pytest.mark.parametrize("approximate_from_num_files", [None, 1, 5, 10, 20])
def test_metadata(parquet_data_request: ParquetDataRequest, approximate_from_num_files: int | None) -> None:
    path, _, params = parquet_data_request

    directory_path = path if path.is_dir() else path.parent
    actual_metadata = ParquetDataset(source=directory_path).metadata(max_files=approximate_from_num_files)
    expected_schema = pyarrow.schema(
        [
            pyarrow.field(name, column_request.pyarrow_type, metadata=column_request.metadata)
            for name, column_request in params.columns.items()
        ]
    )
    expected_total_num_files = params.num_rows / params.num_rows_per_file

    assert actual_metadata.created_by
    assert actual_metadata.created_by.startswith(f"parquet-cpp-arrow version {pyarrow.cpp_version}")
    assert actual_metadata.num_rows == params.num_rows
    assert actual_metadata.num_row_groups == params.num_rows / params.num_rows_per_row_group
    assert actual_metadata.memory_size == pytest.approx(367680, rel=1e-1)
    assert actual_metadata.schema == expected_schema
    total_num_row_groups = params.num_rows / params.num_rows_per_row_group
    row_groups_per_file = total_num_row_groups / expected_total_num_files
    assert len(actual_metadata.row_groups) == row_groups_per_file * (
        approximate_from_num_files or expected_total_num_files
    )
    assert actual_metadata.column_compression
    assert set(actual_metadata.column_compression.keys()) == set(params.columns.keys())
    pyarrow_to_rust_compression = {"NONE": "uncompressed"}
    for col_path, compression in actual_metadata.column_compression.items():
        assert compression == pyarrow_to_rust_compression.get(
            params.columns[col_path].compression, params.columns[col_path].compression.lower()
        )

    assert actual_metadata.approximated_with_num_files == approximate_from_num_files or expected_total_num_files
    assert actual_metadata.total_num_files == expected_total_num_files
    assert actual_metadata.additional_schemas == []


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
    expected_total_num_files = params.num_rows / params.num_rows_per_file

    assert actual_metadata.created_by
    assert actual_metadata.created_by.startswith(f"parquet-cpp-arrow version {pyarrow.cpp_version}")
    assert actual_metadata.num_rows == params.num_rows
    assert actual_metadata.num_row_groups == params.num_rows / params.num_rows_per_row_group
    assert actual_metadata.memory_size == pytest.approx(320064, rel=1e-1)
    assert actual_metadata.schema == expected_schema
    assert actual_metadata.column_compression
    assert set(actual_metadata.column_compression.keys()) == set(params.columns.keys())
    pyarrow_to_rust_compression = {"NONE": "uncompressed"}
    for col_path, compression in actual_metadata.column_compression.items():
        assert compression == pyarrow_to_rust_compression.get(
            params.columns[col_path].compression, params.columns[col_path].compression.lower()
        )
    # The metadata sidecar file should always have exactly accurate numbers
    assert len(actual_metadata.row_groups) == params.num_rows / params.num_rows_per_row_group
    assert actual_metadata.approximated_with_num_files == expected_total_num_files
    assert actual_metadata.total_num_files == expected_total_num_files


def test_metadata_is_cached_per_instance(tmp_path: Path) -> None:
    """Metadata is computed once per (instance, max_files) and then reused.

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
    assert metadata.total_num_files == 1
    assert len(metadata.row_groups) == 1
    assert metadata.num_rows == 3

    table = pyarrow.Table.from_pydict({"A": [4, 5, 6]})
    pyarrow.parquet.write_table(table, dataset_dir / "part-2.parquet")

    metadata = dataset.metadata()
    assert metadata.total_num_files == 1
    assert len(metadata.row_groups) == 1
    assert metadata.num_rows == 3

    metadata = ParquetDataset(source=dataset_dir).metadata()
    assert metadata.total_num_files == 2
    assert len(metadata.row_groups) == 2
    assert metadata.num_rows == 6


def test_parquet_file_info_follows_the_cached_snapshot(tmp_path: Path) -> None:
    dataset_dir = tmp_path / "dataset"
    dataset_dir.mkdir()

    table = pyarrow.Table.from_pydict({"A": [1, 2, 3]})
    first_file = dataset_dir / "part-1.parquet"
    pyarrow.parquet.write_table(table, first_file)

    dataset = ParquetDataset(source=dataset_dir)
    file_infos = dataset.gather_parquet_file_info()
    assert len(file_infos) == 1
    assert file_infos[0].num_row_groups == 1
    assert file_infos[0].num_rows_per_row_group == [3]

    table = pyarrow.Table.from_pydict({"A": [4, 5, 6]})
    pyarrow.parquet.write_table(table, dataset_dir / "part-2.parquet")

    assert len(dataset.gather_parquet_file_info()) == 1

    file_infos = ParquetDataset(source=dataset_dir).gather_parquet_file_info()
    assert len(file_infos) == 2
    for file_info in file_infos:
        assert file_info.num_row_groups == 1
        assert file_info.num_rows_per_row_group == [3]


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
        dataset.gather_parquet_file_info()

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
        dataset.gather_parquet_file_info()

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


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        # 10 files with 20 row groups
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=500,
            num_rows_per_file=1_000,
            columns={
                "idx": ParquetColumnRequestParams(idx=True, pyarrow_type=pyarrow.uint64()),
                "A": ParquetColumnRequestParams(true_random=True, metadata={b"column_foo": b"column_bar"}),
            },
            file_metadata={b"file_foo": b"file_bar"},
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_repartition_exclude_files(parquet_data_request: ParquetDataRequest, tmp_path: Path) -> None:
    path, _, params = parquet_data_request
    target_rows_per_file = 5_000
    target_rows_per_row_group = 1_000

    directory_path = path if path.is_dir() else path.parent
    original_dataset = ParquetDataset(source=directory_path)
    original_data = list(
        itertools.chain.from_iterable(batch.to_pylist() for batch in original_dataset.read_row_batches())
    )

    # Create an empty file which will break repartitioning if it is not skipped
    file_path_to_skip = path / "part-11-of-11.parquet"
    file_path_to_skip.touch()

    dataset_excluding_files = ParquetDataset(
        source=directory_path,
        exclude_files=[file_path_to_skip],  # Exclude the empty file
    )
    new_path = tmp_path / "repartitioned"
    repartition_dataset(
        dataset_excluding_files,
        new_path,
        target_rows_per_row_group=target_rows_per_row_group,
        target_rows_per_file=target_rows_per_file,
    )

    repartitioned_dataset = ParquetDataset(source=new_path)
    assert (
        list(itertools.chain.from_iterable(batch.to_pylist() for batch in repartitioned_dataset.read_row_batches()))
        == original_data
    )

    file_infos = repartitioned_dataset.gather_parquet_file_info()
    # Test whether there is an expected amount of files given 'target_rows_per_file'
    expected_num_files = div_ceil(params.num_rows, target_rows_per_file)
    expected_idx_length = len(str(expected_num_files))
    assert len(file_infos) == expected_num_files
    assert all(
        Path(file_info.path).name == f"part-{idx + 1:0{expected_idx_length}d}-of-{expected_num_files}.parquet"
        for idx, file_info in enumerate(file_infos)
    )

    # Test whether file- and column-level metadata is preserved
    schema = ParquetFile(file_infos[0].path).metadata().schema
    assert schema.metadata == params.file_metadata
    assert schema.field("A").metadata == params.columns["A"].metadata

    # Test whether there are an expected amount of row groups per file
    # given 'target_rows_per_row_group' and 'target_rows_per_file', at least in all files besides the last one
    expected_num_row_groups_per_file = div_ceil(target_rows_per_file, target_rows_per_row_group)
    assert all(file_info.num_row_groups == expected_num_row_groups_per_file for file_info in file_infos[:-1])
    # The last file is allowed to have fewer than expected row groups
    assert file_infos[-1].num_row_groups <= expected_num_row_groups_per_file

    for file_info in file_infos:
        # Test whether all row groups have the expected number of rows given 'target_rows_per_row_group'
        assert all(
            row_group_size == target_rows_per_row_group for row_group_size in file_info.num_rows_per_row_group[:-1]
        )
        # The last row group is allowed to have fewer than expected rows
        assert file_info.num_rows_per_row_group[-1] <= target_rows_per_row_group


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
    assert metadata.total_num_files == 2
    assert len(metadata.row_groups) == 2
    assert metadata.num_rows == 6

    file_list = dataset.files
    assert set(file_list) == set([first_file, second_file])

    time.sleep(0.01)

    dataset.exclude_files = [second_file]  # Exclude a file
    metadata = dataset.metadata()
    assert metadata.total_num_files == 1
    assert len(metadata.row_groups) == 1
    assert metadata.num_rows == 3
    file_list = dataset.files
    assert set(file_list) == set([first_file])

    dataset.exclude_files = None  # Include all files again
    metadata = dataset.metadata()
    assert metadata.total_num_files == 2


def test_parquet_file_info_recalculated_after_file_excluded(tmp_path: Path) -> None:
    dataset_dir = tmp_path / "dataset"
    dataset_dir.mkdir()

    first_table = pyarrow.Table.from_pydict({"A": [1, 2, 3]})
    first_file = dataset_dir / "part-1.parquet"
    pyarrow.parquet.write_table(first_table, first_file)
    second_table = pyarrow.Table.from_pydict({"A": [1, 2, 3]})
    second_file = dataset_dir / "part-2.parquet"
    pyarrow.parquet.write_table(second_table, second_file)

    dataset = ParquetDataset(source=dataset_dir)
    file_infos = dataset.gather_parquet_file_info()
    assert len(file_infos) == 2
    for file_info in file_infos:
        assert file_info.num_row_groups == 1
        assert file_info.num_rows_per_row_group == [3]

    time.sleep(0.01)

    dataset.exclude_files = [second_file]  # Exclude a file
    file_infos = dataset.gather_parquet_file_info()
    assert len(file_infos) == 1
    assert file_infos[0].path == first_file

    dataset.exclude_files = None  # Include all files again
    file_infos = dataset.gather_parquet_file_info()
    assert len(file_infos) == 2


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

    # Write 2 files with each schema, to test that each unique schema appears only once in additional_schemas
    pyarrow.parquet.write_table(pyarrow.table(data, schema=first_schema), where=tmp_path / "part-0.parquet")
    pyarrow.parquet.write_table(pyarrow.table(data, schema=first_schema), where=tmp_path / "part-1.parquet")
    pyarrow.parquet.write_table(pyarrow.table(data, schema=second_schema), where=tmp_path / "part-2.parquet")
    pyarrow.parquet.write_table(pyarrow.table(data, schema=second_schema), where=tmp_path / "part-3.parquet")

    actual_metadata = ParquetDataset(source=tmp_path).metadata()

    # The primary schema comes from the alphanumerically first file (`part-0.parquet`), not from
    # whichever concurrent footer read happened to finish first, so this is stable across runs.
    assert actual_metadata.schema == first_schema
    assert actual_metadata.additional_schemas == [second_schema]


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
        assert actual_metadata.additional_schemas == [second_schema]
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
    assert metadata.total_num_files == 1
    assert metadata.num_row_groups == 1
    assert dataset.approx_num_rows() == 1
    statistics = dataset.column_statistics(["A"])["A"]
    assert statistics.num_rows == 1
    assert statistics.num_lines == 1
    assert statistics.num_chars == 1
    assert statistics.num_bytes == 1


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
    dataset = ParquetDataset.from_s3(s3_config(s3_dataset), s3_dataset.prefix)
    actual = read_entire_dataset(dataset)
    assert actual == s3_dataset.data


def test_parquet_dataset_from_s3_metadata(s3_dataset: S3DatasetFixture) -> None:
    dataset = ParquetDataset.from_s3(s3_config(s3_dataset), s3_dataset.prefix)
    meta = dataset.metadata()
    assert meta.num_rows == len(s3_dataset.data)
    assert meta.num_row_groups == 2  # 2 files, 1 row group each
    assert meta.schema.names == ["idx", "value"]
    assert meta.total_num_files == 2


def test_parquet_dataset_from_s3_metadata_cached(s3_dataset_mutable: S3DatasetFixture) -> None:
    """metadata() should return stale cached data even after a new file is added to the bucket."""
    dataset = ParquetDataset.from_s3(s3_config(s3_dataset_mutable), s3_dataset_mutable.prefix)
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
        assert meta2.total_num_files == meta1.total_num_files
    finally:
        s3.delete_object(Bucket=s3_dataset_mutable.bucket, Key=extra_key)


def test_parquet_dataset_from_s3_metadata_sidecar(s3_dataset: S3DatasetFixture) -> None:
    """Using a sidecar _metadata key should return accurate metadata without scanning footers."""
    dataset = ParquetDataset.from_s3(
        s3_config(s3_dataset),
        s3_dataset.prefix,
        metadata_sidecar_key=s3_dataset.sidecar_key,
    )
    meta = dataset.metadata()
    assert meta.num_rows == len(s3_dataset.data)
    assert meta.num_row_groups == 2
    # With a sidecar, approximated_with_num_files should equal total_num_files
    assert meta.approximated_with_num_files == meta.total_num_files


def test_parquet_dataset_from_s3_num_files(s3_dataset: S3DatasetFixture) -> None:
    dataset = ParquetDataset.from_s3(s3_config(s3_dataset), s3_dataset.prefix)
    assert dataset.num_files == 2


def test_parquet_dataset_from_s3_exclude_keys(s3_dataset: S3DatasetFixture) -> None:
    first_key = f"{s3_dataset.prefix}part-01-of-02.parquet"
    dataset = ParquetDataset.from_s3(s3_config(s3_dataset), s3_dataset.prefix, exclude_keys=[first_key])
    assert dataset.num_files == 1
    actual = read_entire_dataset(dataset)
    # Only the second half of the data should be present
    assert actual == s3_dataset.data[50:]


@pytest.mark.parametrize("prefetch_files", [0, 1, 2, 10])
def test_parquet_dataset_from_s3_prefetch_files_correct_data(s3_dataset: S3DatasetFixture, prefetch_files: int) -> None:
    """prefetch_files values (including > num_files) should all yield the same rows."""
    dataset = ParquetDataset.from_s3(s3_config(s3_dataset), s3_dataset.prefix, prefetch_files=prefetch_files)
    assert read_entire_dataset(dataset) == s3_dataset.data


@pytest.mark.parametrize("read_ahead_batches", [0, 1, 4, 16])
def test_parquet_dataset_from_s3_read_ahead_batches_correct_data(
    s3_dataset: S3DatasetFixture, read_ahead_batches: int
) -> None:
    """read_ahead_batches values (including 0, which clamps to 1) should all yield the same rows."""
    dataset = ParquetDataset.from_s3(s3_config(s3_dataset), s3_dataset.prefix, read_ahead_batches=read_ahead_batches)
    assert read_entire_dataset(dataset) == s3_dataset.data


@requires_strace
@pytest.mark.file_buffering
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
# Read-ahead only has to absorb the small structural reads — the bulk column data is fetched
# exactly by `get_bytes` — so it reaches its floor of 60 positioned reads at a mere 32 B and buys
# nothing above that. These sizes cover the whole range in which the number moves; larger ones were
# removed because each cost a full dataset read to demonstrate that nothing changes. That read-ahead
# above `MAX_READ_AHEAD` is clamped rather than honoured is asserted in
# `fileutils::tests::read_ahead_is_clamped_to_the_useful_maximum`, which needs no IO at all.
@pytest.mark.parametrize(
    "file_buffer_size,expected_pread_syscalls",
    [
        (None, 450),
        (1, 450),
        (4, 150),
        (16, 80),
        (32, 60),
    ],
)
def test_read_dataset_with_io_buffering(
    parquet_data_request: ParquetDataRequest,
    tmp_path_factory: pytest.TempPathFactory,
    file_buffer_size: int,
    expected_pread_syscalls: int,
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

        dataset = ParquetDataset(source={repr(str(path))}, file_buffer_size={file_buffer_size})
        record_batches = list(dataset.read_row_batches())
        assert sum(batch.num_rows for batch in record_batches) == {params.num_rows}
        """
        )
    )

    io_stats = trace_io_syscalls(helper_script, path)
    dataset_bytes = sum(file.stat().st_size for file in path.glob("*.parquet"))

    # Every count below is IO on the dataset directory or the parquet files in it, and is close to
    # the floor for 10 files: one `openat`, one `statx` for the length, N positioned reads and one
    # `close` each. There is no `lseek` and no descriptor duplication, because every range is served
    # by a positioned read from one shared descriptor. The `fcntl` calls are CPython's, one per
    # descriptor the extension opens.
    assert io_stats.events == {
        IOEvent.PREAD64: expected_pread_syscalls,
        IOEvent.CLOSE: 11,
        IOEvent.FCNTL: 10,
        # One per file for its length, plus two for the directory. No `statx` to revalidate the
        # listing against the directory mtime, because caches are load-once.
        IOEvent.STATX: 12,
        IOEvent.OPENAT: 11,
        IOEvent.FSTAT: 1,
        IOEvent.GETDENTS64: 2,
    }

    # Byte volume, not just syscall count: reading a dataset must transfer it about once, whatever
    # the read-ahead is set to. Serving ranges out of an over-large buffer used to read the payload
    # twice (2.0x) and ask the kernel for twelve times the data at a 16 MiB buffer.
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
    files_before = [file_path.relative_to(path) for file_path in dataset.files]
    assert sidecar in files_before

    dataset.metadata_sidecar_file = str(sidecar)

    assert sidecar not in [file_path.relative_to(path) for file_path in dataset.files]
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
    [ParquetDataRequestParams(num_rows=100, num_rows_per_row_group=10, num_rows_per_file=50)],
    indirect=["parquet_data_request"],
)
def test_repartition_with_zero_logging_frequency(parquet_data_request: ParquetDataRequest) -> None:
    """`logging_frequency=0` reached a `% frequency`, panicking on division by zero. It now means
    "disabled", the same as `None`."""
    path, data, _ = parquet_data_request
    output_dir = path.parent / "repartitioned"

    repartition_dataset(
        ParquetDataset(source=path),
        output_dir,
        target_rows_per_row_group=10,
        target_rows_per_file=50,
        logging_frequency=0,
    )

    assert read_entire_dataset(ParquetDataset(source=output_dir)) == data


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

    file = ParquetFile(dataset.files[0])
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
    assert sorted(p.name for p in dataset.files) == ["data_metadata.parquet", "part-0.parquet"]
