import itertools
import re
import textwrap
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pyarrow
import pytest

from disco.parquet import (
    ParquetFile,
    ParquetFileInfo,
    ParquetFileWriter,
    ParquetMetadata,
    RowGroupMetadata,
    RowSelection,
    RowSelector,
)
from tests.conftest import (
    ParquetColumnRequestParams,
    ParquetDataRequest,
    ParquetDataRequestParams,
    S3DatasetFixture,
    s3_config,
)
from tests.testutils import IOEvent, requires_strace, trace_io_syscalls


def test_init_with_invalid_path_raises() -> None:
    invalid_path = Path("/no/data/here/")
    with pytest.raises(
        FileNotFoundError,
        match=re.escape(f"Failed to query metadata of file `{invalid_path}`: No such file or directory (os error 2)"),
    ):
        ParquetFile(source=invalid_path)


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=500,
            num_rows_per_row_group=300,
            num_rows_per_file=300,
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_init_with_directory_path_raises(parquet_data_request: ParquetDataRequest) -> None:
    directory_path, data, params = parquet_data_request
    with pytest.raises(
        ValueError,
        match=f"Path {directory_path} is not a valid single parquet file",
    ):
        ParquetFile(source=directory_path)


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=1,
            num_rows_per_row_group=1_000,
        ),
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10_000,
        ),
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=10_000,
        ),
    ],
    indirect=["parquet_data_request"],
)
@pytest.mark.parametrize(
    "batch_size",
    [1, 12, 123, 1234],
)
def test_read_row_batches(parquet_data_request: ParquetDataRequest, batch_size: int) -> None:
    path, data, params = parquet_data_request
    row_group_batches = list(ParquetFile(source=path).read_row_batches(batch_size=batch_size))

    num_batches, overflow = divmod(params.num_rows, batch_size)

    assert len(row_group_batches) == params.num_rows // batch_size + bool(overflow)

    for i, batch in enumerate(row_group_batches):
        if i < num_batches:
            assert len(batch) == batch_size
        else:
            assert len(batch) == overflow

        assert batch.to_pylist() == data[i * batch_size : (i + 1) * batch_size]


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=1,
            num_rows_per_row_group=1_000,
        ),
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10_000,
        ),
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=10_000,
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_read_row_group(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request

    row_group_size = params.num_rows_per_row_group
    num_max_size_rowgroups, remainder_rowgroup_size = divmod(params.num_rows, row_group_size)

    row_group_idx = max(num_max_size_rowgroups - 1, 0)
    row_group = ParquetFile(source=path).read_row_group(row_group_idx)
    assert row_group.to_pylist() == data[row_group_idx * row_group_size : (row_group_idx + 1) * row_group_size]


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=1,
            num_rows_per_row_group=10_000,
        ),
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=20,
        ),
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=5_000,
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_gather_parquet_file_info(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request
    parquet_file_info = list(ParquetFile(source=path).gather_parquet_file_info())

    num_max_size_rowgroups, remainder_rowgroup_size = divmod(params.num_rows, params.num_rows_per_row_group)
    assert 1 == len(parquet_file_info)
    assert num_max_size_rowgroups + bool(remainder_rowgroup_size) == parquet_file_info[0].num_row_groups
    assert path == parquet_file_info[0].path


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=1,
            num_rows_per_row_group=10_000,
            columns={
                "A": ParquetColumnRequestParams(metadata={b"foo": b"bar"}),
                "B": ParquetColumnRequestParams(metadata={b"fizz": b"buzz"}),
            },
            file_metadata={b"field": b"value"},
        ),
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=20,
            columns={
                "C": ParquetColumnRequestParams(metadata={b"foo": b"bar"}),
                "D": ParquetColumnRequestParams(metadata={b"fizz": b"buzz"}),
            },
            file_metadata={b"field": b"value"},
        ),
        ParquetDataRequestParams(
            num_rows=10_000,
            num_rows_per_row_group=5_000,
            columns={
                "A": ParquetColumnRequestParams(metadata={b"A": b"A"}, compression="BROTLI"),
                "B": ParquetColumnRequestParams(metadata={b"B": b"B"}, compression="ZSTD"),
                "C": ParquetColumnRequestParams(metadata={b"C": b"C"}, compression="LZ4"),
                "D": ParquetColumnRequestParams(metadata={b"D": b"D"}, compression="GZIP"),
                "E": ParquetColumnRequestParams(metadata={b"E": b"E"}, compression="SNAPPY"),
                "F": ParquetColumnRequestParams(metadata={b"F": b"F"}, compression="NONE"),
            },
            file_metadata={b"field": b"value"},
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_metadata(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request
    file = ParquetFile(source=path)

    num_rows = params.num_rows

    num_max_size_rowgroups, remainder_rowgroup_size = divmod(num_rows, params.num_rows_per_row_group)
    num_row_groups = num_max_size_rowgroups + bool(remainder_rowgroup_size)

    metadata: ParquetMetadata = file.metadata()
    assert metadata.num_rows == num_rows
    assert metadata.num_row_groups == num_row_groups
    row_groups: list[RowGroupMetadata] = metadata.row_groups
    assert len(row_groups) == num_row_groups
    schema: pyarrow.Schema = metadata.schema
    assert schema.names == list(params.columns.keys())

    assert params.file_metadata

    for column_name in schema.names:
        assert schema.field(column_name).metadata == params.columns[column_name].metadata
    assert schema.metadata == params.file_metadata
    assert metadata.created_by
    assert metadata.created_by.startswith(f"parquet-cpp-arrow version {pyarrow.cpp_version}")
    assert metadata.column_compression
    assert len(metadata.column_compression) == len(params.columns)
    pyarrow_to_rust_compression = {"NONE": "uncompressed"}
    for col_path, compression in metadata.column_compression.items():
        assert compression == pyarrow_to_rust_compression.get(
            params.columns[col_path].compression, params.columns[col_path].compression.lower()
        )
    assert metadata.approximated_with_num_files == 1
    assert metadata.total_num_files == 1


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
    file = ParquetFile(source=path)

    for column_name in params.columns:
        row_batches = itertools.chain.from_iterable(
            batch.to_pylist() for batch in file.read_row_batches(column_names=[column_name])
        )
        assert list(row_batches) == [{column_name: datapoint[column_name]} for datapoint in data]


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=5_000,
            num_rows_per_row_group=200,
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

    base_column = next(iter(parquet_data_request.params.columns.keys()))

    num_rows, num_scalar_length, num_list_items = (
        params.num_rows,
        params.columns[base_column].num_scalar_length,
        params.columns[base_column].num_list_items,
    )

    parquet_dataset = ParquetFile(source=path)

    # Test whether builtin extrapolation features yields expected result
    statistics = parquet_dataset.column_statistics(
        [base_column],
        num_rows=extrapolate_num_rows,
        extrapolate=True,
    )[base_column]

    assert statistics.num_rows == num_rows
    assert statistics.num_lines == num_rows * num_list_items
    assert statistics.num_bytes
    assert statistics.num_bytes == num_rows * num_list_items * num_scalar_length
    assert statistics.num_chars
    assert statistics.num_chars == num_rows * num_list_items * num_scalar_length


def test_empty_file_info(tmp_path: Path) -> None:
    path = tmp_path / "test.parquet"
    schema = pyarrow.schema([])

    with ParquetFileWriter(path, schema):
        pass

    parquet_file = ParquetFile(source=path)
    assert parquet_file.gather_parquet_file_info()[0] == ParquetFileInfo(
        path=path, num_row_groups=0, num_rows_per_row_group=[]
    )


def consume(reader: Iterable[pyarrow.RecordBatch]) -> list[int]:
    return list(itertools.chain.from_iterable(batch.to_pydict()["idx"] for batch in reader))


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=100,
            columns={
                "idx": ParquetColumnRequestParams(idx=True, pyarrow_type=pyarrow.uint64()),
            },
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_row_selector(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request
    file = ParquetFile(source=path)
    num_rows = params.num_rows

    assert consume(
        file.read_row_batches(row_selection=RowSelection.from_selectors([RowSelector.skip(5), RowSelector.select(10)]))
    ) == list(range(5, 15))
    assert consume(
        file.read_row_batches(
            row_selection=RowSelection.from_selectors(
                [RowSelector.select(5), RowSelector.skip(10), RowSelector.select(5)]
            )
        )
    ) == list(range(5)) + list(range(15, 20))
    assert consume(file.read_row_batches(row_selection=file.head(5))) == list(range(5))
    assert consume(file.read_row_batches(row_selection=file.tail(5))) == list(range(95, 100))
    assert consume(file.read_row_batches(row_selection=RowSelection.union(file.head(5), file.tail(5)))) == list(
        range(5)
    ) + list(range(95, 100))
    assert consume(file.read_row_batches(row_selection=RowSelection.range(0, 10))) == list(range(0, 10))
    assert consume(file.read_row_batches(row_selection=RowSelection.range(0, 10, 3))) == list(range(0, 10, 3))
    assert consume(file.read_row_batches(row_selection=RowSelection.range(40, 60))) == list(range(40, 60))
    assert consume(
        file.read_row_batches(row_selection=RowSelection.union(RowSelection.range(0, 30), RowSelection.range(40, 60)))
    ) == list(range(0, 30)) + list(range(40, 60))
    assert consume(file.read_row_batches(row_selection=RowSelection.from_indices([1, 4, 59, 98]))) == [1, 4, 59, 98]
    assert consume(
        file.read_row_batches(row_selection=RowSelection.union(file.head(2), RowSelection.from_indices([78, 80])))
    ) == [0, 1, 78, 80]
    assert consume(
        file.read_row_batches(
            row_selection=RowSelection.intersection(
                # xxx10xxx20xxx30xxx40xxx50xxx60---70---80---90---100
                # ---10---20---30---40xxx50xxx60xxx70xxx80xxx90xxx100
                # =>
                # ---10---20---30---40xxx50xxx60---70---80---90---100
                file.head(60),
                file.tail(60),
            )
        )
    ) == list(range(40, 60))
    assert consume(
        file.read_row_batches(
            row_selection=RowSelection.intersection(
                # ---10xxx20xxx30xxx40xxx50xxx60xxx70xxx80xxx90---100
                # xxx10xxx20---30---40---50---60---70---80xxx90xxx100
                # =>
                # ---10xxx20---30---40---50---60---70---80xxx90---100
                RowSelection.from_selectors([RowSelector.skip(10), RowSelector.select(80), RowSelector.skip(10)]),
                RowSelection.from_selectors([RowSelector.select(20), RowSelector.skip(60), RowSelector.select(20)]),
            )
        )
    ) == list(range(10, 20)) + list(range(80, 90))

    # One huge `select` or `skip` that go beyond the file boundary seem to just get truncated and don't fail:
    assert (
        consume(file.read_row_batches(row_selection=RowSelection.from_selectors([RowSelector.skip(num_rows + 50)])))
        == []
    )
    assert consume(
        file.read_row_batches(row_selection=RowSelection.from_selectors([RowSelector.select(num_rows + 50)]))
    ) == [d["idx"] for d in data]
    assert consume(file.read_row_batches(row_selection=RowSelection.range(0, num_rows + 50))) == [
        d["idx"] for d in data
    ]
    # But reading beyond the file boundary with alternating `select` and `skip` errors:
    with pytest.raises(ValueError, match=r"insufficient rows read from array reader - expected 149, got 100"):
        consume(file.read_row_batches(row_selection=RowSelection.range(0, num_rows + 50, 2)))
    with pytest.raises(ValueError, match=r"Parquet error: failed to skip rows"):
        consume(
            file.read_row_batches(
                row_selection=RowSelection.from_selectors(
                    [RowSelector.select(num_rows), RowSelector.skip(1), RowSelector.select(1)]
                )
            )
        )
    with pytest.raises(ValueError, match=r"Parquet error: failed to skip rows"):
        consume(file.read_row_batches(row_selection=RowSelection.from_indices([num_rows + 1])))


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=100,
            columns={
                "idx": ParquetColumnRequestParams(idx=True, pyarrow_type=pyarrow.uint64()),
            },
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_row_selector_with_row_group(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request
    file = ParquetFile(source=path)
    num_rows_per_row_group = params.num_rows_per_row_group
    num_row_groups = params.num_rows // params.num_rows_per_row_group

    indices = [0, 3, 6]
    for row_group_id in range(num_row_groups):
        # When selecting a single row group, the row selection indices are understood
        # relative to the *start* of the row group
        #
        # Row indices: (| ^= row group boundary)
        # 0 1 2 3... 6 7 8 9 | 10 11 12 13 ... 16 17 18 19 | 20 ...
        # With row selection (0, 3, 6) in row group 1 (second row group):
        # Read indices:
        # .................... 10 ..... 13 ... 16
        assert consume(
            file.read_row_batches(row_group_ids=[row_group_id], row_selection=RowSelection.from_indices(indices))
        ) == [idx + row_group_id * num_rows_per_row_group for idx in indices]
        assert file.read_row_group(row_group_id, row_selection=RowSelection.from_indices(indices)).to_pydict()[
            "idx"
        ] == [idx + row_group_id * num_rows_per_row_group for idx in indices]

        with pytest.raises(
            ValueError, match=r"Parquet error: insufficient rows read from array reader - expected 11, got 10"
        ):
            # Trying to read a row outside the row group selection will lead to an error
            assert consume(
                file.read_row_batches(
                    row_group_ids=[row_group_id],
                    row_selection=RowSelection.from_indices(indices + [num_rows_per_row_group]),
                )
            )

    indices = [0, 3, 6]
    for first_row_group_id in range(num_row_groups):
        for second_row_group_id in range(first_row_group_id + 1, num_row_groups):
            # When selecting *multiple* row groups, the row selection indices are understood
            # relative to the *start* of the first row group and spanning rows across the concatenation
            # of all selected row groups
            #
            # Row indices: (| ^= row group boundary)
            # 0 1 2 3 ... 6 7 8 9 | 10 11 12 13 ... 16 17 18 19 | 20 21 22 23 ... 26 27 28 29 | 30 ...
            # With row selection (0, 3, 6, 10, 13, 16) in row groups (0, 2) (first and third row group)
            # Read indices:
            # 0 ... 3 ... 6 ..................................... 20 ..... 23 ... 26
            assert consume(
                file.read_row_batches(
                    row_group_ids=[first_row_group_id, second_row_group_id],
                    row_selection=RowSelection.from_indices(
                        indices + [idx + num_rows_per_row_group for idx in indices]
                    ),
                )
            ) == [idx + first_row_group_id * num_rows_per_row_group for idx in indices] + [
                idx + second_row_group_id * num_rows_per_row_group for idx in indices
            ]

            # Reversing the row group ids will just lead to the result also having rows from
            # this reversed row group order
            assert consume(
                file.read_row_batches(
                    row_group_ids=[second_row_group_id, first_row_group_id],
                    row_selection=RowSelection.from_indices(
                        indices + [idx + num_rows_per_row_group for idx in indices]
                    ),
                )
            ) == [idx + second_row_group_id * num_rows_per_row_group for idx in indices] + [
                idx + first_row_group_id * num_rows_per_row_group for idx in indices
            ]

            with pytest.raises(
                ValueError, match=r"Parquet error: insufficient rows read from array reader - expected 21, got 20"
            ):
                # Again, trying to read a row outside the row group selection will lead to an error
                assert consume(
                    file.read_row_batches(
                        row_group_ids=[first_row_group_id, second_row_group_id],
                        row_selection=RowSelection.from_indices(
                            indices + [idx + num_rows_per_row_group for idx in indices] + [2 * num_rows_per_row_group]
                        ),
                    )
                )


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=100,
            num_rows_per_file=100,
            columns={
                "A": ParquetColumnRequestParams(),
                "B": ParquetColumnRequestParams(),
            },
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_read_row_group_as_table(parquet_data_request: ParquetDataRequest) -> None:
    path, data, params = parquet_data_request
    file = ParquetFile(source=path)

    # `read_row_group` is typed `RecordBatch | Table`, not overloaded on `table_batch_size`:
    # PyO3 introspection cannot express `@overload`. The `isinstance` assertion below is what
    # narrows it, so the annotation has to come off the assignment.
    record_batch = file.read_row_group(0, table_batch_size=None)
    assert isinstance(record_batch, pyarrow.RecordBatch)
    assert record_batch.num_rows == params.num_rows
    assert record_batch.to_pylist() == data

    table_batch_size = 20
    table = file.read_row_group(0, table_batch_size=table_batch_size)
    assert isinstance(table, pyarrow.Table)
    assert table.num_rows == params.num_rows
    assert table.to_pylist() == data
    batches = table.to_batches()
    assert len(batches) == params.num_rows // table_batch_size
    assert all(batch.num_rows == table_batch_size for batch in batches)
    assert list(itertools.chain.from_iterable(batch.to_pylist() for batch in batches)) == data


def test_parquet_file_from_s3_read_row_batches(
    s3_single_file: tuple[str, list[dict[str, Any]]], s3_dataset: S3DatasetFixture
) -> None:
    key, expected_data = s3_single_file
    pf = ParquetFile.from_s3(s3_config(s3_dataset), key)
    actual = list(itertools.chain.from_iterable(b.to_pylist() for b in pf.read_row_batches()))
    assert actual == expected_data


def test_parquet_file_from_s3_metadata(
    s3_single_file: tuple[str, list[dict[str, Any]]], s3_dataset: S3DatasetFixture
) -> None:
    key, expected_data = s3_single_file
    pf = ParquetFile.from_s3(s3_config(s3_dataset), key)
    meta = pf.metadata()
    assert meta.num_rows == len(expected_data)
    assert meta.num_row_groups == 1
    assert meta.schema.names == ["idx", "value"]


def test_parquet_file_from_s3_read_row_group(
    s3_single_file: tuple[str, list[dict[str, Any]]], s3_dataset: S3DatasetFixture
) -> None:
    key, expected_data = s3_single_file
    pf = ParquetFile.from_s3(s3_config(s3_dataset), key)
    batch = pf.read_row_group(0)
    assert batch.to_pylist() == expected_data


def test_parquet_file_from_s3_gather_file_info(
    s3_single_file: tuple[str, list[dict[str, Any]]], s3_dataset: S3DatasetFixture
) -> None:
    key, expected_data = s3_single_file
    pf = ParquetFile.from_s3(s3_config(s3_dataset), key)
    infos = pf.gather_parquet_file_info()
    assert len(infos) == 1
    assert infos[0].num_row_groups == 1
    assert infos[0].num_rows_per_row_group == [len(expected_data)]


@requires_strace
@pytest.mark.file_buffering
@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            # `num_rows <= num_rows_per_file`, so the fixture writes a single file — with one row
            # group per row, giving several ranges per file for the reader to fetch.
            num_rows=10,
            num_rows_per_row_group=1,
            num_rows_per_file=20,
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
# exactly by `get_bytes` — so it reaches its floor of 42 positioned reads at a mere 32 B and buys
# nothing above that. These sizes cover the whole range in which the number moves; larger ones were
# removed because each cost a full dataset read to demonstrate that nothing changes. That read-ahead
# above `MAX_READ_AHEAD` is clamped rather than honoured is asserted in
# `fileutils::tests::read_ahead_is_clamped_to_the_useful_maximum`, which needs no IO at all.
@pytest.mark.parametrize(
    "file_buffer_size,expected_pread_syscalls",
    [
        (None, 432),
        (1, 432),
        (4, 132),
        (16, 62),
        (32, 42),
    ],
)
def test_read_file_with_io_buffering(
    parquet_data_request: ParquetDataRequest,
    tmp_path_factory: pytest.TempPathFactory,
    file_buffer_size: int,
    expected_pread_syscalls: int,
) -> None:
    path, _, params = parquet_data_request

    # Outside the traced path, so that neither the helper's own reads nor the directory scans
    # CPython performs for imports (a script's directory goes on `sys.path`) are counted.
    helper_script = tmp_path_factory.mktemp("read_helper") / "read_helper.py"
    helper_script.write_text(
        textwrap.dedent(
            f"""
        from disco.parquet import ParquetFile

        file = ParquetFile({repr(str(path))}, file_buffer_size={file_buffer_size})
        record_batches = list(file.read_row_batches())
        assert sum(batch.num_rows for batch in record_batches) == {params.num_rows}
        """
        )
    )

    io_stats = trace_io_syscalls(helper_script, path)

    # One `openat`/`close` for the file, and two `statx`: one validating that the source is a file,
    # one for its length. Every byte range is served by a positioned read from that single
    # descriptor, so there is no `lseek` and no duplicated descriptor.
    assert io_stats.events == {
        IOEvent.PREAD64: expected_pread_syscalls,
        IOEvent.STATX: 2,
        IOEvent.OPENAT: 1,
        IOEvent.CLOSE: 1,
        IOEvent.FCNTL: 1,
    }

    # Reading a file must transfer it about once, whatever the read-ahead is set to.
    file_bytes = path.stat().st_size
    assert io_stats.total_bytes_transferred() <= file_bytes * 1.05
    assert io_stats.total_bytes_requested() <= file_bytes * 1.10
