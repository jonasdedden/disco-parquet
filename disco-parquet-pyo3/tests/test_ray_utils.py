from __future__ import annotations

import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from ray.data.datasource import SaveMode

from disco.parquet import ParquetDataset
from disco.parquet.ray_utils import rename_sharded_files, repartition_dataset
from disco.parquet.utils import div_ceil
from tests.conftest import ParquetColumnRequestParams, ParquetDataRequest, ParquetDataRequestParams


def _dataset_table(dataset_path: Path) -> pa.Table:
    ds = ParquetDataset(dataset_path)
    return pa.concat_tables(pq.read_table(f) for f in ds.files)


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=2_000,
            num_rows_per_file=500,
            num_rows_per_row_group=100,
            subdir=Path("input"),
            columns={
                "idx": ParquetColumnRequestParams(idx=True, pyarrow_type=pa.uint64()),
                "A": ParquetColumnRequestParams(true_random=True, metadata={b"tag": b"hello"}),
            },
        ),
    ],
    indirect=["parquet_data_request"],
)
@pytest.mark.parametrize(
    "target_rows_per_file, target_rows_per_row_group",
    [
        (30, 10),
        (30, 13),
        (31, 10),
        (500, 99),
        (500, 100),
        (500, 101),
        (499, 100),
        (500, 100),
        (501, 100),
        (503, 107),
        (999, 45),
        (1000, 300),
        (1234, 567),
    ],
)
@pytest.mark.parametrize("preserve_row_order", [True, False])
def test_repartition(
    tmp_path: Path,
    parquet_data_request: ParquetDataRequest,
    preserve_row_order: bool,
    target_rows_per_file: int,
    target_rows_per_row_group: int,
) -> None:
    input_dir, _, params = parquet_data_request
    output_dir = tmp_path / "output"

    repartition_dataset(
        input_dir,
        output_dir,
        target_rows_per_file=target_rows_per_file,
        target_rows_per_row_group=target_rows_per_row_group,
        preserve_row_order=preserve_row_order,
    )

    repartitioned_dataset = ParquetDataset(output_dir)
    file_infos = repartitioned_dataset.gather_parquet_file_info()
    # Test whether there is an expected amount of files given 'target_rows_per_file'
    expected_num_files = div_ceil(params.num_rows, target_rows_per_file)
    expected_idx_length = len(str(expected_num_files))
    assert len(file_infos) == expected_num_files
    assert all(
        Path(file_info.path).name == f"part-{idx + 1:0{expected_idx_length}d}-of-{expected_num_files}.parquet"
        for idx, file_info in enumerate(file_infos)
    )

    actual_num_rows_in_files = []
    for file_info in file_infos:
        actual_num_rows_in_file = sum(file_info.num_rows_per_row_group)
        actual_num_rows_in_files.append(actual_num_rows_in_file)
        expected_num_row_groups = div_ceil(actual_num_rows_in_file, target_rows_per_row_group)
        assert file_info.num_row_groups == expected_num_row_groups
        assert all(rg_size == target_rows_per_row_group for rg_size in file_info.num_rows_per_row_group[:-1])
        assert file_info.num_rows_per_row_group[-1] <= target_rows_per_row_group
    if not preserve_row_order:
        # When preserve_row_order=False, only one of the files may have rows < target_rows_per_file
        # But it is not necessarily the very last one, hence sort.
        actual_num_rows_in_files.sort(reverse=True)
    assert all(file_size == target_rows_per_file for file_size in actual_num_rows_in_files[:-1])
    assert actual_num_rows_in_files[-1] <= target_rows_per_file

    # Verify that all rows are preserved, including the ordering.
    output_table = _dataset_table(output_dir)
    if not preserve_row_order:
        output_table = output_table.sort_by([("idx", "ascending")])
    assert output_table.equals(_dataset_table(input_dir), check_metadata=True)


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=6,
            num_rows_per_row_group=3,
            num_rows_per_file=3,
            subdir=Path("input"),
            columns={
                "str_val": ParquetColumnRequestParams(
                    pyarrow_type=pa.string(),
                    true_random=True,
                    metadata={b"description": b"user name"},
                ),
                "int_val": ParquetColumnRequestParams(pyarrow_type=pa.int64(), true_random=True),
                "binary_val": ParquetColumnRequestParams(
                    pyarrow_type=pa.binary(),
                    num_scalar_length=4,
                    true_random=True,
                ),
                "large_str_val": ParquetColumnRequestParams(pyarrow_type=pa.large_string(), true_random=True),
                "large_binary_val": ParquetColumnRequestParams(
                    pyarrow_type=pa.large_binary(),
                    num_scalar_length=4,
                    true_random=True,
                ),
                "list_val": ParquetColumnRequestParams(
                    pyarrow_type=pa.list_(pa.string()),
                    num_list_items=3,
                    true_random=True,
                ),
            },
            file_metadata={b"dataset_version": b"1.0", b"source": b"test"},
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_repartition_preserves_schema(
    parquet_data_request: ParquetDataRequest,
    tmp_path: Path,
) -> None:
    input_dir = parquet_data_request.final_path
    output_dir = tmp_path / "output"

    repartition_dataset(input_dir, output_dir, target_rows_per_file=1, target_rows_per_row_group=1)

    input_schema = pq.read_schema(next(iter(ParquetDataset(input_dir).files)))
    for f in ParquetDataset(output_dir).files:
        assert pq.read_schema(f).equals(input_schema, check_metadata=True)


def test_repartition_output_exists_raises(tmp_path: Path) -> None:
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    output_dir = tmp_path / "output"
    output_dir.mkdir()

    with pytest.raises(FileExistsError, match="Output path already exists"):
        repartition_dataset(input_dir, output_dir)


@pytest.mark.parametrize(
    "parquet_data_request",
    [
        ParquetDataRequestParams(
            num_rows=24,
            num_rows_per_row_group=3,
            num_rows_per_file=12,
            subdir=Path("input"),
            columns={"A": ParquetColumnRequestParams(true_random=True)},
        ),
    ],
    indirect=["parquet_data_request"],
)
def test_repartition_output_exists_with_overwrite(
    parquet_data_request: ParquetDataRequest,
    tmp_path: Path,
) -> None:
    input_dir, _, params = parquet_data_request
    output_dir = tmp_path / "output"
    shutil.copytree(input_dir, output_dir)
    assert ParquetDataset(output_dir).metadata().row_groups[0].num_rows == 3

    target_rows_per_row_group = 4
    repartition_dataset(
        input_dir,
        output_dir,
        target_rows_per_file=8,
        target_rows_per_row_group=target_rows_per_row_group,
        write_parquet_options={"mode": SaveMode.OVERWRITE},
    )

    output = ParquetDataset(output_dir)
    assert output.metadata().num_rows == params.num_rows
    for rg in output.metadata().row_groups:
        assert rg.num_rows == target_rows_per_row_group


def test_repartition_empty_input_raises(tmp_path: Path) -> None:
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    output_dir = tmp_path / "output"

    with pytest.raises(FileNotFoundError):
        repartition_dataset(input_dir, output_dir)


def test_rename_sharded_files(tmp_path: Path) -> None:
    table = pa.table({"col": [1, 2, 3]})
    for name in ("z_chunk.parquet", "a_chunk.parquet", "m_chunk.parquet"):
        pq.write_table(table, tmp_path / name)

    rename_sharded_files(tmp_path)

    assert sorted(f.name for f in tmp_path.iterdir()) == [
        "part-1-of-3.parquet",
        "part-2-of-3.parquet",
        "part-3-of-3.parquet",
    ]


def test_rename_sharded_files_collision_raises(tmp_path: Path) -> None:
    table = pa.table({"col": [1]})
    pq.write_table(table, tmp_path / "input.parquet")
    # Pre-create the target name so the rename collides
    pq.write_table(table, tmp_path / "part-1-of-2.parquet")

    with pytest.raises(FileExistsError):
        rename_sharded_files(tmp_path)


@pytest.mark.parametrize(
    "input_path",
    [
        Path(__file__).parent,
        Path(__file__).parent.as_posix(),
        "s3://foo/bar",
    ],
)
def test_repartition_same_input_and_output_disallowed(input_path: Path | str) -> None:
    with pytest.raises(ValueError, match="Output path cannot be the same as input path"):
        repartition_dataset(input_path, input_path)
