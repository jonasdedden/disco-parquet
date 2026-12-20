"""`ParquetDatasetWriter(..., metadata_sidecar_file=...)`: writing the `_metadata` sidecar."""

from pathlib import Path
from typing import Any

import pyarrow
import pyarrow.dataset
import pyarrow.parquet
import pytest

from disco.parquet import ParquetDataset, ParquetDatasetWriter, ParquetMetadata

SCHEMA = pyarrow.schema(
    [pyarrow.field("A", pyarrow.int64()), pyarrow.field("B", pyarrow.string())],
    metadata={b"origin": b"sidecar-test"},
)


def make_batch(start: int, num_rows: int) -> pyarrow.RecordBatch:
    return pyarrow.RecordBatch.from_pydict(
        {"A": list(range(start, start + num_rows)), "B": [f"value-{i}" for i in range(start, start + num_rows)]},
        schema=SCHEMA,
    )


def write_dataset(
    directory: Path,
    batch_sizes: list[int],
    metadata_sidecar_file: bool | str,
    target_rows_per_row_group: int = 10,
    target_rows_per_file: int = 25,
) -> pyarrow.Table:
    """Write batches of the given sizes and return everything written as one table."""
    batches = []
    start = 0
    with ParquetDatasetWriter(
        directory,
        SCHEMA,
        target_rows_per_row_group=target_rows_per_row_group,
        target_rows_per_file=target_rows_per_file,
        metadata_sidecar_file=metadata_sidecar_file,
    ) as writer:
        for size in batch_sizes:
            batch = make_batch(start, size)
            writer.write_batch(batch)
            batches.append(batch)
            start += size
    return pyarrow.Table.from_batches(batches, schema=SCHEMA)


def metadata_summary(metadata: ParquetMetadata) -> dict[str, Any]:
    """Everything `ParquetMetadata` exposes, in a comparable form."""
    return {
        "num_rows": metadata.num_rows,
        "num_row_groups": metadata.num_row_groups,
        "schema": metadata.schema,
        "schema_metadata": metadata.schema.metadata,
        "column_compression": metadata.column_compression,
        "created_by": metadata.created_by,
        "version": metadata.version,
        "row_groups": [
            (rg.file_name, rg.num_rows, rg.total_byte_size, rg.file_offset, rg.ordinal) for rg in metadata.row_groups
        ],
    }


@pytest.mark.parametrize("metadata_sidecar_file, expected_name", [(True, "_metadata"), ("my_sidecar", "my_sidecar")])
def test_sidecar_matches_file_footers(tmp_path: Path, metadata_sidecar_file: bool | str, expected_name: str) -> None:
    # 63 rows at 25 per file and 10 per row group: three files with 3, 3 and 2 row groups.
    table = write_dataset(tmp_path, [7, 30, 1, 25], metadata_sidecar_file)
    sidecar = tmp_path / expected_name
    assert sidecar.is_file()

    from_footers = ParquetDataset(tmp_path)
    assert from_footers.files == ["part-1.parquet", "part-2.parquet", "part-3.parquet"]
    from_sidecar = ParquetDataset(tmp_path, metadata_sidecar_file=metadata_sidecar_file)
    # The sidecar is not itself a data file of the dataset.
    assert from_sidecar.files == from_footers.files

    expected = metadata_summary(from_footers.metadata())
    assert expected["num_rows"] == 63
    assert [rg[:2] for rg in expected["row_groups"]] == [
        ("part-1.parquet", 10),
        ("part-1.parquet", 10),
        ("part-1.parquet", 5),
        ("part-2.parquet", 10),
        ("part-2.parquet", 10),
        ("part-2.parquet", 5),
        ("part-3.parquet", 10),
        ("part-3.parquet", 3),
    ]
    assert metadata_summary(from_sidecar.metadata()) == expected
    read_back = pyarrow.Table.from_batches(list(from_sidecar.read_row_batches()), schema=SCHEMA)
    assert read_back == table


def test_sidecar_is_readable_by_pyarrow(tmp_path: Path) -> None:
    table = write_dataset(tmp_path, [7, 30, 1, 25], metadata_sidecar_file=True)
    sidecar = tmp_path / "_metadata"

    metadata = pyarrow.parquet.read_metadata(sidecar)
    assert metadata.num_rows == table.num_rows
    assert metadata.num_row_groups == 8
    assert metadata.schema.to_arrow_schema() == SCHEMA
    assert metadata.schema.to_arrow_schema().metadata == SCHEMA.metadata
    assert metadata.metadata is not None
    assert b"ARROW:schema" in metadata.metadata
    # Every column chunk of a row group points at the same part file.
    file_paths = []
    for i in range(metadata.num_row_groups):
        row_group = metadata.row_group(i)
        (file_path,) = {row_group.column(j).file_path for j in range(row_group.num_columns)}
        file_paths.append(file_path)
    assert file_paths == ["part-1.parquet"] * 3 + ["part-2.parquet"] * 3 + ["part-3.parquet"] * 2

    # The sidecar is footer-only: magic, no data, footer.
    raw = sidecar.read_bytes()
    assert raw[:4] == b"PAR1"
    assert raw[-4:] == b"PAR1"
    assert int.from_bytes(raw[-8:-4], "little") == len(raw) - 12

    # pyarrow's `_metadata`-based dataset factory plans and reads the whole dataset from it.
    dataset = pyarrow.dataset.parquet_dataset(str(sidecar))
    assert sorted(Path(f).name for f in dataset.files) == ["part-1.parquet", "part-2.parquet", "part-3.parquet"]
    assert dataset.to_table() == table


def test_sidecar_equals_pyarrow_written_sidecar(tmp_path: Path) -> None:
    """Our sidecar describes the same row groups as the one pyarrow builds from the same files."""
    write_dataset(tmp_path, [63], metadata_sidecar_file=True)
    collected = []
    for name in ["part-1.parquet", "part-2.parquet", "part-3.parquet"]:
        file_metadata = pyarrow.parquet.read_metadata(tmp_path / name)
        file_metadata.set_file_path(name)
        collected.append(file_metadata)
    pyarrow.parquet.write_metadata(SCHEMA, tmp_path / "_pyarrow_metadata", metadata_collector=collected)

    ours = pyarrow.parquet.read_metadata(tmp_path / "_metadata")
    theirs = pyarrow.parquet.read_metadata(tmp_path / "_pyarrow_metadata")
    assert ours.num_rows == theirs.num_rows
    assert ours.num_row_groups == theirs.num_row_groups
    assert ours.schema.equals(theirs.schema)
    for i in range(ours.num_row_groups):
        assert ours.row_group(i).to_dict() == theirs.row_group(i).to_dict()


def test_no_sidecar_by_default(tmp_path: Path) -> None:
    write_dataset(tmp_path, [30], metadata_sidecar_file=False)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["part-1.parquet", "part-2.parquet"]


def test_empty_dataset_sidecar(tmp_path: Path) -> None:
    """With no rows, the writer still emits one empty part file, and the sidecar describes it: the
    schema, and no row groups."""
    with ParquetDatasetWriter(tmp_path, SCHEMA, metadata_sidecar_file=True):
        pass
    assert sorted(p.name for p in tmp_path.iterdir()) == ["_metadata", "part-1.parquet"]

    metadata = pyarrow.parquet.read_metadata(tmp_path / "_metadata")
    assert metadata.num_rows == 0
    assert metadata.num_row_groups == 0
    assert metadata.schema.to_arrow_schema() == SCHEMA

    ours = ParquetDataset(tmp_path, metadata_sidecar_file=True).metadata()
    assert ours.num_rows == 0
    assert ours.row_groups == []
    assert ours.schema == SCHEMA
    assert ours.schema.metadata == SCHEMA.metadata

    assert pyarrow.dataset.parquet_dataset(str(tmp_path / "_metadata")).to_table().num_rows == 0


def test_failed_write_leaves_no_sidecar(tmp_path: Path) -> None:
    # The writer's column names, but other types: refused by arrow-rs mid-write.
    wrong_schema = pyarrow.schema([pyarrow.field(name, pyarrow.list_(pyarrow.int8())) for name in SCHEMA.names])
    wrong_batch = pyarrow.RecordBatch.from_pydict({name: [[1]] for name in SCHEMA.names}, schema=wrong_schema)
    with pytest.raises(Exception):  # noqa: B017, PT011 - whatever the write raises
        with ParquetDatasetWriter(tmp_path, SCHEMA, metadata_sidecar_file=True) as writer:
            writer.write_batch(make_batch(0, 5))
            writer.write_batch(wrong_batch)
    assert writer.is_closed()
    assert not (tmp_path / "_metadata").exists()


def test_sidecar_written_on_explicit_close_only_once(tmp_path: Path) -> None:
    writer = ParquetDatasetWriter(tmp_path, SCHEMA, metadata_sidecar_file=True)
    writer.write_batch(make_batch(0, 5))
    assert not (tmp_path / "_metadata").exists()
    writer.close()
    sidecar_bytes = (tmp_path / "_metadata").read_bytes()
    writer.close()
    assert (tmp_path / "_metadata").read_bytes() == sidecar_bytes


@pytest.mark.parametrize("name", ["", ".", "..", "sub/_metadata", "/abs/_metadata"])
def test_sidecar_name_must_be_a_plain_file_name(tmp_path: Path, name: str) -> None:
    with pytest.raises(ValueError, match="metadata_sidecar_file"):
        ParquetDatasetWriter(tmp_path, SCHEMA, metadata_sidecar_file=name)


@pytest.mark.parametrize("name", ["part-1.parquet", "_metadata.parquet", "_metadata.PARQUET"])
def test_sidecar_name_must_not_be_a_parquet_file(tmp_path: Path, name: str) -> None:
    """Readers not given the sidecar's name would list a `.parquet` sidecar as a data file, and a
    part file's name would overwrite it, so both are refused before anything is written."""
    with pytest.raises(ValueError, match="must not end in '.parquet'"):
        ParquetDatasetWriter(tmp_path, SCHEMA, metadata_sidecar_file=name)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("write_first", [True, False])
def test_exception_in_with_block_writes_no_sidecar(tmp_path: Path, write_first: bool) -> None:
    """The dataset is incomplete, so no sidecar may present it as complete. The rows written so
    far are kept in a finalised part, and no empty part is made up."""
    with (
        pytest.raises(RuntimeError, match="boom"),
        ParquetDatasetWriter(tmp_path, SCHEMA, metadata_sidecar_file=True) as writer,
    ):
        if write_first:
            writer.write_batch(make_batch(0, 5))
        raise RuntimeError("boom")
    expected = ["part-1.parquet"] if write_first else []
    assert sorted(p.name for p in tmp_path.iterdir()) == expected
    if write_first:
        assert pyarrow.parquet.read_table(tmp_path / "part-1.parquet").num_rows == 5
