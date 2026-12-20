"""Writing to object stores by URL with `ParquetFileWriter` and `ParquetDatasetWriter`."""

import io
import os
from pathlib import Path
from typing import Any

import boto3
import pyarrow
import pyarrow.fs
import pyarrow.parquet
import pytest

from disco.parquet import ParquetDataset, ParquetDatasetWriter, ParquetFile, ParquetFileWriter
from tests.conftest import S3DatasetFixture, s3_options, s3_url

SCHEMA = pyarrow.schema([pyarrow.field("idx", pyarrow.int64()), pyarrow.field("value", pyarrow.string())])

# Above `object_store`'s 10 MiB `BufWriter` capacity, so the upload is a multipart one, with more
# than one part. The payload is random, so neither encoding nor compression shrinks it.
LARGE_SCHEMA = pyarrow.schema([pyarrow.field("idx", pyarrow.int64()), pyarrow.field("blob", pyarrow.binary())])
LARGE_NUM_ROWS = 3_000
LARGE_VALUE_SIZE = 8 * 1024


def batch(start: int, num_rows: int) -> pyarrow.RecordBatch:
    return pyarrow.RecordBatch.from_pydict(
        {"idx": list(range(start, start + num_rows)), "value": [f"val-{i}" for i in range(start, start + num_rows)]},
        schema=SCHEMA,
    )


def wrong_types_batch() -> pyarrow.RecordBatch:
    """`LARGE_SCHEMA`'s column names with other types, which arrow-rs refuses mid-write."""
    return pyarrow.RecordBatch.from_pydict({"idx": ["x"], "blob": ["y"]})


def large_batch() -> pyarrow.RecordBatch:
    return pyarrow.RecordBatch.from_pydict(
        {
            "idx": list(range(LARGE_NUM_ROWS)),
            "blob": [os.urandom(LARGE_VALUE_SIZE) for _ in range(LARGE_NUM_ROWS)],
        },
        schema=LARGE_SCHEMA,
    )


def s3_client(fixture: S3DatasetFixture) -> Any:
    return boto3.client(
        "s3",
        region_name=fixture.region,
        endpoint_url=fixture.endpoint_url,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )


def pyarrow_s3(fixture: S3DatasetFixture) -> pyarrow.fs.S3FileSystem:
    return pyarrow.fs.S3FileSystem(
        access_key="test",
        secret_key="test",
        region=fixture.region,
        endpoint_override=fixture.endpoint_url,
        scheme="http",
    )


def keys(fixture: S3DatasetFixture, prefix: str) -> list[str]:
    response = s3_client(fixture).list_objects_v2(Bucket=fixture.bucket, Prefix=prefix)
    return sorted(item["Key"] for item in response.get("Contents", []))


def pending_multipart_uploads(fixture: S3DatasetFixture, prefix: str) -> list[Any]:
    # moto keeps its state per process, not per server, so each test writes under its own prefix.
    response = s3_client(fixture).list_multipart_uploads(Bucket=fixture.bucket, Prefix=prefix)
    return list(response.get("Uploads", []))


def rows(reader: ParquetFile | ParquetDataset) -> list[dict[str, Any]]:
    return [row for record_batch in reader.read_row_batches() for row in record_batch.to_pylist()]


def test_storage_options_for_a_local_path_raise(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="only apply to a URL"):
        ParquetFileWriter(tmp_path / "x.parquet", SCHEMA, storage_options={"aws_region": "x"})
    with pytest.raises(ValueError, match="only apply to a URL"):
        ParquetDatasetWriter(tmp_path / "ds", SCHEMA, storage_options={"aws_region": "x"})


def test_file_writer_s3_round_trip(s3_dataset_mutable: S3DatasetFixture) -> None:
    fixture = s3_dataset_mutable
    key = "written/single.parquet"
    with ParquetFileWriter(
        f"s3://{fixture.bucket}/{key}", SCHEMA, storage_options=s3_options(fixture), target_rows_per_row_group=10
    ) as writer:
        writer.write_batch(batch(0, 25))
        writer.write_batch(batch(25, 25))
        # Nothing is visible before the upload is completed.
        assert keys(fixture, "written/") == []

    expected = batch(0, 50).to_pylist()
    assert keys(fixture, "written/") == [key]
    assert rows(ParquetFile(s3_url(fixture, key), storage_options=s3_options(fixture))) == expected
    table = pyarrow.parquet.read_table(f"{fixture.bucket}/{key}", filesystem=pyarrow_s3(fixture))
    assert table.to_pylist() == expected
    assert (
        pyarrow.parquet.ParquetFile(
            io.BytesIO(s3_client(fixture).get_object(Bucket=fixture.bucket, Key=key)["Body"].read())
        ).metadata.num_row_groups
        == 5
    )


def test_file_writer_s3_multipart(s3_dataset_mutable: S3DatasetFixture) -> None:
    fixture = s3_dataset_mutable
    key = "large/large.parquet"
    data = large_batch()
    with ParquetFileWriter(
        f"s3://{fixture.bucket}/{key}",
        LARGE_SCHEMA,
        storage_options=s3_options(fixture),
        compression=None,
        target_rows_per_row_group=500,
    ) as writer:
        writer.write_batch(data)

    head = s3_client(fixture).head_object(Bucket=fixture.bucket, Key=key, PartNumber=1)
    # Multipart objects report the number of parts they consist of.
    assert head["PartsCount"] > 1
    assert head["ContentLength"] >= 5 * 1024 * 1024
    assert not pending_multipart_uploads(fixture, "large/")
    table = pyarrow.parquet.read_table(f"{fixture.bucket}/{key}", filesystem=pyarrow_s3(fixture))
    assert table.equals(pyarrow.Table.from_batches([data]))


def test_file_writer_s3_aborts_on_exception(s3_dataset_mutable: S3DatasetFixture) -> None:
    """An exception inside the `with` block must not leave a partial object, nor uploaded parts."""
    fixture = s3_dataset_mutable
    key = "aborted/aborted.parquet"
    with (
        pytest.raises(RuntimeError, match="boom"),
        ParquetFileWriter(
            f"s3://{fixture.bucket}/{key}",
            LARGE_SCHEMA,
            storage_options=s3_options(fixture),
            compression=None,
            target_rows_per_row_group=500,
        ) as writer,
    ):
        writer.write_batch(large_batch())
        # A multipart upload is in progress by now.
        assert pending_multipart_uploads(fixture, "aborted/")
        raise RuntimeError("boom")

    assert writer.is_closed()
    assert keys(fixture, "aborted/") == []
    assert not pending_multipart_uploads(fixture, "aborted/")


def test_file_writer_s3_aborts_on_failed_write(s3_dataset_mutable: S3DatasetFixture) -> None:
    fixture = s3_dataset_mutable
    key = "failed/failed.parquet"
    writer = ParquetFileWriter(
        f"s3://{fixture.bucket}/{key}",
        LARGE_SCHEMA,
        storage_options=s3_options(fixture),
        compression=None,
        target_rows_per_row_group=500,
    )
    writer.write_batch(large_batch())
    with pytest.raises(ValueError):
        writer.write_batch(wrong_types_batch())
    writer.close()

    assert keys(fixture, "failed/") == []
    assert not pending_multipart_uploads(fixture, "failed/")


def test_file_writer_s3_dropped_without_close(s3_dataset_mutable: S3DatasetFixture) -> None:
    fixture = s3_dataset_mutable
    writer = ParquetFileWriter(
        f"s3://{fixture.bucket}/dropped/dropped.parquet",
        LARGE_SCHEMA,
        storage_options=s3_options(fixture),
        compression=None,
        target_rows_per_row_group=500,
    )
    writer.write_batch(large_batch())
    del writer

    assert keys(fixture, "dropped/") == []
    assert not pending_multipart_uploads(fixture, "dropped/")


def test_dataset_writer_s3_round_trip(s3_dataset_mutable: S3DatasetFixture) -> None:
    fixture = s3_dataset_mutable
    prefix = "written-dataset/"
    with ParquetDatasetWriter(
        f"s3://{fixture.bucket}/{prefix}",
        SCHEMA,
        storage_options=s3_options(fixture),
        target_rows_per_row_group=10,
        target_rows_per_file=40,
        num_expected_files=3,
    ) as writer:
        writer.write_batch(batch(0, 70))
        writer.write_batch(batch(70, 30))

    assert keys(fixture, prefix) == [f"{prefix}part-{i}-of-3.parquet" for i in range(1, 4)]
    expected = batch(0, 100).to_pylist()
    dataset = ParquetDataset(s3_url(fixture, prefix), storage_options=s3_options(fixture))
    assert dataset.num_files == 3
    assert rows(dataset) == expected
    table = pyarrow.parquet.read_table(f"{fixture.bucket}/{prefix}", filesystem=pyarrow_s3(fixture))
    assert sorted(table.to_pylist(), key=lambda row: row["idx"]) == expected


def test_dataset_writer_s3_metadata_sidecar(s3_dataset_mutable: S3DatasetFixture) -> None:
    """The `_metadata` sidecar goes through the same object store output as the part files."""
    fixture = s3_dataset_mutable
    prefix = "sidecar-dataset/"
    with ParquetDatasetWriter(
        f"s3://{fixture.bucket}/{prefix}",
        SCHEMA,
        storage_options=s3_options(fixture),
        target_rows_per_row_group=10,
        target_rows_per_file=40,
        metadata_sidecar_file=True,
    ) as writer:
        writer.write_batch(batch(0, 100))

    assert keys(fixture, prefix) == [f"{prefix}_metadata"] + [f"{prefix}part-{i}.parquet" for i in range(1, 4)]
    assert pending_multipart_uploads(fixture, prefix) == []
    sidecar = pyarrow.parquet.read_metadata(f"{fixture.bucket}/{prefix}_metadata", filesystem=pyarrow_s3(fixture))
    assert sidecar.num_rows == 100
    assert sidecar.num_row_groups == 10
    assert {sidecar.row_group(i).column(0).file_path for i in range(10)} == {f"part-{i}.parquet" for i in range(1, 4)}
    dataset = ParquetDataset(s3_url(fixture, prefix), storage_options=s3_options(fixture), metadata_sidecar_file=True)
    assert dataset.metadata().num_rows == 100
    assert rows(dataset) == batch(0, 100).to_pylist()


def test_dataset_writer_s3_no_metadata_sidecar_after_exception(s3_dataset_mutable: S3DatasetFixture) -> None:
    fixture = s3_dataset_mutable
    prefix = "sidecar-aborted/"
    with (
        pytest.raises(RuntimeError, match="boom"),
        ParquetDatasetWriter(
            f"s3://{fixture.bucket}/{prefix}",
            SCHEMA,
            storage_options=s3_options(fixture),
            metadata_sidecar_file=True,
        ) as writer,
    ):
        writer.write_batch(batch(0, 10))
        raise RuntimeError("boom")
    assert keys(fixture, prefix) == []


def test_dataset_writer_s3_without_writes_creates_one_empty_part(s3_dataset_mutable: S3DatasetFixture) -> None:
    fixture = s3_dataset_mutable
    with ParquetDatasetWriter(f"s3://{fixture.bucket}/empty", SCHEMA, storage_options=s3_options(fixture)):
        pass
    assert keys(fixture, "empty/") == ["empty/part-1.parquet"]
    assert ParquetDataset(s3_url(fixture, "empty/"), storage_options=s3_options(fixture)).metadata().num_rows == 0


def test_dataset_writer_s3_aborts_open_part_on_exception(s3_dataset_mutable: S3DatasetFixture) -> None:
    """Completed parts stay, the part that was being written when the block raised is aborted."""
    fixture = s3_dataset_mutable
    prefix = "aborted-dataset/"
    with (
        pytest.raises(RuntimeError, match="boom"),
        ParquetDatasetWriter(
            f"s3://{fixture.bucket}/{prefix}",
            SCHEMA,
            storage_options=s3_options(fixture),
            target_rows_per_row_group=10,
            target_rows_per_file=40,
        ) as writer,
    ):
        writer.write_batch(batch(0, 50))
        raise RuntimeError("boom")

    assert writer.is_closed()
    assert keys(fixture, prefix) == [f"{prefix}part-1.parquet"]
    assert (
        rows(ParquetFile(s3_url(fixture, f"{prefix}part-1.parquet"), storage_options=s3_options(fixture)))
        == batch(0, 40).to_pylist()
    )
    assert not pending_multipart_uploads(fixture, prefix)


def test_dataset_writer_s3_aborts_on_failed_write(s3_dataset_mutable: S3DatasetFixture) -> None:
    fixture = s3_dataset_mutable
    prefix = "failed-dataset/"
    writer = ParquetDatasetWriter(
        f"s3://{fixture.bucket}/{prefix}",
        LARGE_SCHEMA,
        storage_options=s3_options(fixture),
        compression=None,
        target_rows_per_row_group=500,
    )
    writer.write_batch(large_batch())
    with pytest.raises(ValueError):
        writer.write_batch(wrong_types_batch())
    writer.close()

    assert keys(fixture, prefix) == []
    assert not pending_multipart_uploads(fixture, prefix)


def test_file_url_writers(tmp_path: Path) -> None:
    """`file://` URLs go through the object store code path, onto the local file system."""
    file_path = tmp_path / "nested" / "file.parquet"
    with ParquetFileWriter(file_path.as_uri(), SCHEMA) as writer:
        writer.write_batch(batch(0, 10))
    assert rows(ParquetFile(file_path)) == batch(0, 10).to_pylist()

    dataset_path = tmp_path / "dataset"
    with ParquetDatasetWriter(
        dataset_path.as_uri(), SCHEMA, target_rows_per_row_group=5, target_rows_per_file=5
    ) as dataset_writer:
        dataset_writer.write_batch(batch(0, 12))
    assert sorted(p.name for p in dataset_path.iterdir()) == ["part-1.parquet", "part-2.parquet", "part-3.parquet"]
    assert rows(ParquetDataset(dataset_path)) == batch(0, 12).to_pylist()


def test_file_url_writer_aborts_on_exception(tmp_path: Path) -> None:
    file_path = tmp_path / "file.parquet"
    with pytest.raises(RuntimeError, match="boom"), ParquetFileWriter(file_path.as_uri(), SCHEMA) as writer:
        writer.write_batch(batch(0, 10))
        raise RuntimeError("boom")
    assert list(tmp_path.iterdir()) == []


def test_memory_url_writer() -> None:
    with ParquetFileWriter("memory:///some/file.parquet", SCHEMA) as writer:
        writer.write_batch(batch(0, 10))
    assert writer.is_closed()


def test_unsupported_url_scheme() -> None:
    with pytest.raises(OSError, match="ftp://"):
        ParquetFileWriter("ftp://host/file.parquet", SCHEMA)
    with pytest.raises(OSError, match="ftp://"):
        ParquetDatasetWriter("ftp://host/dataset/", SCHEMA)
