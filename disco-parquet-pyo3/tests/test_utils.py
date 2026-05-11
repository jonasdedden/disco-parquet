import itertools
import logging
import re
from pathlib import Path
from typing import Any

import pyarrow
import pyarrow.parquet
import pytest

from disco.parquet import DEFAULT_COMPRESSION, Compression, ParquetDataset, ParquetFile
from disco.parquet.utils import concat


@pytest.mark.parametrize("as_dataset", [True, False])
@pytest.mark.parametrize("include_columns", [None, ["idx"]])
def test_concat(
    tmp_path: Path, as_dataset: bool, include_columns: list[str] | None, caplog: pytest.LogCaptureFixture
) -> None:
    full_data = [
        {
            "idx": i,
            "A": "A",
        }
        for i in range(200)
    ]
    fields: list[pyarrow.Field[Any]] = [
        pyarrow.field("idx", type=pyarrow.uint64()),
        pyarrow.field("A", type=pyarrow.string()),
    ]
    if include_columns:
        fields = [field for field in fields if field.name in include_columns]
    schema = pyarrow.schema(fields)

    inp_ds_1_path = tmp_path / "ds_1"
    inp_ds_1_path.mkdir(parents=True, exist_ok=True)
    inp_ds_2_path = tmp_path / "ds_2"
    inp_ds_2_path.mkdir(parents=True, exist_ok=True)
    inp_file_1_path = tmp_path / "file_1.parquet"
    inp_file_2_path = tmp_path / "file_2.parquet"

    output_path = tmp_path / "output"

    pyarrow.parquet.write_table(pyarrow.Table.from_pylist(full_data[:50], schema=schema), where=inp_file_1_path)
    pyarrow.parquet.write_table(pyarrow.Table.from_pylist(full_data[50:100], schema=schema), where=inp_file_2_path)
    pyarrow.parquet.write_table(
        pyarrow.Table.from_pylist(full_data[100:150], schema=schema), where=inp_ds_1_path / "part-1.parquet"
    )
    pyarrow.parquet.write_table(
        pyarrow.Table.from_pylist(full_data[150:], schema=schema), where=inp_ds_2_path / "part-1.parquet"
    )

    with caplog.at_level(logging.INFO):
        concat(
            [
                inp_file_1_path,
                ParquetFile(inp_file_2_path),
                inp_ds_1_path,
                ParquetDataset(inp_ds_2_path),
            ],
            output_path,
            output_as_dataset=as_dataset,
            column_names=include_columns,
        )

    assert re.search(
        rf"Writing output \S+ from 4 inputs to '{output_path}'.",
        caplog.text,
    )
    assert re.search(
        rf"Schema used will be '{schema}'.",
        caplog.text,
    )
    assert re.search(
        rf"Done writing 50 rows from input file '{inp_file_1_path}' \(1 of 4\).",
        caplog.text,
    )
    assert re.search(
        rf"Done writing 50 rows from input dataset '{inp_ds_1_path}' \(3 of 4\).",
        caplog.text,
    )
    assert re.search(
        rf"Done writing 200 rows to output \S+ at '{output_path}'.",
        caplog.text,
    )

    output: ParquetFile | ParquetDataset
    if as_dataset:
        output = ParquetDataset(output_path)
    else:
        output = ParquetFile(output_path)
    metadata = output.metadata()
    assert metadata.schema == schema
    assert metadata.num_rows == 200
    assert metadata.column_compression
    assert list(metadata.column_compression.values()) == [str(Compression.from_string(DEFAULT_COMPRESSION))] * len(
        metadata.schema
    )
    output_data = list(itertools.chain.from_iterable(batch.to_pylist() for batch in output.read_row_batches()))
    if include_columns:
        assert output_data == [{k: data[k] for k in include_columns} for data in full_data]
    else:
        assert output_data == full_data
