import itertools
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from disco.parquet import ParquetDataset, ParquetFile, cast_array, cast_record_batch, repartition_dataset
from tests.conftest import (
    ParquetColumnRequestParams,
    ParquetDataRequest,
    ParquetDataRequestParams,
    PyCapsuleArrowArrayAdapter,
    PyCapsuleArrowSchemaAdapter,
)

TEST_CASES = [
    # Struct with missing column
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "struct": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.struct(fields=[pa.field("string", pa.string()), pa.field("int", pa.int32())]),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field(
                    "struct",
                    pa.struct(
                        fields=[
                            pa.field("nullable_float", pa.float16(), nullable=True),  # Add a nullable column
                            pa.field("string", pa.string()),
                            pa.field("int", pa.int64()),  # Upcast from int32
                        ]
                    ),
                ),
            ]
        ),
    ),
    # Numeric list needing upcasting of values
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "list_numeric": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.list_(pa.int64()),
                ),
            },
        ),
        pa.schema(fields=[pa.field("list_numeric", pa.list_(pa.float64()))]),  # Convert to list of floats
    ),
    # Nested struct containing another struct inside
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "nested_struct": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.struct(fields=[pa.field("inner", pa.struct(fields=[pa.field("int", pa.int16())]))]),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field(
                    "nested_struct",
                    pa.struct(
                        fields=[
                            pa.field(
                                "inner",
                                pa.struct(
                                    fields=[pa.field("int", pa.int64()), pa.field("missing_string", pa.string())]
                                ),
                            )
                        ]
                    ),
                ),
            ],
        ),
    ),
    # Coerce map key/value types
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "map": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    pyarrow_type=pa.map_(pa.int32(), pa.uint64()),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field("map", pa.map_(pa.int64(), pa.float64()))  # Upcast both numeric types to int64
            ],
        ),
    ),
    # Map with struct values
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "map": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    pyarrow_type=pa.map_(pa.int32(), pa.struct(fields=[pa.field("string", pa.string())])),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field(
                    "map",
                    pa.map_(
                        # Inject missing 'int' column
                        pa.int32(),
                        pa.struct(fields=[pa.field("string", pa.string()), pa.field("int", pa.int64())]),
                    ),
                ),
            ],
        ),
    ),
    # Struct with map values
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "struct": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    pyarrow_type=pa.struct(
                        fields=[
                            pa.field("map", pa.map_(pa.int32(), pa.int64()))  # Upcast both numeric types to int64
                        ],
                    ),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field(
                    "struct",
                    pa.struct(
                        fields=[
                            pa.field("map", pa.map_(pa.int64(), pa.float64())),  # Upcast both numeric types to int64
                            pa.field("nullable_string", pa.string(), nullable=True),  # Add missing column
                        ],
                    ),
                )
            ],
        ),
    ),
    # Large list values
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "large_list": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    pyarrow_type=pa.large_list(pa.struct(fields=[pa.field("int", pa.int16())])),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field(
                    "large_list",
                    pa.large_list(
                        pa.struct(
                            fields=[
                                pa.field("int", pa.int64()),  # Upcast
                                pa.field("nullable_string", pa.string(), nullable=True),  # Add missing column
                            ],
                        )
                    ),
                )
            ],
        ),
    ),
    # Convert a struct to a map with string_view keys
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "struct_to_map": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.struct(
                        fields=[
                            pa.field("string", pa.int64()),
                            pa.field("int", pa.int32()),
                        ]
                    ),
                ),
            },
        ),
        pa.schema(
            fields=[  # Upcast inner int values to int64
                pa.field("struct_to_map", pa.map_(pa.string_view(), pa.int64())),
            ]
        ),
    ),
    # Convert a non-nested struct to a map
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "struct_to_map": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.struct(
                        fields=[
                            pa.field("string", pa.int64()),
                            pa.field("int", pa.int32()),
                        ]
                    ),
                ),
            },
        ),
        pa.schema(
            fields=[  # Upcast inner int values to int64
                pa.field("struct_to_map", pa.map_(pa.large_string(), pa.int64())),
            ]
        ),
    ),
    # Convert a nested struct (containing map and list values) to a map
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "struct_to_map": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.struct(
                        fields=[
                            pa.field("map_int16", pa.map_(pa.string(), pa.int16())),
                            pa.field("map_int64", pa.map_(pa.string(), pa.int64())),
                        ]
                    ),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field(
                    "struct_to_map",
                    pa.map_(pa.string(), pa.map_(pa.string(), pa.int64())),  # Upcast inner int to int64
                ),
            ]
        ),
    ),
    # Convert a struct of list values to a map
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "struct_to_map": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.struct(
                        fields=[
                            pa.field("list_int16", pa.list_(pa.int16())),
                            pa.field("list_int64", pa.list_(pa.int64())),
                        ]
                    ),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field(
                    "struct_to_map",
                    pa.map_(pa.string(), pa.list_(pa.int64())),  # Upcast inner int to int64
                ),
            ]
        ),
    ),
    # Convert a struct of large_list values to a map
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "struct_to_map": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.struct(
                        fields=[
                            pa.field("large_list_int16", pa.large_list(pa.int16())),
                            pa.field("large_list_int64", pa.large_list(pa.int64())),
                        ]
                    ),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field(
                    "struct_to_map",
                    pa.map_(pa.string(), pa.large_list(pa.int64())),  # Upcast inner int to int64
                ),
            ]
        ),
    ),
    # Convert a struct of structs to a map
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "nested_struct_to_map": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    # Inner structs have schemas which can be coerced into a uniform one, so this works
                    pyarrow_type=pa.struct(
                        fields=[
                            pa.field(
                                "struct1",
                                pa.struct(
                                    fields=[
                                        pa.field("string", pa.string()),
                                        pa.field("numeric", pa.int32()),
                                        # This field is missing in the second struct
                                        pa.field("map_of_ints", pa.map_(pa.string(), pa.int32())),
                                    ]
                                ),
                            ),
                            pa.field(
                                "struct2",
                                pa.struct(fields=[pa.field("string", pa.string()), pa.field("numeric", pa.float64())]),
                            ),
                        ]
                    ),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field(
                    "nested_struct_to_map",
                    pa.map_(
                        pa.string(),
                        pa.struct(
                            fields=[
                                pa.field("string", pa.string()),
                                pa.field("numeric", pa.float64()),
                                # Add missing struct field and upcast it
                                pa.field("map_of_ints", pa.map_(pa.string(), pa.int64())),
                            ]
                        ),
                    ),
                ),
            ]
        ),
    ),
    # Schema with metadata
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "list_numeric": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.list_(pa.int64()),
                ),
            },
        ),
        pa.schema(
            metadata={b"metadata": b"example", b"should": b"be added to new data"},
            fields=[pa.field("list_numeric", pa.list_(pa.float64()))],
        ),
    ),
    # Flat List to LargeList
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "list_to_largelist": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.list_(pa.string()),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field(
                    "list_to_largelist",
                    pa.large_list(pa.string()),
                ),
            ]
        ),
    ),
    # Nested List to LargeList
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "list_to_largelist": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.list_(pa.struct(fields=[pa.field("inner_list", pa.list_(pa.string()))])),
                ),
            },
        ),
        pa.schema(
            fields=[
                pa.field(
                    "list_to_largelist",
                    pa.large_list(  # Upcast to large_list
                        pa.struct(
                            fields=[
                                pa.field("inner_list", pa.large_list(pa.string())),  # Upcast to large_list
                                pa.field("missing_list", pa.list_(pa.string())),  # Add struct column
                            ]
                        )
                    ),
                ),
            ]
        ),
    ),
    # String to LargeString
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "string": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.string(),
                ),
            },
        ),
        pa.schema(
            fields=[pa.field("string", pa.large_string())],
        ),
    ),
    # Binary to LargeBinary
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "binary": ParquetColumnRequestParams(
                    num_scalar_length=10,
                    num_list_items=5,
                    true_random=True,
                    pyarrow_type=pa.binary(),
                ),
            },
        ),
        pa.schema(
            fields=[pa.field("binary", pa.large_binary())],
        ),
    ),
    # Simple reorder of columns
    (
        ParquetDataRequestParams(
            num_rows=100,
            num_rows_per_row_group=10,
            num_rows_per_file=50,
            columns={
                "column1": ParquetColumnRequestParams(
                    pyarrow_type=pa.int64(),
                ),
                "column2": ParquetColumnRequestParams(
                    pyarrow_type=pa.float64(),
                ),
            },
        ),
        pa.schema(
            fields=[pa.field("column2", pa.float64()), pa.field("column1", pa.int64())],  # type: ignore[arg-type]
        ),
    ),
]


def assert_input_fields_unchanged(input: Any, output: Any, path: str = "") -> None:
    """
    Recursively assert that a value found in the input matches the corresponding value
    in the output. For primitives, the type may be different in case of upcasting, in which case
    the input value shall be cast to the type of the output value and then compared. Therefore,
    correctness of output schema should be validated before calling this function on data.
    """
    if isinstance(input, Mapping):
        assert isinstance(output, dict), (
            f"Mismatched datatypes at path '{path}' for input (dict) and output ({type(output)})"
        )
        for key, value in input.items():
            assert key in output, f"Output at path '{path}' is missing expected key: {key}"
            assert_input_fields_unchanged(value, output[key], f"{path}.{key}")

    elif isinstance(input, list):
        assert isinstance(output, list), (
            f"Mismatched datatypes at path '{path}' for input (list) and output ({type(output)})"
        )
        for idx, (v1, v2) in enumerate(zip(input, output, strict=True)):
            assert_input_fields_unchanged(v1, v2, f"{path}.{idx}")
    else:
        output_dtype = type(output)
        # Assuming we already checked the schema of the output parquet file and know the output value has the
        # correct type, we can check that the (output value) == (input data cast to output value's type)
        expected_output = output_dtype(input)
        assert expected_output == output, (
            f"Mismatched values for primitives at path '{path}': input={expected_output}, output={output}"
        )


@pytest.mark.parametrize(
    "parquet_data_request,target_schema",
    TEST_CASES,
    indirect=["parquet_data_request"],
)
@pytest.mark.parametrize("use_pycapsule_adapter", [True, False])
def test_repartition_with_explicit_schema(
    parquet_data_request: ParquetDataRequest, target_schema: pa.Schema, tmp_path: Path, use_pycapsule_adapter: bool
) -> None:
    path, data, params = parquet_data_request
    target_directory = tmp_path / "output"
    target_directory.mkdir(parents=True, exist_ok=False)
    repartition_dataset(
        dataset=ParquetDataset(path),
        output_dir=target_directory,
        schema=PyCapsuleArrowSchemaAdapter(target_schema) if use_pycapsule_adapter else target_schema,
        target_rows_per_file=params.num_rows,  # Repartition to single file
        target_rows_per_row_group=params.num_rows,  # Repartition to a single row group
    )

    repartitioned_dataset = ParquetDataset(source=target_directory)
    final_schema = repartitioned_dataset.metadata().schema
    assert final_schema == target_schema
    # Assert that the input data matches the written data
    for input_row, output_row in zip(
        data,
        next(repartitioned_dataset.read_row_batches(batch_size=params.num_rows)).to_pylist(maps_as_pydicts="strict"),
        strict=True,
    ):
        assert_input_fields_unchanged(input_row, output_row)


@pytest.mark.parametrize(
    "parquet_data_request,target_schema",
    TEST_CASES,
    indirect=["parquet_data_request"],
)
@pytest.mark.parametrize("use_pycapsule_adapter", [True, False])
def test_parquet_dataset_read_row_batches_with_explicit_schema(
    parquet_data_request: ParquetDataRequest, target_schema: pa.Schema, use_pycapsule_adapter: bool
) -> None:
    path, data, _ = parquet_data_request
    record_batches = ParquetDataset(path).read_row_batches(
        schema=PyCapsuleArrowSchemaAdapter(target_schema) if use_pycapsule_adapter else target_schema
    )
    record_batches_flattened = itertools.chain.from_iterable(
        batch.to_pylist(maps_as_pydicts="strict") for batch in record_batches
    )
    for input_row, output_row in zip(
        data,
        record_batches_flattened,
        strict=True,
    ):
        assert_input_fields_unchanged(input_row, output_row)


@pytest.mark.parametrize(
    "parquet_data_request,target_schema",
    TEST_CASES,
    indirect=["parquet_data_request"],
)
@pytest.mark.parametrize("use_pycapsule_adapter", [True, False])
def test_parquet_file_read_row_batches_with_explicit_schema(
    parquet_data_request: ParquetDataRequest, target_schema: pa.Schema, use_pycapsule_adapter: bool
) -> None:
    path, data, _ = parquet_data_request
    first_file = path / sorted(os.listdir(path))[0]
    record_batches = ParquetFile(first_file).read_row_batches(
        schema=PyCapsuleArrowSchemaAdapter(target_schema) if use_pycapsule_adapter else target_schema
    )
    record_batches_flattened = itertools.chain.from_iterable(
        batch.to_pylist(maps_as_pydicts="strict") for batch in record_batches
    )
    for input_row, output_row in zip(
        data,
        record_batches_flattened,
        strict=False,  # Only iterate til the end of the first file
    ):
        assert_input_fields_unchanged(input_row, output_row)


@pytest.mark.parametrize(
    "parquet_data_request,target_schema",
    TEST_CASES,
    indirect=["parquet_data_request"],
)
@pytest.mark.parametrize("use_pycapsule_adapter", [True, False])
def test_parquet_file_read_row_group_with_explicit_schema(
    parquet_data_request: ParquetDataRequest, target_schema: pa.Schema, use_pycapsule_adapter: bool
) -> None:
    path, data, _ = parquet_data_request
    first_file = path / sorted(os.listdir(path))[0]
    record_batch_from_single_row_group = ParquetFile(first_file).read_row_group(
        row_group_id=0, schema=PyCapsuleArrowSchemaAdapter(target_schema) if use_pycapsule_adapter else target_schema
    )
    coerced_data = record_batch_from_single_row_group.to_pylist(maps_as_pydicts="strict")
    for input_row, output_row in zip(
        data,
        coerced_data,
        strict=False,  # only iterate til end of first row group
    ):
        assert_input_fields_unchanged(input_row, output_row)


@pytest.mark.parametrize(
    "parquet_data_request,target_schema",
    TEST_CASES,
    indirect=["parquet_data_request"],
)
@pytest.mark.parametrize("use_pycapsule_adapter", [True, False])
def test_parquet_dataset_cast_row_group_to_explicit_schema(
    parquet_data_request: ParquetDataRequest, target_schema: pa.Schema, use_pycapsule_adapter: bool
) -> None:
    path, data, params = parquet_data_request

    record_batch = next(ParquetDataset(source=path).read_row_batches(batch_size=params.num_rows))
    assert record_batch.schema != target_schema
    coerced_batch = cast_record_batch(
        PyCapsuleArrowArrayAdapter(record_batch) if use_pycapsule_adapter else record_batch,
        PyCapsuleArrowSchemaAdapter(target_schema) if use_pycapsule_adapter else target_schema,
    )
    assert coerced_batch.schema == target_schema

    coerced_data = coerced_batch.to_pylist(maps_as_pydicts="strict")
    for input_row, output_row in zip(
        data,
        coerced_data,
        strict=False,
    ):
        assert_input_fields_unchanged(input_row, output_row)


@pytest.mark.parametrize(
    "parquet_data_request,target_schema",
    TEST_CASES,
    indirect=["parquet_data_request"],
)
@pytest.mark.parametrize("use_pycapsule_adapter", [True, False])
def test_parquet_dataset_cast_array_to_explicit_schema(
    parquet_data_request: ParquetDataRequest, target_schema: pa.Schema, use_pycapsule_adapter: bool
) -> None:
    path, data, params = parquet_data_request

    record_batch = next(ParquetDataset(source=path).read_row_batches(batch_size=params.num_rows))
    assert record_batch.schema != target_schema
    for column_name in record_batch.column_names:
        column = record_batch.column(column_name)
        target_field = target_schema.field(column_name)
        coerced_array = cast_array(
            PyCapsuleArrowArrayAdapter(column) if use_pycapsule_adapter else column,
            PyCapsuleArrowSchemaAdapter(target_field) if use_pycapsule_adapter else target_field,
        )
        assert coerced_array.type == target_schema.field(column_name).type

        coerced_data = coerced_array.to_pylist(maps_as_pydicts="strict")
        for input_row, output_row in zip(
            [row[column_name] for row in data],
            coerced_data,
            strict=False,
        ):
            assert_input_fields_unchanged(input_row, output_row)
