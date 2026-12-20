from __future__ import annotations

import random
import string
import tempfile
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, NamedTuple, Protocol, TypeVar, cast

import boto3
import pyarrow
import pyarrow.parquet
import pytest
from moto.server import ThreadedMotoServer
from pyarrow import DataType
from pyarrow.dataset import WrittenFile
from pyarrow.lib import Schema

from disco.parquet import ArrowArrayExportable, ArrowSchemaExportable, ArrowStreamExportable

if TYPE_CHECKING:
    from typing_extensions import CapsuleType

DEFAULT_METADATA_FILENAME: Final[str] = "_metadata"
type Primitive = str | bytes | float | int


class ParquetColumnRequestParams(NamedTuple):
    pyarrow_type: pyarrow.DataType = pyarrow.string()
    num_list_items: int = 25  # number of items to generate in List or LargeList types
    num_scalar_length: int = 25  # length of variable length scalars such as Utf8 or Binary types
    metadata: dict[bytes, bytes] | None = None
    true_random: bool = False  # Whether every array element has to be truly random or a copy of the same item is okay
    idx: bool = False  # Whether an int-type array shall be a monotonically increasing index
    compression: Literal["NONE", "SNAPPY", "BROTLI", "LZ4", "ZSTD", "GZIP"] = "SNAPPY"


DEFAULT_COLUMNS = {
    "A": ParquetColumnRequestParams(
        pyarrow_type=pyarrow.string(),
        num_scalar_length=1,
        metadata=None,
        true_random=False,
    ),
    "B": ParquetColumnRequestParams(
        pyarrow_type=pyarrow.int64(),
        num_scalar_length=1,
        metadata=None,
        true_random=False,
    ),
}


class ParquetDataRequestParams(NamedTuple):
    num_rows: int
    num_rows_per_row_group: int = 50_000
    num_rows_per_file: int = 50_000
    metadata_filename: str | None = None
    columns: dict[str, ParquetColumnRequestParams] = DEFAULT_COLUMNS
    file_metadata: dict[bytes | str, bytes | str] | None = None
    subdir: Path | None = None


class ParquetDataRequest(NamedTuple):
    final_path: Path
    data: list[dict[str, Any]]
    params: ParquetDataRequestParams


def merge_metadata_into_single_file(
    file_metadata: list[pyarrow.parquet.FileMetaData],
    schema: Schema,
    base_dir: Path,
    metadata_filename: str,
    common_metadata_filename: str = "_common_metadata",
) -> None:
    pyarrow.parquet.write_metadata(schema, str(base_dir / metadata_filename), metadata_collector=file_metadata)
    pyarrow.parquet.write_metadata(schema, str(base_dir / common_metadata_filename))


R = TypeVar("R", covariant=True)


class ScalarGenerator(Protocol[R]):
    @staticmethod
    def gen(options: ParquetColumnRequestParams) -> R: ...


class StringScalarGenerator(ScalarGenerator[str]):
    @staticmethod
    def gen(options: ParquetColumnRequestParams) -> str:
        return "".join(random.choice(string.printable) for _ in range(options.num_scalar_length))


class BytesScalarGenerator(ScalarGenerator[bytes]):
    @staticmethod
    def gen(options: ParquetColumnRequestParams) -> bytes:
        return bytes(random.randint(0, 255) for _ in range(options.num_scalar_length))


class IntScalarGenerator(ScalarGenerator[int]):
    @staticmethod
    def gen(options: ParquetColumnRequestParams) -> int:
        return random.randint(0, 255)


class FloatScalarGenerator(ScalarGenerator[float]):
    @staticmethod
    def gen(options: ParquetColumnRequestParams) -> float:
        return random.uniform(0, 10)


T = TypeVar("T", covariant=True)


class NonScalarGenerator(Protocol[T]):
    def gen(self, options: ParquetColumnRequestParams, num_rows: int | None = None) -> T: ...


PYARROW_SCALAR_TYPE_TO_GENERATOR: dict[tuple[Callable[[DataType], bool], ...], ScalarGenerator[Any]] = {
    (pyarrow.types.is_integer,): IntScalarGenerator,
    (pyarrow.types.is_floating,): FloatScalarGenerator,
    (pyarrow.types.is_string, pyarrow.types.is_large_string): StringScalarGenerator,
    (pyarrow.types.is_binary, pyarrow.types.is_large_binary): BytesScalarGenerator,
}


def datatype_to_generator(
    pyarrow_type: DataType,
) -> ScalarGenerator[Primitive] | NonScalarGenerator[Any]:
    if pyarrow.types.is_list(pyarrow_type) or pyarrow.types.is_large_list(pyarrow_type):
        assert isinstance(pyarrow_type, pyarrow.ListType | pyarrow.LargeListType)
        value_type = pyarrow_type.value_type
        return ArrayGenerator(datatype_to_generator(value_type))
    elif pyarrow.types.is_struct(pyarrow_type):
        assert isinstance(pyarrow_type, pyarrow.StructType)
        return StructGenerator(pyarrow_type.fields)
    elif pyarrow.types.is_map(pyarrow_type):
        assert isinstance(pyarrow_type, pyarrow.MapType)
        return MapGenerator(pyarrow_type)
    else:
        return datatype_to_scalar_generator(pyarrow_type)


def datatype_to_scalar_generator(inp: DataType) -> ScalarGenerator[Any]:
    for candidates, generator in PYARROW_SCALAR_TYPE_TO_GENERATOR.items():
        if any(candidate(inp) for candidate in candidates):
            return generator

    else:
        raise NotImplementedError(f"Generator for type {inp} not yet implemented!")


class ArrayGenerator[X](NonScalarGenerator[list[X]]):
    def __init__(self, value_generator: ScalarGenerator[X] | NonScalarGenerator[X]) -> None:
        self.value_generator = value_generator

    def gen(self, options: ParquetColumnRequestParams, num_rows: int | None = None) -> list[X]:
        num_rows = num_rows or options.num_list_items
        if options.idx:
            assert not options.true_random
            assert pyarrow.types.is_integer(options.pyarrow_type)
            # One would have to do 'assert R is int', but not possible since the Generic parameter isn't accessible
            # at runtime
            return list(range(num_rows))  # type: ignore[arg-type]
        if not options.true_random:
            return [self.value_generator.gen(options)] * num_rows
        return [self.value_generator.gen(options) for _ in range(num_rows)]


class ListArrayGenerator[T](NonScalarGenerator[list[list[T]]]):
    def __init__(self, array_generator: ArrayGenerator[T]) -> None:
        self.array_generator = array_generator

    def gen(self, options: ParquetColumnRequestParams, num_rows: int | None = None) -> list[list[T]]:
        num_rows = num_rows or options.num_list_items
        if not options.true_random:
            return [self.array_generator.gen(options, options.num_list_items)] * num_rows
        return [self.array_generator.gen(options, options.num_list_items) for _ in range(num_rows)]


class StructArrayGenerator(NonScalarGenerator[list[dict[Any, Any]]]):
    def __init__(self, struct_generator: StructGenerator) -> None:
        self.struct_generator = struct_generator

    def gen(self, options: ParquetColumnRequestParams, num_rows: int | None = None) -> list[dict[Any, Any]]:
        num_rows = num_rows or options.num_list_items
        if not options.true_random:
            return [self.struct_generator.gen(options, options.num_list_items)] * num_rows
        return [self.struct_generator.gen(options, options.num_list_items) for _ in range(num_rows)]


class StructGenerator(NonScalarGenerator[dict[Any, Any]]):
    def __init__(self, fields: Sequence[pyarrow.Field[Any]]) -> None:
        self.fields = fields

    def gen(self, options: ParquetColumnRequestParams, num_rows: int | None = None) -> dict[Any, Any]:
        num_rows = num_rows or options.num_list_items
        return {field.name: datatype_to_generator(field.type).gen(options=options) for field in self.fields}


class MapArrayGenerator[K, V](NonScalarGenerator[list[dict[K, V]]]):
    def __init__(self, map_generator: MapGenerator[K, V]) -> None:
        self.map_generator = map_generator

    def gen(self, options: ParquetColumnRequestParams, num_rows: int | None = None) -> list[dict[K, V]]:
        num_rows = num_rows or options.num_list_items
        if not options.true_random:
            return [self.map_generator.gen(options, options.num_list_items)] * num_rows
        return [self.map_generator.gen(options, options.num_list_items) for _ in range(num_rows)]


class MapGenerator[K, V](NonScalarGenerator[dict[K, V]]):
    def __init__(self, field: pyarrow.MapType[Any, Any]) -> None:
        self.key_type = field.key_type
        self.value_type = field.item_type

    def gen(self, options: ParquetColumnRequestParams, num_rows: int | None = None) -> dict[K, V]:
        num_rows = num_rows or options.num_list_items
        key_generator = datatype_to_generator(self.key_type)
        value_generator = datatype_to_generator(self.value_type)
        return {key_generator.gen(options=options): value_generator.gen(options=options) for _ in range(num_rows)}  # type: ignore[misc]


@pytest.fixture(scope="function")
def parquet_data_request(request: pytest.FixtureRequest, tmp_path: Path) -> ParquetDataRequest:
    assert hasattr(request, "param") and isinstance(request.param, ParquetDataRequestParams)

    if subdir := request.param.subdir:
        tmp_path = tmp_path / subdir
        tmp_path.mkdir()

    columns_request = request.param.columns

    schema = pyarrow.schema(
        [
            pyarrow.field(name, column_request.pyarrow_type, metadata=column_request.metadata)
            for name, column_request in columns_request.items()
        ],
        metadata=request.param.file_metadata,
    )
    num_rows = request.param.num_rows
    data: dict[str, Any] = {}
    for name, column_request in columns_request.items():
        pyarrow_type = column_request.pyarrow_type

        if pyarrow.types.is_list(pyarrow_type) or pyarrow.types.is_large_list(pyarrow_type):
            assert isinstance(pyarrow_type, pyarrow.ListType | pyarrow.LargeListType)
            value_type = pyarrow_type.value_type
            data[name] = ListArrayGenerator(ArrayGenerator(datatype_to_generator(value_type))).gen(
                column_request, num_rows=num_rows
            )
        elif pyarrow.types.is_struct(pyarrow_type):
            assert isinstance(pyarrow_type, pyarrow.StructType)
            data[name] = StructArrayGenerator(StructGenerator(pyarrow_type.fields)).gen(
                column_request, num_rows=num_rows
            )
        elif pyarrow.types.is_map(pyarrow_type):
            assert isinstance(pyarrow_type, pyarrow.MapType)
            data[name] = MapArrayGenerator(MapGenerator(pyarrow_type)).gen(column_request, num_rows=num_rows)
        else:
            data[name] = ArrayGenerator(datatype_to_scalar_generator(pyarrow_type)).gen(
                column_request, num_rows=num_rows
            )

    compression_codecs = {col_name: request.compression for col_name, request in columns_request.items()}
    table = pyarrow.Table.from_pydict(data, schema=schema)
    if num_rows <= request.param.num_rows_per_file:
        # Write data into a single parquet file
        final_path = tmp_path / f"num_rows-{num_rows}.parquet"
        table = table.replace_schema_metadata(
            cast(
                # This typehint from upstream `pyarrow-stubs` unfortunately uses invariant `dict`...
                "dict[bytes, bytes] | dict[bytes, str] | dict[str, str] | dict[str, bytes] | None",
                request.param.file_metadata,
            )
            or {}
        )
        pyarrow.parquet.write_table(
            table,
            where=final_path,
            row_group_size=request.param.num_rows_per_row_group,
            compression=compression_codecs,  # type: ignore[arg-type]
        )
    else:
        # Write dataset partitioned as files in a directory
        file_metadata = []
        final_path = tmp_path

        def file_visitor(written_file: WrittenFile) -> None:
            assert written_file.metadata is not None
            file_metadata.append(written_file.metadata)

        pyarrow.dataset.write_dataset(
            table,
            format="parquet",
            base_dir=final_path,
            file_options=pyarrow.dataset.ParquetFileFormat().make_write_options(
                compression=compression_codecs,
            ),
            max_rows_per_group=request.param.num_rows_per_row_group,
            min_rows_per_group=1,
            max_rows_per_file=request.param.num_rows_per_file,
            file_visitor=file_visitor,
        )
        if metadata_filename := request.param.metadata_filename:
            merge_metadata_into_single_file(file_metadata, table.schema, final_path, metadata_filename)
    return ParquetDataRequest(
        final_path,
        table.to_pylist(maps_as_pydicts="strict"),
        request.param,
    )


S3_BUCKET = "test-disco-parquet"
S3_PREFIX = "test-dataset/"
S3_REGION = "us-east-1"


class S3DatasetFixture(NamedTuple):
    bucket: str
    prefix: str
    region: str
    endpoint_url: str
    data: list[dict[str, Any]]
    # Key of a `_metadata` sidecar file uploaded alongside the data files, or None
    sidecar_key: str | None


def _make_s3_dataset_fixture(endpoint_url: str) -> S3DatasetFixture:
    """Populate a fresh moto S3 bucket and return the fixture data."""
    s3 = boto3.client(
        "s3",
        region_name=S3_REGION,
        endpoint_url=endpoint_url,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    s3.create_bucket(Bucket=S3_BUCKET)

    schema: pyarrow.Schema = pyarrow.schema(
        [
            pyarrow.field("idx", pyarrow.uint64()),
            pyarrow.field("value", pyarrow.string()),
        ]
    )
    num_rows = 100
    data = [{"idx": i, "value": f"val-{i}"} for i in range(num_rows)]
    table = pyarrow.Table.from_pylist(data, schema=schema)

    # Write via write_dataset so pyarrow embeds the relative file_path in each row
    # group's column metadata (required for a valid _metadata sidecar).
    collected_metadata: list[pyarrow.parquet.FileMetaData] = []
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_path = Path(tmp_dir)

        def _file_visitor(written_file: WrittenFile) -> None:
            assert written_file.metadata is not None
            collected_metadata.append(written_file.metadata)

        pyarrow.dataset.write_dataset(
            table,
            format="parquet",
            base_dir=str(tmp_path),
            file_options=pyarrow.dataset.ParquetFileFormat().make_write_options(
                compression="snappy",
            ),
            max_rows_per_group=50,
            min_rows_per_group=1,
            max_rows_per_file=50,
            file_visitor=_file_visitor,
        )

        # Upload the generated parquet files using canonical key names
        written_files = sorted(tmp_path.glob("*.parquet"))
        assert len(written_files) == 2
        for file_idx, local_file in enumerate(written_files):
            key = f"{S3_PREFIX}part-{file_idx + 1:02d}-of-02.parquet"
            s3.put_object(Bucket=S3_BUCKET, Key=key, Body=local_file.read_bytes())

        # Build and upload a _metadata sidecar with correct file_path entries
        sidecar_key = f"{S3_PREFIX}_metadata"
        sidecar_path = tmp_path / "_metadata"
        pyarrow.parquet.write_metadata(schema, str(sidecar_path), metadata_collector=collected_metadata)
        s3.put_object(Bucket=S3_BUCKET, Key=sidecar_key, Body=sidecar_path.read_bytes())

    return S3DatasetFixture(
        bucket=S3_BUCKET,
        prefix=S3_PREFIX,
        region=S3_REGION,
        endpoint_url=endpoint_url,
        data=data,
        sidecar_key=sidecar_key,
    )


@contextmanager
def _s3_dataset_server() -> Iterator[S3DatasetFixture]:
    server = ThreadedMotoServer(port=0)  # port=0 uses an OS-assigned available port
    server.start()
    host, port = server.get_host_and_port()
    try:
        yield _make_s3_dataset_fixture(f"http://{host}:{port}")
    finally:
        server.stop()


@pytest.fixture(scope="session")
def s3_dataset() -> Iterator[S3DatasetFixture]:
    """
    Session-scoped moto S3 server pre-populated with a small multi-file parquet dataset.

    All read-only S3 tests share this fixture to avoid re-uploading data on every test.
    """
    with _s3_dataset_server() as fixture:
        yield fixture


@pytest.fixture(scope="session")
def s3_single_file(s3_dataset: S3DatasetFixture) -> tuple[str, list[dict[str, Any]]]:
    """Returns the S3 key of the first parquet file and its expected data."""
    key = f"{s3_dataset.prefix}part-01-of-02.parquet"
    data = s3_dataset.data[:50]
    return key, data


@pytest.fixture()
def s3_dataset_mutable() -> Iterator[S3DatasetFixture]:
    """
    Function-scoped variant of `s3_dataset` for tests that mutate the bucket.

    Each test gets its own isolated moto server so mutations cannot affect the
    shared session-scoped fixture.
    """
    with _s3_dataset_server() as fixture:
        yield fixture


class PyCapsuleArrowSchemaAdapter(ArrowSchemaExportable):
    """This class exists to test PyCapsule interfaces by only exposing __arrow_c_schema__ and no other methods"""

    def __init__(self, obj: ArrowSchemaExportable) -> None:
        assert isinstance(obj, ArrowSchemaExportable)
        self.obj = obj

    def __arrow_c_schema__(self) -> CapsuleType:
        return self.obj.__arrow_c_schema__()


class PyCapsuleArrowArrayAdapter(ArrowArrayExportable):
    """This class exists to test PyCapsule interfaces by only exposing __arrow_c_array__ and no other methods"""

    def __init__(self, obj: ArrowArrayExportable) -> None:
        assert isinstance(obj, ArrowArrayExportable)
        self.obj = obj

    def __arrow_c_array__(self, requested_schema: CapsuleType | None = None) -> tuple[CapsuleType, CapsuleType]:
        return self.obj.__arrow_c_array__(requested_schema)


class PyCapsuleArrowStreamAdapter(ArrowStreamExportable):
    """This class exists to test PyCapsule interfaces by only exposing __arrow_c_stream__ and no other methods"""

    def __init__(self, obj: ArrowStreamExportable) -> None:
        assert isinstance(obj, ArrowStreamExportable)
        self.obj = obj

    def __arrow_c_stream__(self, requested_schema: CapsuleType | None = None) -> CapsuleType:
        return self.obj.__arrow_c_stream__(requested_schema)


def s3_url(fixture: S3DatasetFixture, key: str = "") -> str:
    """The URL of `key` in the fixture's bucket: a file, or a dataset's prefix."""
    return f"s3://{fixture.bucket}/{key}"


def s3_options(fixture: S3DatasetFixture) -> dict[str, str]:
    """`storage_options` pointing at the moto test server for the given fixture."""
    return {
        "aws_endpoint": fixture.endpoint_url,
        "aws_region": fixture.region,
        "aws_allow_http": "true",
        "aws_virtual_hosted_style_request": "false",
        "aws_access_key_id": "test",
        "aws_secret_access_key": "test",
    }
