from typing import Literal

# The compression codec names the Rust side accepts and reports. Defined here rather than only in a
# stub so that it exists at runtime too: a stub-only alias type-checks on import but raises
# `ImportError` when someone actually writes `from disco.parquet import ParquetCompression`.
#
# Note that "lz4" maps to the LZ4_RAW codec and "lz4_legacy" to the deprecated LZ4 one, matching
# what PyArrow does. See `PY_TO_RUST_CODECS` in `src/utils/python.rs`.
#
# Spelled as a union of single-value `Literal`s, and as a plain assignment rather than a PEP 695
# `type` statement, because that is the only spelling `stubtest` (mypy 2.5) verifies. Type checkers
# read it exactly like `Literal["brotli", "gzip", ...]`, but at runtime it is a real `typing.Union`.
# `stubtest` neither unwraps a `type` statement's `TypeAliasType` nor accepts a multi-value
# `Literal` where the type checker sees a union, and reports both as "is not a Union".
# Reported as https://github.com/python/mypy/issues/22666; once fixed, this can become a `type`
# statement with a single `Literal[...]` again.
ParquetCompression = (
    Literal["brotli"]
    | Literal["gzip"]
    | Literal["lzo"]
    | Literal["lz4"]
    | Literal["lz4_raw"]
    | Literal["snappy"]
    | Literal["uncompressed"]
    | Literal["zstd"]
)
