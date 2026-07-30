from typing import Literal

# The compression codec names the Rust side accepts and reports. Defined here rather than only in
# `__init__.pyi` so that it exists at runtime too: a stub-only alias type-checks on import but
# raises `ImportError` when someone actually writes `from disco.parquet import ParquetCompression`.
#
# Note that "lz4" maps to the LZ4_RAW codec and "lz4_legacy" to the deprecated LZ4 one, matching
# what PyArrow does. See `PY_TO_RUST_CODECS` in `src/utils/python.rs`.
#
# Spelled with the PEP 695 `type` statement (the package is 3.12+) because that produces a real
# `TypeAliasType` at runtime, which `stubtest` understands. A plain `X = Literal[...]` assignment
# leaves a `_LiteralGenericAlias` behind, which stubtest reports as "is not a Union".
type ParquetCompression = Literal[
    "brotli",
    "gzip",
    "lzo",
    "lz4",
    "lz4_raw",
    "snappy",
    "uncompressed",
    "zstd",
]
