import pytest

from disco.parquet import Compression


@pytest.mark.parametrize(
    "compression, expected_compression, expected_level",
    [
        (Compression("uncompressed"), "uncompressed", None),
        (Compression("snappy"), "snappy", None),
        (Compression(compression="gzip", compression_level=4), "gzip", 4),
        (Compression(compression="gzip"), "gzip", 6),  # Default level when not supplied
        (Compression(compression="brotli", compression_level=2), "brotli", 2),
        (Compression(compression="brotli"), "brotli", 1),  # Default level when not supplied
        (Compression(compression="lz4"), "lz4", None),
        (Compression(compression="zstd", compression_level=3), "zstd", 3),
        (Compression(compression="zstd"), "zstd", 1),  # Default level when not supplied
        (Compression(compression="lz4_legacy"), "lz4_legacy", None),
    ],
)
def test_compression_round_trip(
    compression: Compression, expected_compression: str, expected_level: int | None
) -> None:
    assert compression.compression == expected_compression
    assert compression.compression_level == expected_level


@pytest.mark.parametrize(
    "compression_str, expected_compression, expected_level",
    [
        ("uncompressed", "uncompressed", None),
        ("snappy", "snappy", None),
        ("gzip(4)", "gzip", 4),
        ("brotli(2)", "brotli", 2),
        ("lz4_legacy", "lz4_legacy", None),
        ("zstd(3)", "zstd", 3),
        ("lz4", "lz4", None),
        ("gzip", "gzip", 6),  # Default level when not supplied
        ("brotli", "brotli", 1),  # Default level when not supplied
        ("zstd", "zstd", 1),  # Default level when not supplied
    ],
)
def test_compression_from_string(compression_str: str, expected_compression: str, expected_level: int | None) -> None:
    compression = Compression.from_string(compression_str)
    assert compression.compression == expected_compression
    assert compression.compression_level == expected_level
