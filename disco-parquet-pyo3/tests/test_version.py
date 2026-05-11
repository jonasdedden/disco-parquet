from pathlib import Path

import rtoml

import disco.parquet


def test_version() -> None:
    toml_content = rtoml.load(Path(__file__).parent.parent.parent / "Cargo.toml")
    assert toml_content["workspace"]["package"]["version"] == disco.parquet.__version__
