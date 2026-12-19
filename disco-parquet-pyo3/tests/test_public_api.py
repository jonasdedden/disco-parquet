"""The public API is the flat `disco.parquet` namespace, and its classes say so."""

import importlib
import sys

import pytest

import disco.parquet

PUBLIC_CLASSES = sorted(name for name in disco.parquet.__all__ if isinstance(getattr(disco.parquet, name), type))


def test_all_names_exist() -> None:
    missing = [name for name in disco.parquet.__all__ if not hasattr(disco.parquet, name)]
    assert not missing


@pytest.mark.parametrize("name", PUBLIC_CLASSES)
def test_class_reports_a_public_module_that_exposes_it(name: str) -> None:
    """A class's `__module__` is what reprs, error messages and pickle show, so it must be a public
    module that really has the class under that name: not `builtins`, which is what PyO3 reports for
    a `#[pyclass]` without `module = ...`, and not the private `_lib`."""
    cls = getattr(disco.parquet, name)
    module_name = cls.__module__
    assert not any(part.startswith("_") for part in module_name.split(".")), module_name
    module = sys.modules.get(module_name) or importlib.import_module(module_name)
    assert getattr(module, cls.__qualname__) is cls
