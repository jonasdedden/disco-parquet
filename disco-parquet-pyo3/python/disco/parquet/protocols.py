"""The Arrow PyCapsule interface, as `Protocol`s.

See https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html. Every argument and
result is a `PyCapsule` (or `None`), which is what `pyarrow-stubs` declares too, so pyarrow's own
classes satisfy these protocols structurally.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    # `types.CapsuleType` only exists from Python 3.13 on.
    from typing_extensions import CapsuleType


@runtime_checkable
class ArrowSchemaExportable(Protocol):
    def __arrow_c_schema__(self) -> CapsuleType: ...


@runtime_checkable
class ArrowArrayExportable(Protocol):
    def __arrow_c_array__(self, requested_schema: CapsuleType | None = None) -> tuple[CapsuleType, CapsuleType]: ...


@runtime_checkable
class ArrowStreamExportable(Protocol):
    def __arrow_c_stream__(self, requested_schema: CapsuleType | None = None) -> CapsuleType: ...
