"""A griffe extension that documents PyO3 constructors like Python ones.

A `#[pyclass]` with a `#[new]` method is constructed through `__new__`, and the generated stub says
so. Its Rust doc comment, which becomes the class docstring, documents that constructor's arguments
under `Args:`, which is where Python users look for them. griffe and mkdocstrings only associate a
class with the arguments of `__init__`, though, so every one of them would be reported as not
appearing in the signature, and the rendered class would show no signature at all.

For each class that defines `__new__` but not `__init__`, this replaces `__new__` in griffe's model
of it with an `__init__` taking the same parameters. mkdocstrings' `merge_init_into_class` then
renders those as the class signature, and checks the docstring's `Args:` against them. The stub
itself is unchanged: it has to describe the runtime type, which has no `__init__` of its own.
"""

from typing import Any

import griffe


class PyO3Constructors(griffe.Extension):
    def on_class_members(self, *, cls: griffe.Class, **kwargs: Any) -> None:
        new = cls.members.get("__new__")
        if not isinstance(new, griffe.Function) or "__init__" in cls.members:
            return
        cls_param, *parameters = new.parameters
        init = griffe.Function(
            "__init__",
            lineno=new.lineno,
            endlineno=new.endlineno,
            parameters=griffe.Parameters(griffe.Parameter("self", kind=cls_param.kind), *parameters),
            returns="None",
        )
        cls.set_member("__init__", init)
        # Shown as the class signature, so it must not also appear as a method.
        cls.del_member("__new__")
