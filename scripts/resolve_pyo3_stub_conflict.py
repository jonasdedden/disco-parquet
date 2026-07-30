"""Resolve the one merge conflict between PyO3 PRs #6242 and #6254.

Both edit `pytests/stubs/pyfunctions.pyi`, a checked-in test fixture: #6242 adds an `__all__` to
every generated stub, #6254 adds a renamed `#[pyfunction]` to the fixture module. The merged file
needs both, which means `__all__` has to gain the renamed function.

Called from `scripts/setup-forks.sh`; not useful on its own.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

CONFLICT = re.compile(
    r"^<<<<<<< [^\n]*\n(?P<ours>.*?)^=======\n(?P<theirs>.*?)^>>>>>>> [^\n]*\n",
    re.DOTALL | re.MULTILINE,
)


def resolve(text: str) -> str:
    """Keep #6242's `__all__` block and #6254's function declarations, and merge the two."""

    def pick(match: re.Match[str]) -> str:
        ours, theirs = match.group("ours"), match.group("theirs")
        # `__all__` only ever appears on the #6242 side.
        with_all, without_all = (theirs, ours) if "__all__" in theirs else (ours, theirs)
        all_block, _, _ = with_all.partition("]\n")
        return f"{all_block}]\n\n{without_all.lstrip()}"

    resolved, count = CONFLICT.subn(pick, text)
    if count != 1:
        raise SystemExit(f"expected exactly one conflict, found {count}")

    # #6254's `renamed` is declared outside the conflicted hunk, so `__all__` does not list it.
    declared = set(re.findall(r"^(?:async )?def (\w+)\(", resolved, re.MULTILINE))
    listed = re.search(r"__all__ = \[\n(.*?)\]\n", resolved, re.DOTALL)
    if listed is None:
        raise SystemExit("no __all__ survived the resolution")
    names = sorted(declared | set(re.findall(r'"(\w+)"', listed.group(1))))
    body = "".join(f'    "{name}",\n' for name in names)
    return resolved.replace(listed.group(0), f"__all__ = [\n{body}]\n")


if __name__ == "__main__":
    path = Path(sys.argv[1])
    path.write_text(resolve(path.read_text()))
